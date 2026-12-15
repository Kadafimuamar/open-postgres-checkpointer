"""``compact``: compress and patch existing upstream history in place (ADR-0050).

Adopting an existing ``langgraph-checkpoint-postgres`` database leaves historical rows in
``checkpoint_blobs`` and ``checkpoint_writes`` in upstream's plain full-copy format.
``compact`` walks those plain, non-internal rows per thread using the exact same
``_patch.encode`` codec as live puts, writing compressed full copies (``opc:zstd:*``),
delta patches (``opc:zstd-patch:*`` with ``opc_blob_patch`` side rows), and compressed
pending writes in bounded, resumable, per-thread-locked batches.

Every invariant of the base saver holds throughout:

- refuses immediately (and re-checks inside every write transaction) when
  ``opc_patching_off`` is set;
- skips locked threads without waiting (``FOR UPDATE SKIP LOCKED`` on ``opc_thread_head``);
- never touches internal ``__*`` channels or already-``opc:`` rows;
- enforces the one-hop patch invariant (a base is always a full copy, never a patch);
- every rewritten row is 100% reversible by ``rehydrate``.

On the command line:

```bash
opc-compact [--dry-run] [--batch-bytes N] [--max-threads N] [--thread-id ID ...] [--json] [CONNINFO]
# or: python -m open_postgres_checkpointer.compact [OPTIONS] [CONNINFO]
```
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import asdict, dataclass, field, replace
from typing import TYPE_CHECKING, Any, Final, Literal, NamedTuple, cast

import psycopg
from psycopg import AsyncConnection
from psycopg.errors import ForeignKeyViolation, LockNotAvailable
from psycopg.rows import dict_row, tuple_row

from open_postgres_checkpointer import _connection, _patch, _sql
from open_postgres_checkpointer._errors import CheckpointerError
from open_postgres_checkpointer._migrations import check_head

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from psycopg.rows import DictRow

DEFAULT_BATCH_BYTES: Final = 64 * 1024 * 1024
"""Default bound on payload bytes fetched and encoded per batch (64 MiB)."""
#: Metadata rows fetched per keyset scan page inside a thread.
_SCAN_ROWS: Final = 500
#: Candidate threads fetched per keyset page when ``max_threads`` is None.
_THREAD_PAGE_SIZE: Final = 500
#: Largest raw full copy eligible to be held as a patch base (half of zstd's 256 MiB window).
_MAX_PATCHABLE_BASE_BYTES: Final = _patch.WINDOW // 2
#: Short lock wait when seeding an upstream-only thread's head row so a concurrent insert
#: never stalls compaction.
_SEED_LOCK_TIMEOUT: Final = "50ms"

_PATCHING_OFF_MSG: Final = (
    "Cannot compact: opc_patching_off is set (this database has been or is being "
    + "rehydrated; patching cannot be re-enabled)."
)


def _format_bytes(n: int) -> str:
    """Compact human-readable byte formatting."""
    if n < 1024:
        return f"{n} B"
    value = float(n)
    for unit in ("KiB", "MiB"):
        value /= 1024.0
        if value < 1024.0:
            return f"{value:.2f} {unit}" if value < 10.0 else f"{value:.1f} {unit}"
    value /= 1024.0
    return f"{value:.2f} GiB" if value < 10.0 else f"{value:.1f} GiB"


@dataclass(frozen=True, slots=True)
class CompactReport:
    """Summary of one ``compact`` run.

    ``bytes_before`` and ``bytes_after`` count stored payload bytes (``octet_length(blob)``)
    of the inspected plain, non-internal blobs and pending writes before and after encoding
    (excluding PostgreSQL heap/index/TOAST and ``opc_blob_patch`` side-row overhead).
    """

    threads_scanned: int = 0
    """Candidate or requested threads examined in this run."""
    threads_compacted: int = 0
    """Threads with at least one blob or pending write rewritten (or to rewrite on dry run)."""
    threads_skipped_locked: int = 0
    """Threads skipped without waiting because another transaction held their head lock."""
    blobs_patched: int = 0
    """Plain blobs rewritten as ``opc:zstd-patch:*`` with an ``opc_blob_patch`` side row."""
    blobs_compressed: int = 0
    """Plain blobs rewritten as ``opc:zstd:*`` compressed full copies."""
    blobs_unchanged: int = 0
    """Plain non-internal blobs left unchanged (below threshold or incompressible)."""
    writes_compressed: int = 0
    """Plain non-internal pending writes rewritten as ``opc:zstd:*``."""
    writes_unchanged: int = 0
    """Plain non-internal pending writes left unchanged (below threshold or incompressible)."""
    bytes_before: int = 0
    """Total payload bytes of inspected plain blobs and writes before compaction."""
    bytes_after: int = 0
    """Total payload bytes of inspected plain blobs and writes after compaction."""
    has_more: bool = False
    """Whether additional candidate threads remain beyond ``max_threads``."""
    last_thread_id: str | None = None
    """Last thread ID processed in this run; pass as ``after_thread`` to resume cleanly."""
    dry_run: bool = False
    """Whether this run executed read-only without modifying the database."""

    @property
    def bytes_saved(self) -> int:
        """Net payload bytes saved (``bytes_before - bytes_after``)."""
        return self.bytes_before - self.bytes_after

    def to_dict(self) -> dict[str, Any]:
        """Serialize the compaction report to a JSON-friendly dictionary."""
        return {**asdict(self), "bytes_saved": self.bytes_saved}

    def format_text(self) -> str:
        """Render a human-readable compaction summary for terminal display."""
        mode = "dry run (read-only, no changes written)" if self.dry_run else "applied"
        if self.bytes_before > 0:
            pct = (self.bytes_saved / self.bytes_before) * 100.0
            ratio = (
                f"{self.bytes_before / self.bytes_after:.2f}x smaller"
                if self.bytes_after > 0
                else "n/a"
            )
            savings = f"saved {_format_bytes(self.bytes_saved)} ({pct:.1f}%, {ratio})"
        else:
            savings = "saved 0 B"
        lines = [
            "Open Postgres Checkpointer — Compaction Report",
            "=" * 46,
            f"Mode:     {mode}",
            f"Threads:  scanned={self.threads_scanned}, "
            + f"compacted={self.threads_compacted}, "
            + f"skipped_locked={self.threads_skipped_locked}",
            f"Blobs:    patched={self.blobs_patched}, "
            + f"compressed={self.blobs_compressed}, "
            + f"unchanged={self.blobs_unchanged}",
            f"Writes:   compressed={self.writes_compressed}, "
            + f"unchanged={self.writes_unchanged}",
            f"Payload:  {_format_bytes(self.bytes_before)} -> "
            + f"{_format_bytes(self.bytes_after)} ({savings})",
        ]
        if self.has_more:
            if self.last_thread_id is not None:
                lines.append(
                    f"More threads remain (has_more=true); pass --after-thread {self.last_thread_id} to continue."
                )
            else:
                lines.append(
                    "More threads remain (has_more=true); raise --max-threads or pass the remaining thread IDs to continue."
                )
        if not self.dry_run and (
            self.blobs_patched or self.blobs_compressed or self.writes_compressed
        ):
            lines.append(
                "Note: run VACUUM (or pg_repack) on checkpoint_blobs and "
                + "checkpoint_writes to reclaim freed heap/TOAST space."
            )
        return "\n".join(lines)


@dataclass(slots=True)
class _Counts:
    """Mutable report accumulators committed only after each batch succeeds."""

    threads_scanned: int = 0
    threads_compacted: int = 0
    threads_skipped_locked: int = 0
    blobs_patched: int = 0
    blobs_compressed: int = 0
    blobs_unchanged: int = 0
    writes_compressed: int = 0
    writes_unchanged: int = 0
    bytes_before: int = 0
    bytes_after: int = 0

    def add_batch(self, batch: _Counts) -> None:
        self.blobs_patched += batch.blobs_patched
        self.blobs_compressed += batch.blobs_compressed
        self.blobs_unchanged += batch.blobs_unchanged
        self.writes_compressed += batch.writes_compressed
        self.writes_unchanged += batch.writes_unchanged
        self.bytes_before += batch.bytes_before
        self.bytes_after += batch.bytes_after

    def to_report(
        self, *, has_more: bool, last_thread_id: str | None, dry_run: bool
    ) -> CompactReport:
        return CompactReport(
            **asdict(self),
            has_more=has_more,
            last_thread_id=last_thread_id,
            dry_run=dry_run,
        )


class _BlobUpdate(NamedTuple):
    checkpoint_ns: str
    channel: str
    version: str
    old_type: str
    new_type: str
    new_blob: bytes
    base_version: str | None
    old_len: int


class _WriteUpdate(NamedTuple):
    checkpoint_ns: str
    checkpoint_id: str
    task_id: str
    idx: int
    old_type: str
    new_type: str
    new_blob: bytes
    old_len: int


class _BlobBatchPlan(NamedTuple):
    """Metadata for one memory-bounded batch of blobs inside a thread."""

    plain_rows: list[DictRow]
    """Plain blobs to fetch and encode (all >= min_compress_bytes)."""
    needed_bases: dict[tuple[str, str, str], str]
    """Existing ``opc:zstd:*`` full-copy base version keyed by transitioning plain row ``(ns, ch, ver)``."""
    skipped_small: int
    """Plain blobs below ``min_compress_bytes`` counted without fetching payload bytes."""
    skipped_small_bytes: int
    """Total payload bytes of ``skipped_small``."""
    next_cursor: tuple[str, str, str] | None
    """Keyset cursor after this batch, or None when the thread's blobs are exhausted."""


class _BlobEncodeResult(NamedTuple):
    updates: list[_BlobUpdate]
    patched: int
    compressed: int
    unchanged: int
    unchanged_bytes: int
    changed_bytes_before: int
    changed_bytes_after: int
    last_channel: tuple[str, str] | None
    last_base: _patch.Base | None


class _WriteEncodeResult(NamedTuple):
    updates: list[_WriteUpdate]
    compressed: int
    unchanged: int
    unchanged_bytes: int
    changed_bytes_before: int
    changed_bytes_after: int


class _NoOpRollback(Exception):
    """Internal sentinel to roll back a seeded head row when a batch wrote nothing."""


_LockStatus = Literal["locked", "locked_claimed", "seeded", "busy", "missing"]


async def _check_patching_off(conn: AsyncConnection[Any]) -> None:
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(_sql.COMPACT_PATCHING_OFF_SQL)
        row = await cur.fetchone()
    if row is not None and bool(row[0]):
        raise CheckpointerError(_PATCHING_OFF_MSG)


async def _try_lock_existing(
    cur: psycopg.AsyncCursor[tuple[Any, ...]], params: Mapping[str, Any]
) -> Literal["locked", "locked_claimed", "busy", "missing"]:
    await cur.execute(_sql.COMPACT_LOCK_HEAD_SQL, params)
    row = await cur.fetchone()
    if row is not None:
        return "locked_claimed" if bool(row[0]) else "locked"
    await cur.execute(_sql.COMPACT_HEAD_EXISTS_SQL, params)
    exists_row = await cur.fetchone()
    if exists_row is not None and bool(exists_row[0]):
        return "busy"
    return "missing"


async def _lock_thread(conn: AsyncConnection[Any], thread_id: str) -> _LockStatus:
    """Inside an open transaction, check ``opc_patching_off`` and acquire ``FOR UPDATE``
    on ``thread_id``'s head row without blocking busy threads.

    For an upstream-only thread created after ``setup()`` with no head row yet, seeds
    ``(thread_id, max_root_checkpoint_id, seq=0)`` matching migration 6.
    """
    await _check_patching_off(conn)
    params = {"thread_id": thread_id}
    async with conn.cursor(row_factory=tuple_row) as cur:
        status = await _try_lock_existing(cur, params)
        if status != "missing":
            return status
        # No head row yet: seed one only if the thread still holds rows, with a short
        # lock timeout so a concurrent insert of the exact same thread_id never stalls us.
        await cur.execute("SELECT current_setting('lock_timeout')")
        prev_row = await cur.fetchone()
        prev_timeout = "0" if prev_row is None else str(prev_row[0])
        try:
            async with conn.transaction():
                await cur.execute(
                    "SELECT set_config('lock_timeout', %s, true)",
                    (_SEED_LOCK_TIMEOUT,),
                )
                await cur.execute(_sql.COMPACT_SEED_HEAD_SQL, params)
                inserted = await cur.fetchone() is not None
        except LockNotAvailable:
            return "busy"
        finally:
            await cur.execute(
                "SELECT set_config('lock_timeout', %s, true)", (prev_timeout,)
            )
        if inserted:
            return "seeded"
        # Either the thread has no rows left, or a racing transaction inserted the head row.
        return await _try_lock_existing(cur, params)


async def _scan_blob_meta(
    conn: AsyncConnection[Any],
    thread_id: str,
    after: tuple[str, str, str] | None,
) -> list[DictRow]:
    after_sql = "TRUE" if after is None else _sql.COMPACT_BLOBS_AFTER
    params: dict[str, Any] = {"thread_id": thread_id, "limit": _SCAN_ROWS}
    if after is not None:
        params["after_ns"], params["after_ch"], params["after_ver"] = after
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(_sql.COMPACT_SCAN_BLOBS_SQL.format(after=after_sql), params)
        return await cur.fetchall()


async def _scan_write_meta(
    conn: AsyncConnection[Any],
    thread_id: str,
    after: tuple[str, str, str, int] | None,
) -> list[DictRow]:
    after_sql = "TRUE" if after is None else _sql.COMPACT_WRITES_AFTER
    params: dict[str, Any] = {"thread_id": thread_id, "limit": _SCAN_ROWS}
    if after is not None:
        (
            params["after_ns"],
            params["after_cp"],
            params["after_task"],
            params["after_idx"],
        ) = after
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(_sql.COMPACT_SCAN_WRITES_SQL.format(after=after_sql), params)
        return await cur.fetchall()


def _eligible_opc_base_len(head: bytes | None, config: _patch.PatchConfig) -> int:
    """Decoded length of an existing ``opc:zstd:*`` full copy if eligible as a patch base,
    else 0."""
    if head is None:
        return 0
    raw_len = _patch.frame_len(head)
    if config.min_base_bytes <= raw_len <= _MAX_PATCHABLE_BASE_BYTES:
        return raw_len
    return 0


def _plan_blob_batch(
    meta_rows: list[DictRow],
    *,
    budget: int,
    config: _patch.PatchConfig,
    cur_channel: tuple[str, str] | None,
    cur_base_ver: str | None,
    pending_opc_base: tuple[str, int] | None,
    allow_patches: bool = True,
) -> tuple[_BlobBatchPlan, tuple[str, str] | None, str | None, tuple[str, int] | None]:
    """Consume a memory-bounded prefix from ``meta_rows`` (mutating it in place)."""
    plain_rows: list[DictRow] = []
    needed_bases: dict[tuple[str, str, str], str] = {}
    fetched_opc_bases: set[tuple[str, str, str]] = set()
    skipped_small = 0
    skipped_small_bytes = 0
    held_bytes = 0
    consumed = 0
    last_key: tuple[str, str, str] | None = None

    for r in meta_rows:
        ns = str(r["checkpoint_ns"])
        ch = str(r["channel"])
        ver = str(r["version"])
        typ = str(r["type"])
        stored_len = int(r["stored_len"])
        chan_key = (ns, ch)

        if chan_key != cur_channel:
            # Entering a new channel: don't cut in the middle unless we already have plain
            # rows and the next plain row would overflow budget; state resets per channel.
            new_cur_channel: tuple[str, str] | None = chan_key
            new_cur_base_ver: str | None = None
            new_pending_opc: tuple[str, int] | None = None
        else:
            new_cur_channel = cur_channel
            new_cur_base_ver = cur_base_ver
            new_pending_opc = pending_opc_base

        if typ.startswith(_patch.OUR_PREFIX):
            if typ.startswith(_patch.FULL_PREFIX):
                raw_len = _eligible_opc_base_len(r["head"], config)
                new_cur_base_ver = None
                new_pending_opc = (ver, raw_len) if raw_len > 0 else None
            elif not typ.startswith(_patch.PATCH_PREFIX):
                new_cur_base_ver = None
                new_pending_opc = None
            cur_channel = new_cur_channel
            cur_base_ver = new_cur_base_ver
            pending_opc_base = new_pending_opc
            consumed += 1
            last_key = (ns, ch, ver)
            continue

        # Plain row below min_compress_bytes: never compresses, never patches, clears base.
        if stored_len < config.min_compress_bytes:
            skipped_small += 1
            skipped_small_bytes += stored_len
            cur_channel = new_cur_channel
            cur_base_ver = None
            pending_opc_base = None
            consumed += 1
            last_key = (ns, ch, ver)
            continue

        # Plain row >= min_compress_bytes: check whether adding it fits `budget`.
        cost = stored_len
        keep_full = (not allow_patches) or bool(r["keep_full_copy"])
        need_opc_ver: str | None = None
        if (
            not keep_full
            and new_pending_opc is not None
            and stored_len >= config.min_patch_bytes
            and new_cur_base_ver != new_pending_opc[0]
        ):
            need_opc_ver = new_pending_opc[0]
            if (ns, ch, need_opc_ver) not in fetched_opc_bases:
                cost += new_pending_opc[1]

        if plain_rows and held_bytes + cost > budget:
            break

        if keep_full:
            new_cur_base_ver = None
            new_pending_opc = None
        elif need_opc_ver is not None:
            needed_bases[(ns, ch, ver)] = need_opc_ver
            fetched_opc_bases.add((ns, ch, need_opc_ver))
            new_cur_base_ver = need_opc_ver
            new_pending_opc = None

        plain_rows.append(r)
        held_bytes += cost
        cur_channel = new_cur_channel
        cur_base_ver = new_cur_base_ver
        pending_opc_base = new_pending_opc
        consumed += 1
        last_key = (ns, ch, ver)

    del meta_rows[:consumed]
    plan = _BlobBatchPlan(
        plain_rows=plain_rows,
        needed_bases=needed_bases,
        skipped_small=skipped_small,
        skipped_small_bytes=skipped_small_bytes,
        next_cursor=last_key,
    )
    return plan, cur_channel, cur_base_ver, pending_opc_base


def _encode_blob_batch(
    thread_id: str,
    plain_rows: Sequence[DictRow],
    fetched: Mapping[tuple[str, str, str], tuple[str, bytes]],
    needed_bases: Mapping[tuple[str, str, str], str],
    *,
    config: _patch.PatchConfig,
    cur_channel: tuple[str, str] | None,
    cur_base: _patch.Base | None,
    allow_patches: bool = True,
) -> _BlobEncodeResult:
    """Encode one bounded batch of plain blobs off the event loop."""
    updates: list[_BlobUpdate] = []
    patched = compressed = unchanged = 0
    unchanged_bytes = changed_before = changed_after = 0

    for r in plain_rows:
        ns = str(r["checkpoint_ns"])
        ch = str(r["channel"])
        ver = str(r["version"])
        chan_key = (ns, ch)

        if chan_key != cur_channel:
            cur_channel = chan_key
            cur_base = None

        # Lazily decode an existing opc:zstd:* base only for the exact plain row that
        # transitions from it (never overwriting a newer full copy or applying to earlier rows).
        opc_base_ver = needed_bases.get((ns, ch, ver))
        if opc_base_ver is not None and (
            cur_base is None or cur_base.version != opc_base_ver
        ):
            base_entry = fetched.get((ns, ch, opc_base_ver))
            if base_entry is not None and base_entry[0].startswith(_patch.FULL_PREFIX):
                where = (
                    f"base value (thread_id={thread_id!r}, checkpoint_ns={ns!r}, "
                    + f"channel={ch!r}, version={opc_base_ver!r})"
                )
                _, base_raw = _patch.decode(base_entry[0], base_entry[1], None, where)
                if config.min_base_bytes <= len(base_raw) <= _MAX_PATCHABLE_BASE_BYTES:
                    cur_base = _patch.Base.from_raw(
                        opc_base_ver, base_raw, len(base_entry[1])
                    )

        row_entry = fetched.get((ns, ch, ver))
        if row_entry is None:
            continue  # deleted concurrently
        typ, raw = row_entry
        if typ == "empty" or typ.startswith(_patch.OUR_PREFIX):
            continue  # already compacted or changed concurrently

        raw_len = len(raw)
        # Keep the latest version of each channel and any existing patch base as a full
        # copy (compressed if compressible) so neither a warm saver's BaseCache nor an
        # existing opc_blob_patch row can ever end up referencing a patch (1-hop invariant).
        effective_base = (
            None if (not allow_patches or r["keep_full_copy"]) else cur_base
        )
        enc = _patch.encode(typ, raw, effective_base, ver, config=config)

        if enc.base_version is not None:
            patched += 1
            changed_before += raw_len
            changed_after += len(enc.blob)
            updates.append(
                _BlobUpdate(
                    ns, ch, ver, typ, enc.typ, enc.blob, enc.base_version, raw_len
                )
            )
            continue

        if enc.typ.startswith(_patch.FULL_PREFIX):
            compressed += 1
            changed_before += raw_len
            changed_after += len(enc.blob)
            updates.append(
                _BlobUpdate(ns, ch, ver, typ, enc.typ, enc.blob, None, raw_len)
            )
        else:
            unchanged += 1
            unchanged_bytes += raw_len

        if config.min_base_bytes <= raw_len <= _MAX_PATCHABLE_BASE_BYTES:
            cur_base = _patch.Base.from_raw(ver, raw, len(enc.blob))
        else:
            cur_base = None

    return _BlobEncodeResult(
        updates=updates,
        patched=patched,
        compressed=compressed,
        unchanged=unchanged,
        unchanged_bytes=unchanged_bytes,
        changed_bytes_before=changed_before,
        changed_bytes_after=changed_after,
        last_channel=cur_channel,
        last_base=cur_base,
    )


def _encode_write_batch(
    write_rows: Sequence[DictRow],
    fetched: Mapping[tuple[str, str, str, int], tuple[str, bytes]],
    *,
    config: _patch.PatchConfig,
) -> _WriteEncodeResult:
    """Encode one bounded batch of plain pending writes off the event loop."""
    updates: list[_WriteUpdate] = []
    compressed = unchanged = 0
    unchanged_bytes = changed_before = changed_after = 0

    for r in write_rows:
        ns = str(r["checkpoint_ns"])
        cp_id = str(r["checkpoint_id"])
        task_id = str(r["task_id"])
        idx = int(r["idx"])
        entry = fetched.get((ns, cp_id, task_id, idx))
        if entry is None:
            continue
        typ, raw = entry
        if typ.startswith(_patch.OUR_PREFIX):
            continue
        raw_len = len(raw)
        enc = _patch.encode(typ, raw, None, version="", config=config)
        if enc.typ.startswith(_patch.FULL_PREFIX):
            compressed += 1
            changed_before += raw_len
            changed_after += len(enc.blob)
            updates.append(
                _WriteUpdate(ns, cp_id, task_id, idx, typ, enc.typ, enc.blob, raw_len)
            )
        else:
            unchanged += 1
            unchanged_bytes += raw_len

    return _WriteEncodeResult(
        updates=updates,
        compressed=compressed,
        unchanged=unchanged,
        unchanged_bytes=unchanged_bytes,
        changed_bytes_before=changed_before,
        changed_bytes_after=changed_after,
    )


async def _fetch_blobs(
    conn: AsyncConnection[Any],
    thread_id: str,
    keys: Sequence[tuple[str, str, str]],
) -> dict[tuple[str, str, str], tuple[str, bytes]]:
    if not keys:
        return {}
    nss = [k[0] for k in keys]
    channels = [k[1] for k in keys]
    versions = [k[2] for k in keys]
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(
            _sql.COMPACT_FETCH_BLOBS_SQL,
            {
                "thread_id": thread_id,
                "nss": nss,
                "channels": channels,
                "versions": versions,
            },
        )
        rows = await cur.fetchall()
    return {
        (str(r["checkpoint_ns"]), str(r["channel"]), str(r["version"])): (
            str(r["type"]),
            bytes(r["blob"]),
        )
        for r in rows
        if r["blob"] is not None
    }


async def _fetch_writes(
    conn: AsyncConnection[Any],
    thread_id: str,
    keys: Sequence[tuple[str, str, str, int]],
) -> dict[tuple[str, str, str, int], tuple[str, bytes]]:
    if not keys:
        return {}
    nss = [k[0] for k in keys]
    cp_ids = [k[1] for k in keys]
    task_ids = [k[2] for k in keys]
    idxs = [k[3] for k in keys]
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(
            _sql.COMPACT_FETCH_WRITES_SQL,
            {
                "thread_id": thread_id,
                "nss": nss,
                "checkpoint_ids": cp_ids,
                "task_ids": task_ids,
                "idxs": idxs,
            },
        )
        rows = await cur.fetchall()
    return {
        (
            str(r["checkpoint_ns"]),
            str(r["checkpoint_id"]),
            str(r["task_id"]),
            int(r["idx"]),
        ): (str(r["type"]), bytes(r["blob"]))
        for r in rows
        if r["blob"] is not None
    }


async def _apply_blob_updates(
    conn: AsyncConnection[Any],
    thread_id: str,
    updates: Sequence[_BlobUpdate],
) -> tuple[int, int, int, int]:
    """Execute ``COMPACT_UPDATE_BLOBS_SQL`` and return ``(patched, compressed, bytes_before,
    bytes_after)``, raising ``CheckpointerError`` if ``opc_patching_off`` is set."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            _sql.COMPACT_UPDATE_BLOBS_SQL,
            {
                "thread_id": thread_id,
                "nss": [u.checkpoint_ns for u in updates],
                "channels": [u.channel for u in updates],
                "versions": [u.version for u in updates],
                "old_types": [u.old_type for u in updates],
                "new_types": [u.new_type for u in updates],
                "new_blobs": [u.new_blob for u in updates],
                "base_versions": [u.base_version for u in updates],
                "old_lens": [u.old_len for u in updates],
            },
        )
        refused, patched, compressed, b_before, b_after = cast(
            "tuple[bool, int, int, int, int]", await cur.fetchone()
        )
    if refused:
        raise CheckpointerError(_PATCHING_OFF_MSG)
    return int(patched), int(compressed), int(b_before), int(b_after)


async def _apply_write_updates(
    conn: AsyncConnection[Any],
    thread_id: str,
    updates: Sequence[_WriteUpdate],
) -> tuple[int, int, int]:
    """Execute ``COMPACT_UPDATE_WRITES_SQL`` and return ``(compressed, bytes_before,
    bytes_after)``, raising ``CheckpointerError`` if ``opc_patching_off`` is set."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            _sql.COMPACT_UPDATE_WRITES_SQL,
            {
                "thread_id": thread_id,
                "nss": [u.checkpoint_ns for u in updates],
                "checkpoint_ids": [u.checkpoint_id for u in updates],
                "task_ids": [u.task_id for u in updates],
                "idxs": [u.idx for u in updates],
                "old_types": [u.old_type for u in updates],
                "new_types": [u.new_type for u in updates],
                "new_blobs": [u.new_blob for u in updates],
                "old_lens": [u.old_len for u in updates],
            },
        )
        refused, compressed, b_before, b_after = cast(
            "tuple[bool, int, int, int]", await cur.fetchone()
        )
    if refused:
        raise CheckpointerError(_PATCHING_OFF_MSG)
    return int(compressed), int(b_before), int(b_after)


def _take_write_batch(
    meta_rows: list[DictRow],
    *,
    budget: int,
    config: _patch.PatchConfig,
) -> tuple[list[DictRow], int, int, tuple[str, str, str, int] | None]:
    """Consume a memory-bounded prefix of pending-write metadata rows."""
    taken: list[DictRow] = []
    skipped_small = 0
    skipped_small_bytes = 0
    held_bytes = 0
    consumed = 0
    last_key: tuple[str, str, str, int] | None = None

    for r in meta_rows:
        stored_len = int(r["stored_len"])
        key = (
            str(r["checkpoint_ns"]),
            str(r["checkpoint_id"]),
            str(r["task_id"]),
            int(r["idx"]),
        )
        if stored_len < config.min_compress_bytes:
            skipped_small += 1
            skipped_small_bytes += stored_len
            consumed += 1
            last_key = key
            continue
        if taken and held_bytes + stored_len > budget:
            break
        taken.append(r)
        held_bytes += stored_len
        consumed += 1
        last_key = key

    del meta_rows[:consumed]
    return taken, skipped_small, skipped_small_bytes, last_key


@dataclass(slots=True)
class _BlobState:
    """Keyset-scan and per-channel base state carried across blob batches in one thread."""

    after: tuple[str, str, str] | None = None
    meta: list[DictRow] = field(default_factory=list)
    scan_exhausted: bool = False
    done: bool = False
    plan_channel: tuple[str, str] | None = None
    plan_base_ver: str | None = None
    pending_opc_base: tuple[str, int] | None = None
    enc_channel: tuple[str, str] | None = None
    enc_base: _patch.Base | None = None

    def snapshot(self) -> _BlobState:
        return replace(self, meta=list(self.meta))

    def restore_without_base(self, snap: _BlobState) -> None:
        self.after = snap.after
        self.meta = list(snap.meta)
        self.scan_exhausted = snap.scan_exhausted
        self.done = snap.done
        self.plan_channel = snap.plan_channel
        self.plan_base_ver = None
        self.pending_opc_base = None
        self.enc_channel = snap.enc_channel
        self.enc_base = None


@dataclass(slots=True)
class _WriteState:
    """Keyset-scan state carried across pending-write batches in one thread."""

    after: tuple[str, str, str, int] | None = None
    meta: list[DictRow] = field(default_factory=list)
    scan_exhausted: bool = False
    done: bool = False

    def snapshot(self) -> _WriteState:
        return replace(self, meta=list(self.meta))

    def restore(self, snap: _WriteState) -> None:
        self.after = snap.after
        self.meta = list(snap.meta)
        self.scan_exhausted = snap.scan_exhausted
        self.done = snap.done


async def _compact_blob_step(
    conn: AsyncConnection[Any],
    thread_id: str,
    state: _BlobState,
    *,
    budget: int,
    config: _patch.PatchConfig,
    dry_run: bool,
    allow_patches: bool = True,
    batch: _Counts,
) -> tuple[bool, int]:
    """Process one memory-bounded blob batch; return ``(modified, remaining_budget)``."""
    if not state.meta and not state.scan_exhausted:
        state.meta = await _scan_blob_meta(conn, thread_id, state.after)
        state.scan_exhausted = len(state.meta) < _SCAN_ROWS
    if not state.meta:
        state.done = True
        return False, budget

    (
        plan,
        state.plan_channel,
        state.plan_base_ver,
        state.pending_opc_base,
    ) = _plan_blob_batch(
        state.meta,
        budget=budget,
        config=config,
        cur_channel=state.plan_channel,
        cur_base_ver=state.plan_base_ver,
        pending_opc_base=state.pending_opc_base,
        allow_patches=allow_patches,
    )
    if plan.next_cursor is not None:
        state.after = plan.next_cursor
    batch.blobs_unchanged += plan.skipped_small
    batch.bytes_before += plan.skipped_small_bytes
    batch.bytes_after += plan.skipped_small_bytes

    modified = False
    remaining = budget
    if plan.plain_rows:
        fetch_keys: list[tuple[str, str, str]] = [
            (str(r["checkpoint_ns"]), str(r["channel"]), str(r["version"]))
            for r in plan.plain_rows
        ]
        fetch_keys.extend(
            (ns, ch, base_ver) for (ns, ch, _), base_ver in plan.needed_bases.items()
        )
        fetched = await _fetch_blobs(conn, thread_id, list(dict.fromkeys(fetch_keys)))
        enc_res = await asyncio.to_thread(
            _encode_blob_batch,
            thread_id,
            plan.plain_rows,
            fetched,
            plan.needed_bases,
            config=config,
            cur_channel=state.enc_channel,
            cur_base=state.enc_base,
            allow_patches=allow_patches,
        )
        del fetched
        state.enc_channel = enc_res.last_channel
        state.enc_base = enc_res.last_base
        # Only sync plan_base_ver when the planner did not advance past enc_channel
        # into a new channel (preserving any pending opc:zstd:* base for that channel).
        if state.enc_base is not None and state.plan_channel == state.enc_channel:
            state.plan_base_ver = state.enc_base.version
        batch.blobs_unchanged += enc_res.unchanged
        batch.bytes_before += enc_res.unchanged_bytes
        batch.bytes_after += enc_res.unchanged_bytes
        if enc_res.updates:
            if dry_run:
                p, c = enc_res.patched, enc_res.compressed
                ub, ua = enc_res.changed_bytes_before, enc_res.changed_bytes_after
            else:
                p, c, ub, ua = await _apply_blob_updates(
                    conn, thread_id, enc_res.updates
                )
            batch.blobs_patched += p
            batch.blobs_compressed += c
            batch.bytes_before += ub
            batch.bytes_after += ua
            modified = bool(p or c)
        remaining -= sum(int(r["stored_len"]) for r in plan.plain_rows)
        del enc_res
    elif state.plan_base_ver is None:
        state.enc_base = None

    if not state.meta and state.scan_exhausted:
        state.done = True
    return modified, remaining


async def _compact_write_step(
    conn: AsyncConnection[Any],
    thread_id: str,
    state: _WriteState,
    *,
    budget: int,
    config: _patch.PatchConfig,
    dry_run: bool,
    batch: _Counts,
) -> bool:
    """Process one memory-bounded pending-write batch; return whether rows changed."""
    if not state.meta and not state.scan_exhausted:
        state.meta = await _scan_write_meta(conn, thread_id, state.after)
        state.scan_exhausted = len(state.meta) < _SCAN_ROWS
    if not state.meta:
        state.done = True
        return False

    w_rows, w_small, w_small_bytes, w_next = _take_write_batch(
        state.meta, budget=budget, config=config
    )
    if w_next is not None:
        state.after = w_next
    batch.writes_unchanged += w_small
    batch.bytes_before += w_small_bytes
    batch.bytes_after += w_small_bytes

    modified = False
    if w_rows:
        w_keys = [
            (
                str(r["checkpoint_ns"]),
                str(r["checkpoint_id"]),
                str(r["task_id"]),
                int(r["idx"]),
            )
            for r in w_rows
        ]
        w_fetched = await _fetch_writes(conn, thread_id, w_keys)
        w_res = await asyncio.to_thread(
            _encode_write_batch, w_rows, w_fetched, config=config
        )
        del w_fetched
        batch.writes_unchanged += w_res.unchanged
        batch.bytes_before += w_res.unchanged_bytes
        batch.bytes_after += w_res.unchanged_bytes
        if w_res.updates:
            if dry_run:
                wc = w_res.compressed
                wb, wa = w_res.changed_bytes_before, w_res.changed_bytes_after
            else:
                wc, wb, wa = await _apply_write_updates(conn, thread_id, w_res.updates)
            batch.writes_compressed += wc
            batch.bytes_before += wb
            batch.bytes_after += wa
            modified = bool(wc)
        del w_res

    if not state.meta and state.scan_exhausted:
        state.done = True
    return modified


async def _compact_thread(
    conn: AsyncConnection[Any],
    thread_id: str,
    *,
    config: _patch.PatchConfig,
    batch_bytes: int,
    dry_run: bool,
    counts: _Counts,
) -> None:
    """Compact one thread's plain blobs and pending writes in memory-bounded batches."""
    counts.threads_scanned += 1
    thread_modified = False
    blobs = _BlobState()
    writes = _WriteState()

    try:
        while not (blobs.done and writes.done):
            # Snapshot blob and write state before the transaction in case a concurrent
            # prune triggers deferred ForeignKeyViolation at commit and rolls back both.
            blob_snap = blobs.snapshot()
            write_snap = writes.snapshot()
            fk_retried = False

            while True:
                batch = _Counts()
                batch_modified = False
                try:
                    async with conn.transaction():
                        lock_status: _LockStatus = "locked"
                        if dry_run:
                            await conn.execute("SET TRANSACTION READ ONLY")
                            async with conn.cursor(row_factory=tuple_row) as cur:
                                await cur.execute(
                                    _sql.COMPACT_DRY_RUN_CLAIM_SQL,
                                    {"thread_id": thread_id},
                                )
                                claim_row = await cur.fetchone()
                                if claim_row is not None and bool(claim_row[0]):
                                    lock_status = "locked_claimed"
                        else:
                            lock_status = await _lock_thread(conn, thread_id)
                            if lock_status == "busy":
                                if not thread_modified:
                                    counts.threads_skipped_locked += 1
                                return
                            if lock_status == "missing":
                                return

                        remaining = batch_bytes
                        if not blobs.done:
                            mod, remaining = await _compact_blob_step(
                                conn,
                                thread_id,
                                blobs,
                                budget=remaining,
                                config=config,
                                dry_run=dry_run,
                                allow_patches=lock_status != "locked_claimed",
                                batch=batch,
                            )
                            batch_modified = batch_modified or mod

                        # If blobs are finished and budget remains, compact writes in the
                        # same transaction (keeps normal threads to 1 transaction total).
                        if blobs.done and not writes.done and remaining > 0:
                            mod = await _compact_write_step(
                                conn,
                                thread_id,
                                writes,
                                budget=remaining,
                                config=config,
                                dry_run=dry_run,
                                batch=batch,
                            )
                            batch_modified = batch_modified or mod

                        # Avoid persisting a newly seeded head row if this batch changed nothing.
                        if (
                            not dry_run
                            and lock_status == "seeded"
                            and not batch_modified
                        ):
                            raise _NoOpRollback
                    break
                except _NoOpRollback:
                    break
                except ForeignKeyViolation:
                    # A concurrent aprune/adelete_for_runs removed a full-copy base we held
                    # across batches; drop the stale base and retry this batch once as full copies.
                    if fk_retried or dry_run:
                        raise
                    fk_retried = True
                    blobs.restore_without_base(blob_snap)
                    writes.restore(write_snap)

            counts.add_batch(batch)
            if batch_modified:
                thread_modified = True
            # Never reuse keep_full_copy / metadata across separate write transactions:
            # a live saver may commit a new patch base between batches.
            if not dry_run:
                if blobs.meta:
                    blobs.meta.clear()
                    blobs.scan_exhausted = False
                if writes.meta:
                    writes.meta.clear()
                    writes.scan_exhausted = False
    finally:
        if thread_modified:
            counts.threads_compacted += 1


async def _fetch_candidate_threads(
    conn: AsyncConnection[Any],
    *,
    min_compress_bytes: int,
    after_thread: str | None,
    limit: int,
) -> list[str]:
    after_sql = "TRUE" if after_thread is None else _sql.COMPACT_CANDIDATE_THREADS_AFTER
    params: dict[str, Any] = {
        "min_compress_bytes": min_compress_bytes,
        "limit": limit,
    }
    if after_thread is not None:
        params["after_thread"] = after_thread
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            _sql.COMPACT_CANDIDATE_THREADS_SQL.format(after=after_sql), params
        )
        return [str(r[0]) for r in await cur.fetchall()]


async def compact(
    conn_string: str = "",
    *,
    patch_config: _patch.PatchConfig | None = None,
    batch_bytes: int = DEFAULT_BATCH_BYTES,
    max_threads: int | None = None,
    after_thread: str | None = None,
    thread_ids: Sequence[str] | None = None,
    dry_run: bool = False,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> CompactReport:
    """Compress and patch existing upstream history in place on ``conn_string``.

    Resumable and idempotent: already-``opc:`` rows and internal ``__*`` channels are left
    untouched, busy threads are skipped without waiting, and every rewritten row stays 100%
    reversible via ``rehydrate``.

    Args:
        conn_string: libpq connection string or URI (default ``""``, using ``PG*``
            environment variables or ``.pgpass``).
        patch_config: Compression and patching thresholds (a
            [`PatchConfig`][open_postgres_checkpointer.PatchConfig]; defaults to
            ``DEFAULT_PATCH_CONFIG``).
        batch_bytes: Maximum payload bytes fetched and encoded per batch (default 64 MiB).
        max_threads: Optional cap on candidate threads scanned in this call; when more
            candidate threads exist, ``report.has_more`` is ``True``. ``None`` (default)
            pages through all candidate threads.
        after_thread: Optional exclusive keyset cursor (pass the prior call's
            ``report.last_thread_id``) so bounded ``max_threads`` loops advance past
            locked or incompressible threads instead of re-scanning them. Cannot be
            combined with ``thread_ids``.
        thread_ids: Optional explicit sequence of thread IDs to compact instead of scanning
            all candidate threads.
        dry_run: When ``True``, compute the exact encoding decisions and report expected
            savings inside ``SET TRANSACTION READ ONLY`` without locking or modifying rows.
        conn_kwargs: Extra keyword arguments passed to ``psycopg.AsyncConnection.connect``
            (for example ``{"prepare_threshold": None}`` behind an older PgBouncer).
            ``autocommit=False`` is refused with ``PoolConfigError``.

    Returns:
        A [`CompactReport`][open_postgres_checkpointer.compact.CompactReport] summarizing
        threads, blobs, pending writes, payload bytes, and resume cursor.

    Raises:
        TypeError: ``thread_ids`` is a single string instead of a sequence.
        ValueError: ``batch_bytes`` or ``max_threads`` is less than 1, or ``after_thread``
            is combined with ``thread_ids``.
        PoolConfigError: ``conn_kwargs`` sets ``autocommit=False``.
        MigrationError: ``setup()`` has not brought the schema to this saver's heads.
        CheckpointerError: ``opc_patching_off`` is set (database has been or is being
            rehydrated).
    """
    if isinstance(thread_ids, str):
        msg = "thread_ids must be a sequence of thread IDs, not a str"
        raise TypeError(msg)
    if after_thread is not None and thread_ids is not None:
        msg = "after_thread cannot be combined with thread_ids"
        raise ValueError(msg)
    if type(batch_bytes) is not int or batch_bytes < 1:
        msg = f"batch_bytes must be at least 1; got {batch_bytes!r}"
        raise ValueError(msg)
    if max_threads is not None and (type(max_threads) is not int or max_threads < 1):
        msg = f"max_threads must be at least 1; got {max_threads!r}"
        raise ValueError(msg)

    cfg = _patch.DEFAULT_PATCH_CONFIG if patch_config is None else patch_config
    merged_conn_kwargs = _connection.merge_conn_kwargs(conn_string, conn_kwargs or {})
    counts = _Counts()
    has_more = False
    last_thread_id: str | None = None

    async with await AsyncConnection.connect(conn_string, **merged_conn_kwargs) as conn:
        await check_head(conn)
        if not dry_run:
            await _check_patching_off(conn)

        async def run_threads(tids: Sequence[str]) -> None:
            nonlocal last_thread_id
            for tid in tids:
                await _compact_thread(
                    conn,
                    tid,
                    config=cfg,
                    batch_bytes=batch_bytes,
                    dry_run=dry_run,
                    counts=counts,
                )
                last_thread_id = tid

        if thread_ids is not None:
            unique_ids = list(dict.fromkeys(str(t) for t in thread_ids))
            if max_threads is not None:
                has_more = len(unique_ids) > max_threads
                unique_ids = unique_ids[:max_threads]
            await run_threads(unique_ids)
            # after_thread is only valid for candidate-scan runs, not explicit thread_ids.
            last_thread_id = None
        elif max_threads is not None:
            candidates = await _fetch_candidate_threads(
                conn,
                min_compress_bytes=cfg.min_compress_bytes,
                after_thread=after_thread,
                limit=max_threads + 1,
            )
            has_more = len(candidates) > max_threads
            await run_threads(candidates[:max_threads])
        else:
            cursor: str | None = after_thread
            while True:
                page = await _fetch_candidate_threads(
                    conn,
                    min_compress_bytes=cfg.min_compress_bytes,
                    after_thread=cursor,
                    limit=_THREAD_PAGE_SIZE,
                )
                if not page:
                    break
                await run_threads(page)
                if len(page) < _THREAD_PAGE_SIZE:
                    break
                cursor = page[-1]

    return counts.to_report(
        has_more=has_more, last_thread_id=last_thread_id, dry_run=dry_run
    )


def compact_sync(
    conn_string: str = "",
    *,
    patch_config: _patch.PatchConfig | None = None,
    batch_bytes: int = DEFAULT_BATCH_BYTES,
    max_threads: int | None = None,
    after_thread: str | None = None,
    thread_ids: Sequence[str] | None = None,
    dry_run: bool = False,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> CompactReport:
    """Synchronous wrapper for [`compact`][open_postgres_checkpointer.compact.compact].

    Runs [`compact`][open_postgres_checkpointer.compact.compact] on a fresh event loop
    built with the selector loop factory psycopg requires on Windows. Call from synchronous
    code with no running event loop; inside an async context, await ``compact`` directly.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        msg = (
            "compact_sync() cannot be called from a running event loop; "
            + "await compact() instead"
        )
        raise RuntimeError(msg)
    with asyncio.Runner(loop_factory=_connection.new_event_loop) as runner:
        return runner.run(
            compact(
                conn_string,
                patch_config=patch_config,
                batch_bytes=batch_bytes,
                max_threads=max_threads,
                after_thread=after_thread,
                thread_ids=thread_ids,
                dry_run=dry_run,
                conn_kwargs=conn_kwargs,
            )
        )


def main(argv: Sequence[str] | None = None) -> None:
    """The command line: ``opc-compact`` or ``python -m open_postgres_checkpointer.compact``."""
    prog = (
        "python -m open_postgres_checkpointer.compact"
        if sys.argv[0].endswith("compact.py")
        else None
    )
    parser = argparse.ArgumentParser(
        prog=prog,
        description=(
            "Compress and patch existing upstream checkpoint_blobs and checkpoint_writes "
            + "history in place."
        ),
    )
    parser.add_argument(
        "conninfo",
        nargs="?",
        default="",
        help=(
            "a libpq connection string or URI; omit to use PG* environment variables "
            + "or .pgpass (avoids putting credentials in process arguments)"
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="compute compaction plan in a read-only transaction; change nothing",
    )
    parser.add_argument(
        "--batch-bytes",
        type=int,
        default=DEFAULT_BATCH_BYTES,
        help="maximum payload bytes fetched per batch (default: %(default)s, 64 MiB)",
    )
    parser.add_argument(
        "--max-threads",
        type=int,
        default=None,
        help="maximum candidate threads to scan in this run (default: all)",
    )
    parser.add_argument(
        "--after-thread",
        default=None,
        metavar="ID",
        help="resume candidate scan strictly after this thread_id (pass prior last_thread_id)",
    )
    parser.add_argument(
        "--thread-id",
        action="append",
        dest="thread_ids",
        help="compact specific thread ID(s) instead of scanning all threads (repeatable)",
    )
    parser.add_argument(
        "--min-compress-bytes",
        type=int,
        default=None,
        help="override PatchConfig.min_compress_bytes (default: 256)",
    )
    parser.add_argument(
        "--min-patch-bytes",
        type=int,
        default=None,
        help="override PatchConfig.min_patch_bytes (default: 1024)",
    )
    parser.add_argument(
        "--patch-fraction",
        type=float,
        default=None,
        help="override PatchConfig.patch_fraction in (0, 1] (default: 0.25)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="emit the compaction report as JSON",
    )
    args = parser.parse_args(argv)
    if args.batch_bytes < 1:
        parser.error("--batch-bytes must be at least 1")
    if args.max_threads is not None and args.max_threads < 1:
        parser.error("--max-threads must be at least 1")
    if args.after_thread is not None and args.thread_ids is not None:
        parser.error("--after-thread cannot be combined with --thread-id")

    overrides: dict[str, Any] = {
        k: v
        for k, v in (
            ("min_compress_bytes", args.min_compress_bytes),
            ("min_patch_bytes", args.min_patch_bytes),
            ("patch_fraction", args.patch_fraction),
        )
        if v is not None
    }
    patch_config: _patch.PatchConfig | None = None
    if overrides:
        try:
            patch_config = replace(_patch.DEFAULT_PATCH_CONFIG, **overrides)
        except ValueError as e:
            parser.error(str(e))

    try:
        report = compact_sync(
            args.conninfo,
            patch_config=patch_config,
            batch_bytes=args.batch_bytes,
            max_threads=args.max_threads,
            after_thread=args.after_thread,
            thread_ids=args.thread_ids,
            dry_run=args.dry_run,
        )
    except (CheckpointerError, psycopg.Error) as e:
        sys.stderr.write(f"compact: {e}\n")
        sys.exit(1)
    except KeyboardInterrupt:
        sys.stderr.write(
            "compact: interrupted; every committed batch stays readable, "
            + "and running compact again continues where it stopped\n"
        )
        sys.exit(130)

    if args.as_json:
        sys.stdout.write(json.dumps(report.to_dict(), indent=2) + "\n")
    else:
        sys.stdout.write(report.format_text() + "\n")


if __name__ == "__main__":
    main()
