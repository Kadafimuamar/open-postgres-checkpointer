"""Unit tests for ``open_postgres_checkpointer.compact``: report formatting, argument
refusals, sync wrapper, and CLI error handling."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from psycopg.errors import ForeignKeyViolation

from open_postgres_checkpointer import (
    CheckpointerError,
    PatchConfig,
    PoolConfigError,
    _patch,
)
from open_postgres_checkpointer import compact as compact_module

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator


def _fails_with(error: BaseException) -> object:
    async def compact(*_args: object, **_kwargs: object) -> None:
        raise error

    return compact


def test_compact_report_is_frozen_serializable_and_formats_text() -> None:
    report = compact_module.CompactReport(
        threads_scanned=5,
        threads_compacted=3,
        threads_skipped_locked=1,
        blobs_patched=18,
        blobs_compressed=4,
        blobs_unchanged=2,
        writes_compressed=6,
        writes_unchanged=1,
        bytes_before=100_000,
        bytes_after=20_000,
        has_more=True,
        last_thread_id="t-05",
        dry_run=False,
    )

    with pytest.raises(dataclasses.FrozenInstanceError):
        report.threads_compacted = 99  # type: ignore[misc]

    assert report.bytes_saved == 80_000
    payload = report.to_dict()
    assert json.loads(json.dumps(payload)) == payload
    assert payload["threads_scanned"] == 5
    assert payload["threads_compacted"] == 3
    assert payload["threads_skipped_locked"] == 1
    assert payload["blobs_patched"] == 18
    assert payload["blobs_compressed"] == 4
    assert payload["blobs_unchanged"] == 2
    assert payload["writes_compressed"] == 6
    assert payload["writes_unchanged"] == 1
    assert payload["bytes_before"] == 100_000
    assert payload["bytes_after"] == 20_000
    assert payload["bytes_saved"] == 80_000
    assert payload["has_more"] is True
    assert payload["last_thread_id"] == "t-05"
    assert payload["dry_run"] is False

    text = report.format_text()
    assert "Compaction Report" in text
    assert "patched=18" in text
    assert "compressed=4" in text
    assert "skipped_locked=1" in text
    assert "--after-thread t-05" in text

    dry_text = compact_module.CompactReport(dry_run=True).format_text()
    assert "dry run" in dry_text.lower()

    # CC-3: has_more without a candidate-scan cursor (e.g. truncated --thread-id) must not
    # suggest --after-thread.
    no_cursor_text = compact_module.CompactReport(
        has_more=True, last_thread_id=None
    ).format_text()
    assert "--after-thread" not in no_cursor_text
    assert "has_more=true" in no_cursor_text


async def test_compact_refuses_invalid_arguments_before_connecting() -> None:
    """Every validation error raises before opening a database connection."""
    for bad in (0, -1):
        with pytest.raises(ValueError, match="batch_bytes"):
            await compact_module.compact("dbname=x", batch_bytes=bad)
        with pytest.raises(ValueError, match="max_threads"):
            await compact_module.compact("dbname=x", max_threads=bad)

    with pytest.raises(TypeError, match="not a str"):
        await compact_module.compact("dbname=x", thread_ids="t1")

    with pytest.raises(ValueError, match="after_thread"):
        await compact_module.compact("dbname=x", after_thread="t0", thread_ids=["t1"])

    with pytest.raises(PoolConfigError, match="autocommit"):
        await compact_module.compact("dbname=x", conn_kwargs={"autocommit": False})


def test_cli_rejects_invalid_flags() -> None:
    for argv in (
        ["--batch-bytes", "0"],
        ["--max-threads", "0"],
        ["--after-thread", "t0", "--thread-id", "t1"],
        ["--min-compress-bytes", "2048", "--min-patch-bytes", "1024"],
        ["--patch-fraction", "0"],
        ["--patch-fraction", "1.5"],
    ):
        with pytest.raises(SystemExit) as exited:
            compact_module.main(argv)
        assert exited.value.code == 2


def test_cli_forwards_arguments_and_supports_json(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen: list[dict[str, Any]] = []
    expected = compact_module.CompactReport(
        threads_scanned=2,
        threads_compacted=2,
        blobs_patched=4,
        blobs_compressed=2,
        bytes_before=10_000,
        bytes_after=2_000,
        dry_run=True,
    )

    async def fake_compact(
        conn_string: str = "",
        *,
        patch_config: PatchConfig | None = None,
        batch_bytes: int = compact_module.DEFAULT_BATCH_BYTES,
        max_threads: int | None = None,
        after_thread: str | None = None,
        thread_ids: Any = None,
        dry_run: bool = False,
        conn_kwargs: Any = None,
    ) -> compact_module.CompactReport:
        seen.append(
            {
                "conn_string": conn_string,
                "patch_config": patch_config,
                "batch_bytes": batch_bytes,
                "max_threads": max_threads,
                "after_thread": after_thread,
                "thread_ids": thread_ids,
                "dry_run": dry_run,
                "conn_kwargs": conn_kwargs,
            }
        )
        return expected

    monkeypatch.setattr(compact_module, "compact", fake_compact)

    compact_module.main(
        [
            "--dry-run",
            "--batch-bytes",
            "8192",
            "--max-threads",
            "5",
            "--after-thread",
            "t0",
            "--min-compress-bytes",
            "128",
            "--min-patch-bytes",
            "512",
            "--patch-fraction",
            "0.3",
            "--json",
        ]
    )

    assert len(seen) == 1
    assert seen[0] == {
        "conn_string": "",
        "patch_config": PatchConfig(128, 512, 0.3),
        "batch_bytes": 8192,
        "max_threads": 5,
        "after_thread": "t0",
        "thread_ids": None,
        "dry_run": True,
        "conn_kwargs": None,
    }
    parsed = json.loads(capsys.readouterr().out)
    assert parsed == expected.to_dict()


def test_cli_reports_errors_without_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for err in (
        psycopg.OperationalError("boom"),
        CheckpointerError("opc_patching_off is set"),
    ):
        monkeypatch.setattr(compact_module, "compact", _fails_with(err))
        with pytest.raises(SystemExit) as raised:
            compact_module.main(["dbname=x"])
        assert raised.value.code == 1
        assert capsys.readouterr().err.startswith(f"compact: {err}")


def test_cli_interrupted_exits_130_with_resume_note(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(compact_module, "compact", _fails_with(KeyboardInterrupt()))

    with pytest.raises(SystemExit) as raised:
        compact_module.main(["dbname=x"])

    assert raised.value.code == 130
    assert "running compact again" in capsys.readouterr().err


def test_cli_runs_on_the_loop_psycopg_needs(monkeypatch: pytest.MonkeyPatch) -> None:
    """On Windows the default loop is one psycopg's async connections refuse."""
    made: list[asyncio.AbstractEventLoop] = []
    ran_on: list[asyncio.AbstractEventLoop] = []

    def factory() -> asyncio.AbstractEventLoop:
        made.append(asyncio.new_event_loop())
        return made[-1]

    async def records_its_loop(
        *_args: object, **_kwargs: object
    ) -> compact_module.CompactReport:
        ran_on.append(asyncio.get_running_loop())
        return compact_module.CompactReport()

    monkeypatch.setattr(compact_module._connection, "new_event_loop", factory)
    monkeypatch.setattr(compact_module, "compact", records_its_loop)

    compact_module.main(["dbname=x"])

    assert ran_on == made


def test_compact_sync_forwards_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[Any, ...]] = []
    expected = compact_module.CompactReport(threads_scanned=1, threads_compacted=1)

    async def fake_compact(
        conn_string: str,
        *,
        patch_config: PatchConfig | None,
        batch_bytes: int,
        max_threads: int | None,
        after_thread: str | None,
        thread_ids: Any,
        dry_run: bool,
        conn_kwargs: Any,
    ) -> compact_module.CompactReport:
        seen.append(
            (
                conn_string,
                patch_config,
                batch_bytes,
                max_threads,
                after_thread,
                thread_ids,
                dry_run,
                conn_kwargs,
            )
        )
        return expected

    monkeypatch.setattr(compact_module, "compact", fake_compact)

    cfg = PatchConfig(512, 2048, 0.25)
    report = compact_module.compact_sync(
        "postgresql://fake",
        patch_config=cfg,
        batch_bytes=4096,
        max_threads=10,
        after_thread="t0",
        thread_ids=None,
        dry_run=True,
        conn_kwargs={"application_name": "sync-compact"},
    )

    assert report == expected
    assert seen == [
        (
            "postgresql://fake",
            cfg,
            4096,
            10,
            "t0",
            None,
            True,
            {"application_name": "sync-compact"},
        )
    ]


async def test_compact_sync_refuses_running_event_loop() -> None:
    with pytest.raises(RuntimeError, match="running event loop"):
        compact_module.compact_sync("postgresql://fake", dry_run=True)


def test_needed_bases_keyed_per_row_preserves_promoted_base_and_version_order() -> None:
    """AG-3: an existing opc:zstd:* base applies only to the transitioning plain row;
    a newly promoted full copy is not clobbered back to the old opc base, and an earlier
    plain row before an opc:zstd:* row is never encoded against a future version."""
    cfg = _patch.DEFAULT_PATCH_CONFIG
    v1_raw = b"\n".join(
        f"alpha-entry-{i:04d}-val-{(i * 7919) % 100000:05d}".encode()
        for i in range(250)
    )
    v1_enc = _patch.encode("msgpack", v1_raw, None, "01", config=cfg)
    assert v1_enc.typ.startswith(_patch.FULL_PREFIX)

    # Divergent v2 becomes a new full copy; v3 and v4 are small deltas on v2.
    v2_raw = b"\n".join(
        f"bravo-record-{i:04d}-item-{(i * 6271) % 100000:05d}".encode()
        for i in range(250)
    )
    v3_raw = v2_raw + b"\nbravo-delta-3"
    v4_raw = v3_raw + b"\nbravo-delta-4"

    meta: list[dict[str, Any]] = [
        {
            "checkpoint_ns": "",
            "channel": "m",
            "version": "01",
            "type": v1_enc.typ,
            "stored_len": len(v1_enc.blob),
            "head": v1_enc.blob[:18],
            "keep_full_copy": False,
        },
        {
            "checkpoint_ns": "",
            "channel": "m",
            "version": "02",
            "type": "msgpack",
            "stored_len": len(v2_raw),
            "head": None,
            "keep_full_copy": False,
        },
        {
            "checkpoint_ns": "",
            "channel": "m",
            "version": "03",
            "type": "msgpack",
            "stored_len": len(v3_raw),
            "head": None,
            "keep_full_copy": False,
        },
        {
            "checkpoint_ns": "",
            "channel": "m",
            "version": "04",
            "type": "msgpack",
            "stored_len": len(v4_raw),
            "head": None,
            "keep_full_copy": False,
        },
    ]
    plan, _, _, _ = compact_module._plan_blob_batch(
        meta,
        budget=10_000_000,
        config=cfg,
        cur_channel=None,
        cur_base_ver=None,
        pending_opc_base=None,
    )
    assert plan.needed_bases == {("", "m", "02"): "01"}

    fetched = {
        ("", "m", "01"): (v1_enc.typ, v1_enc.blob),
        ("", "m", "02"): ("msgpack", v2_raw),
        ("", "m", "03"): ("msgpack", v3_raw),
        ("", "m", "04"): ("msgpack", v4_raw),
    }
    res = compact_module._encode_blob_batch(
        "t1",
        plan.plain_rows,
        fetched,
        plan.needed_bases,
        config=cfg,
        cur_channel=None,
        cur_base=None,
    )
    by_ver = {u.version: u for u in res.updates}
    assert by_ver["02"].base_version is None  # promoted to full copy
    assert by_ver["03"].base_version == "02"  # patched against v2, NOT clobbered to v1
    assert by_ver["04"].base_version == "02"

    # Case 2: plain row v0 precedes opc:zstd:* v1 and plain v2 in one batch.
    v0_raw = v1_raw + b" older-before-v1"
    v2b_raw = v1_raw + b" newer-after-v1"
    meta2: list[dict[str, Any]] = [
        {
            "checkpoint_ns": "",
            "channel": "m",
            "version": "00",
            "type": "msgpack",
            "stored_len": len(v0_raw),
            "head": None,
            "keep_full_copy": False,
        },
        {
            "checkpoint_ns": "",
            "channel": "m",
            "version": "01",
            "type": v1_enc.typ,
            "stored_len": len(v1_enc.blob),
            "head": v1_enc.blob[:18],
            "keep_full_copy": False,
        },
        {
            "checkpoint_ns": "",
            "channel": "m",
            "version": "02",
            "type": "msgpack",
            "stored_len": len(v2b_raw),
            "head": None,
            "keep_full_copy": False,
        },
    ]
    plan2, _, _, _ = compact_module._plan_blob_batch(
        meta2,
        budget=10_000_000,
        config=cfg,
        cur_channel=None,
        cur_base_ver=None,
        pending_opc_base=None,
    )
    assert plan2.needed_bases == {("", "m", "02"): "01"}
    fetched2 = {
        ("", "m", "00"): ("msgpack", v0_raw),
        ("", "m", "01"): (v1_enc.typ, v1_enc.blob),
        ("", "m", "02"): ("msgpack", v2b_raw),
    }
    res2 = compact_module._encode_blob_batch(
        "t1",
        plan2.plain_rows,
        fetched2,
        plan2.needed_bases,
        config=cfg,
        cur_channel=None,
        cur_base=None,
    )
    by_ver2 = {u.version: u for u in res2.updates}
    assert by_ver2["00"].base_version is None  # never patched against future v01
    assert by_ver2["02"].base_version == "01"


async def test_compact_thread_counts_compacted_when_later_batch_is_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CC-4 / AG-4: early return on 'busy' after an earlier batch modified rows still
    increments threads_compacted and does not increment threads_skipped_locked."""
    lock_responses = iter(["locked", "busy"])
    blob_calls = 0

    class _FakeConn:
        @asynccontextmanager
        async def transaction(self) -> AsyncGenerator[None]:
            yield

    async def fake_lock(_conn: Any, _tid: str) -> str:
        return next(lock_responses)

    async def fake_blob_step(
        _conn: Any,
        _tid: str,
        state: compact_module._BlobState,
        *,
        budget: int,
        config: Any,
        dry_run: bool,
        allow_patches: bool = True,
        batch: compact_module._Counts,
    ) -> tuple[bool, int]:
        nonlocal blob_calls
        assert allow_patches is True
        blob_calls += 1
        batch.blobs_compressed += 1
        state.done = False
        return True, 0

    monkeypatch.setattr(compact_module, "_lock_thread", fake_lock)
    monkeypatch.setattr(compact_module, "_compact_blob_step", fake_blob_step)

    counts = compact_module._Counts()
    await compact_module._compact_thread(
        _FakeConn(),  # type: ignore[arg-type]
        "t-busy-2",
        config=_patch.DEFAULT_PATCH_CONFIG,
        batch_bytes=1024,
        dry_run=False,
        counts=counts,
    )
    assert blob_calls == 1
    assert counts.threads_scanned == 1
    assert counts.threads_compacted == 1
    assert counts.threads_skipped_locked == 0
    assert counts.blobs_compressed == 1


async def test_compact_thread_restores_write_state_on_deferred_fk_violation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AG-2: deferred ForeignKeyViolation at commit rolls back both blobs and writes;
    retry restores _WriteState so pending writes are still compacted."""
    commit_attempt = 0
    write_runs = 0

    class _FakeConn:
        @asynccontextmanager
        async def transaction(self) -> AsyncGenerator[None]:
            nonlocal commit_attempt
            yield
            commit_attempt += 1
            if commit_attempt == 1:
                raise ForeignKeyViolation("deferred base deleted")

    async def fake_lock(_conn: Any, _tid: str) -> str:
        return "locked"

    async def fake_blob_step(
        _conn: Any,
        _tid: str,
        state: compact_module._BlobState,
        *,
        budget: int,
        config: Any,
        dry_run: bool,
        allow_patches: bool = True,
        batch: compact_module._Counts,
    ) -> tuple[bool, int]:
        assert allow_patches is True
        state.done = True
        batch.blobs_compressed += 1
        return True, budget

    async def fake_write_step(
        _conn: Any,
        _tid: str,
        state: compact_module._WriteState,
        *,
        budget: int,
        config: Any,
        dry_run: bool,
        batch: compact_module._Counts,
    ) -> bool:
        nonlocal write_runs
        write_runs += 1
        state.done = True
        batch.writes_compressed += 2
        return True

    monkeypatch.setattr(compact_module, "_lock_thread", fake_lock)
    monkeypatch.setattr(compact_module, "_compact_blob_step", fake_blob_step)
    monkeypatch.setattr(compact_module, "_compact_write_step", fake_write_step)

    counts = compact_module._Counts()
    await compact_module._compact_thread(
        _FakeConn(),  # type: ignore[arg-type]
        "t-fk",
        config=_patch.DEFAULT_PATCH_CONFIG,
        batch_bytes=4096,
        dry_run=False,
        counts=counts,
    )
    assert commit_attempt == 2
    assert write_runs == 2
    assert counts.threads_compacted == 1
    assert counts.blobs_compressed == 1
    assert counts.writes_compressed == 2


async def test_compact_blob_step_preserves_next_channel_pending_opc_base_across_batch_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AG-2: when batch 1 encodes channel 'a' and the planner advances into channel 'b'
    to record an existing opc:zstd:* base before stopping on budget, _compact_blob_step
    must not overwrite state.plan_channel back to 'a' and drop channel 'b's pending base."""
    cfg = _patch.DEFAULT_PATCH_CONFIG
    a1_raw = b"\n".join(
        f"chan-a-entry-{i:04d}-val-{(i * 3571) % 100000:05d}".encode()
        for i in range(120)
    )
    b1_raw = b"\n".join(
        f"chan-b-entry-{i:04d}-val-{(i * 4999) % 100000:05d}".encode()
        for i in range(120)
    )
    b1_enc = _patch.encode("msgpack", b1_raw, None, "01", config=cfg)
    assert b1_enc.typ.startswith(_patch.FULL_PREFIX)
    b2_raw = b1_raw + b"\nchan-b-delta-2"

    state = compact_module._BlobState(
        meta=[
            {
                "checkpoint_ns": "",
                "channel": "a",
                "version": "01",
                "type": "msgpack",
                "stored_len": len(a1_raw),
                "head": None,
                "keep_full_copy": False,
            },
            {
                "checkpoint_ns": "",
                "channel": "b",
                "version": "01",
                "type": b1_enc.typ,
                "stored_len": len(b1_enc.blob),
                "head": b1_enc.blob[:18],
                "keep_full_copy": False,
            },
            {
                "checkpoint_ns": "",
                "channel": "b",
                "version": "02",
                "type": "msgpack",
                "stored_len": len(b2_raw),
                "head": None,
                "keep_full_copy": False,
            },
        ],
        scan_exhausted=True,
    )

    store = {
        ("", "a", "01"): ("msgpack", a1_raw),
        ("", "b", "01"): (b1_enc.typ, b1_enc.blob),
        ("", "b", "02"): ("msgpack", b2_raw),
    }

    async def fake_fetch(
        _conn: Any, _tid: str, keys: Any
    ) -> dict[tuple[str, str, str], tuple[str, bytes]]:
        return {k: store[k] for k in keys if k in store}

    monkeypatch.setattr(compact_module, "_fetch_blobs", fake_fetch)

    # Budget fits a/01 + b/01 metadata, but NOT a/01 + b/02 + decoded b/01.
    budget = len(a1_raw) + 100
    batch1 = compact_module._Counts()
    await compact_module._compact_blob_step(
        None,  # type: ignore[arg-type]
        "t-boundary",
        state,
        budget=budget,
        config=cfg,
        dry_run=True,
        batch=batch1,
    )
    assert state.plan_channel == ("", "b")
    assert state.pending_opc_base == ("01", len(b1_raw))
    assert not state.done

    batch2 = compact_module._Counts()
    await compact_module._compact_blob_step(
        None,  # type: ignore[arg-type]
        "t-boundary",
        state,
        budget=10_000_000,
        config=cfg,
        dry_run=True,
        batch=batch2,
    )
    assert state.done
    assert batch2.blobs_patched == 1
    assert batch2.blobs_compressed == 0
