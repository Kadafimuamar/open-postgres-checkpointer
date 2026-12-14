# ADR-0050 — In-place compaction of existing upstream history (`opc-compact`)

- **Status:** Proposed
- **Date:** 2026-12-14
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Adopting `open-postgres-checkpointer` on an existing `langgraph-checkpoint-postgres` database requires no data migration ([compatibility.md](../compatibility.md)), so historical rows in `checkpoint_blobs` and `checkpoint_writes` remain in upstream's uncompressed full-copy format. Only newly written checkpoints and pending writes receive zstd compression and delta patching. Operators adopting large pre-existing databases need a safe, online, resumable way to compress and patch that existing history in place without replaying graphs, stalling live traffic, or breaking rollback via `rehydrate`.

Base saver paths (`aio.py`, `sync.py`, `_patch.py`, `_migrations.py`, and shared SQL) must stay unchanged. Any row rewritten into `checkpoint_blobs`, `checkpoint_writes`, or `opc_blob_patch` must preserve every base invariant: the one-hop patch chain (every `opc_blob_patch.base_version` references a non-patch full copy), the deferred foreign key on `opc_blob_patch`, the `opc_patching_off` rollback switch, per-thread fencing and expiry via `opc_thread_head`, untouched internal `__*` channels, and 100% reversibility by `rehydrate`.

## Decision

We will ship an opt-in compaction module `open_postgres_checkpointer.compact` (`compact`, `compact_sync`, `CompactReport`, `DEFAULT_BATCH_BYTES`) and CLI entry point `opc-compact` beside `rehydrate` and `calibrate`, with compact-only SQL in `_sql.py` and zero edits to base saver paths.

- **Per-thread locking and upstream head seeding.** Each write batch runs in a `READ COMMITTED` transaction that acquires `FOR UPDATE SKIP LOCKED` on the thread's `opc_thread_head` row before reading and rewriting its rows, skipping busy threads without waiting (`threads_skipped_locked`). Because upstream-only threads written after `setup()` may have no head row yet ([ADR-0020](0020-head-rows-for-upstream-threads.md)), when `opc_thread_head` has no row for a thread that still holds blob or write rows, compaction seeds `(thread_id, max(root checkpoint_id), seq=0)` via `INSERT ... ON CONFLICT (thread_id) DO NOTHING` (matching migration 6, preserving fence tokens with `token_seq = 0`, `alist_threads`, and `asweep_expired`). If a seeded batch writes no rows, its transaction rolls back so unchanged threads leave the database untouched.
- **`opc_patching_off` guard.** Compaction refuses immediately with `CheckpointerError` when `opc_patching_off` contains a row, and re-checks `opc_patching_off` both at the start of every write transaction and inside every write SQL CTE (`WHERE NOT EXISTS (SELECT 1 FROM opc_patching_off)`). Transactions started before `rehydrate` sets the switch are waited out by `rehydrate`'s `_wait_for_older_transactions`; transactions started after refuse and write nothing.
- **Codec, ordering, and invariants.** Within each thread, non-empty, non-internal (`left(channel, 2) <> '__'`) blobs are scanned in primary-key order `(checkpoint_ns, channel, version ASC)` and encoded with `_patch.encode` under the given `PatchConfig` (default `DEFAULT_PATCH_CONFIG`). Existing `opc:zstd:*` full copies are never rewritten, but may serve as bases for subsequent plain rows; existing `opc:zstd-patch:*` rows are never rewritten and never used as bases, enforcing the 1-hop invariant. Two kinds of plain blob are always stored as full copies (`opc:zstd:*` when compressible, never `opc:zstd-patch:*`): (1) the newest non-empty version of each `(checkpoint_ns, channel)`, so a warm saver whose `BaseCache` primed the latest checkpoint before compaction ran never writes a 2-hop patch against it (and latest reads remain 1-row reads), and (2) any plain row already named as `opc_blob_patch.base_version` by a live OPC patch written after adoption. Plain non-internal pending writes in `checkpoint_writes` are encoded with `_patch.encode(typ, raw, None, version="", config=patch_config)` and updated only when zstd compression wins. Every update guards `WHERE type = old_type` and inserts `opc_blob_patch` rows strictly from `UPDATE ... RETURNING`, so deleted or concurrently changed rows never produce dangling side rows.
- **Bounded memory, resumability, and dry run.** Keyset scans read only keys, types, and byte lengths first; actual blob/write payloads are fetched, encoded off the event loop (`asyncio.to_thread`), and committed in chunks bounded by `batch_bytes` (default 64 MiB), holding at most one channel `Base` in memory. Already-`opc:` rows are skipped so interrupted runs resume idempotently; `max_threads` bounds threads per pass and reports `has_more`. `dry_run=True` executes inside `SET TRANSACTION READ ONLY` with no locks or writes and computes the exact same encoding decisions and `CompactReport`.

## Alternatives considered

- **Compact lazily during `aget_tuple` or `aput`** — rejected: mutates state during reads, adds write-path latency and complexity to base saver code, and violates the base-capabilities-first boundary.
- **Bulk rewrite across `checkpoint_blobs` without per-thread locking** — rejected: races with live `aput`, `adelete_thread`, and `asweep_expired` on active threads, risking stale overwrites or orphaned rows.
- **Re-encode existing `opc:` rows or compact internal `__*` channels** — rejected: breaks idempotency on re-runs and needlessly rewrites internal LangGraph plumbing channels (`__start__`, `__pregel_tasks`, `__interrupt__`).

## Consequences

- Operators can reclaim storage on pre-adoption upstream history online, in bounded memory and bounded passes, with full rollback via `rehydrate`.
- In-place `UPDATE` creates dead tuples in `checkpoint_blobs` and `checkpoint_writes`; returning freed pages to the OS requires PostgreSQL `VACUUM` (or `VACUUM FULL` / `pg_repack`).
- Concurrent `aprune` / `adelete_for_runs` (which do not lock `opc_thread_head`) can delete a full-copy base between batches; the deferred foreign key on `opc_blob_patch` catches this at commit (`ForeignKeyViolation`), rolling back the batch cleanly so `compact` drops the stale in-memory base and retries that batch as fresh full copies.
- Because the candidate-thread query filters on `type NOT LIKE 'opc:%'` and `octet_length(blob) >= min_compress_bytes`, threads whose only remaining plain rows are incompressible (`len(compress(raw)) >= len(raw)`) still match candidate scans when looping with `max_threads`; pass `max_threads=None` (the default) to scan all threads once via keyset pagination.

## References

- Issue #110, [compatibility.md](../compatibility.md), [adoption.md](../adoption.md)
- [ADR-0008](0008-patch-placement.md), [ADR-0010](0010-rollback-disk.md), [ADR-0020](0020-head-rows-for-upstream-threads.md), [ADR-0021](0021-rehydrate-keeps-head-rows.md), [ADR-0036](0036-compressed-pending-writes.md), [ADR-0045](0045-configurable-patch-thresholds-and-calibration.md)
