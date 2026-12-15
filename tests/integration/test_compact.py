# pyright: reportPrivateUsage=false
"""Integration tests for ``open_postgres_checkpointer.compact`` (ADR-0050)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    MigrationError,
    PatchConfig,
    ThreadConflictError,
    _sql,
    alist_threads,
)
from open_postgres_checkpointer.compact import compact
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import config, execute, fetch, messages, put_step, step_value
from .conftest import (
    _Chat,
    _chat_graph,
    _subgraph_graph,
    checkpoint_key,
    without_token,
)

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration


async def _seed_upstream_chat(
    upstream: AsyncPostgresSaver,
    thread_id: str,
    *,
    turns: int = 6,
    subgraph: bool = False,
) -> None:
    builder = _subgraph_graph() if subgraph else _chat_graph(_Chat)
    app = builder.compile(checkpointer=upstream)
    cfg: RunnableConfig = {"configurable": {"thread_id": thread_id}}
    for turn in range(turns):
        # Grow each turn enough to cross MIN_PATCH_BYTES and compress/patch strongly.
        content = f"turn-{turn} " + (f"sentence-{turn}-" + "alpha " * 30) * 3
        await app.ainvoke(
            {"messages": [{"role": "user", "content": content}]},
            cfg,
        )


async def _seed_upstream_steps(
    upstream: AsyncPostgresSaver,
    thread_id: str,
    steps: int,
    *,
    with_writes: bool = True,
    with_internal_blob: bool = False,
) -> RunnableConfig:
    parent: RunnableConfig = config(thread_id)
    for i in range(1, steps + 1):
        val = step_value(i)
        if with_internal_blob and i == 1:
            # Large internal __* channel that must stay untouched by compact().
            cp = {
                "v": 4,
                "id": f"c{i:02d}",
                "ts": f"2026-01-01T00:00:{i:02d}+00:00",
                "channel_values": {"m": val, "__start__": {"seed": "z" * 2048}},
                "channel_versions": {
                    "m": f"{i:032d}.0.0",
                    "__start__": f"{i:032d}.0.1",
                },
                "versions_seen": {},
            }
            parent = await upstream.aput(
                parent,
                cp,  # type: ignore[arg-type]
                {"source": "loop", "step": i, "parents": {}},
                {"m": f"{i:032d}.0.0", "__start__": f"{i:032d}.0.1"},
            )
        else:
            parent = await put_step(cast("Any", upstream), parent, i, val)
    if with_writes:
        await upstream.aput_writes(
            parent,
            [
                ("m", messages(12)),
                ("small", "tiny"),
                ("__start__", {"payload": "w" * 2048}),
            ],
            "task-1",
        )
    return parent


async def test_compact_upstream_history_reads_identically_and_rehydrates_cleanly(
    fresh_db: str,
) -> None:
    # 1. Seed a database written purely by upstream AsyncPostgresSaver.
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_chat(upstream, "chat-1", turns=6)
        await _seed_upstream_chat(upstream, "sub-1", turns=3, subgraph=True)
        await _seed_upstream_steps(
            upstream, "steps-1", 10, with_writes=True, with_internal_blob=True
        )
        upstream_listed = [t async for t in upstream.alist(None)]
        upstream_by_cfg = [await upstream.aget_tuple(t.config) for t in upstream_listed]
        chat_history = [
            s.values
            async for s in _chat_graph(_Chat)
            .compile(checkpointer=upstream)
            .aget_state_history({"configurable": {"thread_id": "chat-1"}})
        ]
        sub_history = [
            s.values
            async for s in _subgraph_graph()
            .compile(checkpointer=upstream)
            .aget_state_history({"configurable": {"thread_id": "sub-1"}})
        ]

    # 2. Adopt in place via setup().
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%'",
    ) == [(0,)]

    # 3. Compact in place.
    report = await compact(fresh_db)

    assert report.dry_run is False
    assert report.has_more is False
    assert report.threads_compacted == 3
    assert report.threads_skipped_locked == 0
    assert report.blobs_patched > 0
    assert report.blobs_compressed > 0
    assert report.writes_compressed > 0
    assert report.bytes_after < report.bytes_before

    # Internal __* channels must be untouched in both blobs and writes.
    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM checkpoint_blobs WHERE left(channel, 2) = '__' AND type LIKE 'opc:%%'",
    ) == [(0,)]
    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM checkpoint_writes WHERE left(channel, 2) = '__' AND type LIKE 'opc:%%'",
    ) == [(0,)]
    # Verify our seeded large __start__ blob and write actually exist and stayed plain.
    assert (
        await fetch(
            fresh_db,
            "SELECT count(*) FROM checkpoint_blobs WHERE channel = '__start__' AND octet_length(blob) >= 1024 AND type NOT LIKE 'opc:%%'",
        )
    )[0][0] >= 1

    # 1-hop invariant: no opc_blob_patch row references another patch as its base.
    assert await fetch(
        fresh_db,
        """
        SELECT count(*)
        FROM opc_blob_patch p
        JOIN checkpoint_blobs b
          ON b.thread_id = p.thread_id
         AND b.checkpoint_ns = p.checkpoint_ns
         AND b.channel = p.channel
         AND b.version = p.base_version
        WHERE b.type LIKE 'opc:zstd-patch:%%'
        """,
    ) == [(0,)]

    # 4. AsyncOpenPostgresCheckpointer reads back identical checkpoints and states.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        ours_listed = [without_token(t) async for t in ours.alist(None)]
        assert ours_listed == upstream_listed
        ours_by_cfg = [
            without_token(t) if t is not None else None
            for t in [await ours.aget_tuple(orig.config) for orig in upstream_listed]
        ]
        assert ours_by_cfg == upstream_by_cfg
        assert [
            s.values
            async for s in _chat_graph(_Chat)
            .compile(checkpointer=ours)
            .aget_state_history({"configurable": {"thread_id": "chat-1"}})
        ] == chat_history
        assert [
            s.values
            async for s in _subgraph_graph()
            .compile(checkpointer=ours)
            .aget_state_history({"configurable": {"thread_id": "sub-1"}})
        ] == sub_history

    # 5. Full round-trip rollback via rehydrate(): upstream reads byte-identical state.
    rehyd = await rehydrate(fresh_db)
    assert rehyd.patches == report.blobs_patched
    assert rehyd.full_copies == report.blobs_compressed
    assert rehyd.writes == report.writes_compressed
    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    assert await fetch(
        fresh_db,
        """SELECT (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')
                + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%%')""",
    ) == [(0,)]

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        assert [t async for t in upstream.alist(None)] == upstream_listed
        assert [
            await upstream.aget_tuple(t.config) for t in upstream_listed
        ] == upstream_by_cfg
        assert [
            s.values
            async for s in _chat_graph(_Chat)
            .compile(checkpointer=upstream)
            .aget_state_history({"configurable": {"thread_id": "chat-1"}})
        ] == chat_history
        assert [
            s.values
            async for s in _subgraph_graph()
            .compile(checkpointer=upstream)
            .aget_state_history({"configurable": {"thread_id": "sub-1"}})
        ] == sub_history


async def test_compact_is_idempotent_on_rerun(fresh_db: str) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-idem", 8, with_writes=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    first = await compact(fresh_db)
    assert first.blobs_patched > 0
    assert first.blobs_compressed > 0
    assert first.writes_compressed > 0

    second = await compact(fresh_db)
    assert second.threads_scanned == 0
    assert second.threads_compacted == 0
    assert second.blobs_patched == 0
    assert second.blobs_compressed == 0
    assert second.writes_compressed == 0
    assert second.bytes_before == 0
    assert second.bytes_after == 0
    assert second.has_more is False

    explicit = await compact(fresh_db, thread_ids=["t-idem"])
    assert explicit.threads_scanned == 1
    assert explicit.threads_compacted == 0
    assert explicit.blobs_patched == 0
    assert explicit.blobs_compressed == 0
    assert explicit.writes_compressed == 0


async def test_compact_dry_run_reports_exact_savings_and_leaves_db_byte_identical(
    fresh_db: str,
) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-dry", 8, with_writes=True)
        expected = [t async for t in upstream.alist(None)]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    blob_hash_sql = (
        "SELECT md5(string_agg(row_to_json(b)::text, ',' ORDER BY thread_id, checkpoint_ns, channel, version)) "
        "FROM checkpoint_blobs b"
    )
    write_hash_sql = (
        "SELECT md5(string_agg(row_to_json(w)::text, ',' ORDER BY thread_id, checkpoint_ns, checkpoint_id, task_id, idx)) "
        "FROM checkpoint_writes w"
    )
    blobs_before = await fetch(fresh_db, blob_hash_sql)
    writes_before = await fetch(fresh_db, write_hash_sql)

    dry = await compact(fresh_db, dry_run=True)

    assert dry.dry_run is True
    assert dry.threads_compacted == 1
    assert dry.blobs_patched > 0
    assert dry.blobs_compressed > 0
    assert dry.writes_compressed > 0
    assert dry.bytes_after < dry.bytes_before
    assert await fetch(fresh_db, blob_hash_sql) == blobs_before
    assert await fetch(fresh_db, write_hash_sql) == writes_before
    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    # Upstream saver still reads the database untouched.
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        assert [t async for t in upstream.alist(None)] == expected

    real = await compact(fresh_db)
    assert (
        real.threads_compacted,
        real.blobs_patched,
        real.blobs_compressed,
        real.blobs_unchanged,
        real.writes_compressed,
        real.writes_unchanged,
        real.bytes_before,
        real.bytes_after,
    ) == (
        dry.threads_compacted,
        dry.blobs_patched,
        dry.blobs_compressed,
        dry.blobs_unchanged,
        dry.writes_compressed,
        dry.writes_unchanged,
        dry.bytes_before,
        dry.bytes_after,
    )


async def test_compact_refuses_when_opc_patching_off_is_set(fresh_db: str) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-off", 6, with_writes=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    await rehydrate(fresh_db)
    assert await fetch(fresh_db, "SELECT count(*) FROM opc_patching_off") == [(1,)]

    with pytest.raises(CheckpointerError, match="opc_patching_off"):
        await compact(fresh_db)

    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    assert await fetch(
        fresh_db,
        """SELECT (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')
                + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%%')""",
    ) == [(0,)]


async def test_compact_skips_locked_thread_and_compacts_others(fresh_db: str) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-locked", 6, with_writes=True)
        await _seed_upstream_steps(upstream, "t-open", 6, with_writes=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    async with (
        await AsyncConnection.connect(fresh_db, autocommit=True) as holder,
        holder.transaction(),
    ):
        await holder.execute(
            "SELECT 1 FROM opc_thread_head WHERE thread_id = 't-locked' FOR UPDATE"
        )
        report = await compact(fresh_db)

    assert report.threads_scanned == 2
    assert report.threads_compacted == 1
    assert report.threads_skipped_locked == 1
    assert (
        await fetch(
            fresh_db,
            "SELECT count(*) FROM checkpoint_blobs WHERE thread_id = 't-locked' AND type LIKE 'opc:%%'",
        )
    ) == [(0,)]
    assert (
        await fetch(
            fresh_db,
            "SELECT count(*) FROM checkpoint_blobs WHERE thread_id = 't-open' AND type LIKE 'opc:%%'",
        )
    )[0][0] > 0

    # Once the lock is released, the remaining thread compacts cleanly.
    report2 = await compact(fresh_db)
    assert report2.threads_scanned == 1
    assert report2.threads_compacted == 1
    assert report2.threads_skipped_locked == 0


async def test_compact_max_threads_and_small_batch_bytes_resume_until_done(
    fresh_db: str,
) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        for idx in range(4):
            await _seed_upstream_steps(upstream, f"t-{idx:02d}", 8, with_writes=True)
        upstream_by_key = {checkpoint_key(t): t async for t in upstream.alist(None)}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    passes: list[Any] = []
    while True:
        rep = await compact(fresh_db, max_threads=2, batch_bytes=4096)
        passes.append(rep)
        if not rep.has_more:
            break
        assert len(passes) < 10

    assert len(passes) == 2
    assert passes[0].has_more is True
    assert passes[0].threads_compacted == 2
    assert passes[1].has_more is False
    assert passes[1].threads_compacted == 2
    assert sum(p.blobs_patched for p in passes) > 0
    assert sum(p.writes_compressed for p in passes) > 0

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        assert {
            checkpoint_key(t): without_token(t) async for t in ours.alist(None)
        } == upstream_by_key


async def test_compact_seeds_missing_head_row_without_breaking_fence_or_listing(
    fresh_db: str,
) -> None:
    # Run setup() BEFORE upstream writes `t-late`, so `t-late` has no opc_thread_head row.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await _seed_upstream_steps(upstream, "t-late", 6, with_writes=False)

    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM opc_thread_head WHERE thread_id = 't-late'",
    ) == [(0,)]

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        # Read before compact: token_seq is 0 because no head row exists yet.
        before_read = await ours.aget_tuple(config("t-late"))
        assert before_read is not None

        report = await compact(fresh_db)
        assert report.threads_compacted == 1
        assert report.blobs_patched > 0

        # Head row was seeded with head_id = latest root checkpoint and seq bumped because
        # historical blobs were patched (fencing stale time-travel reads while keeping
        # forward reads at head_id admitted).
        ((head_id, seq),) = await fetch(
            fresh_db,
            "SELECT head_id, seq FROM opc_thread_head WHERE thread_id = 't-late'",
        )
        assert head_id == "c06"
        assert seq > 0

        # The pre-compact forward reader at head_id is still admitted by aput.
        await put_step(ours, before_read.config, 7, step_value(7))
        after_read = await ours.aget_tuple(config("t-late"))
        assert after_read is not None
        assert after_read.checkpoint["id"] == "c07"
        assert after_read.checkpoint["channel_values"]["m"] == step_value(7)

        threads = [
            t.config.get("configurable", {})["thread_id"]
            async for t in alist_threads(ours)
        ]
        assert threads == ["t-late"]


async def test_compact_uses_existing_opc_full_copy_as_base_for_later_plain_rows(
    fresh_db: str,
) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-mix", 6, with_writes=False)
        expected = [t async for t in upstream.alist(None)]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    first = await compact(fresh_db)
    # Version 01 is the initial full copy, 02..05 are patched, 06 (latest) stays a full copy.
    assert first.blobs_compressed == 2
    assert first.blobs_patched == 4

    # Reset versions 02..06 back to plain upstream rows while leaving version 01 as opc:zstd:*.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        tuples = [t async for t in ours.alist(config("t-mix"))]
    await execute(fresh_db, "DELETE FROM opc_blob_patch WHERE thread_id = 't-mix'")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        for t in tuples:
            ver = t.checkpoint["channel_versions"]["m"]
            if ver == "01":
                continue
            typ, blob = ours.serde.dumps_typed(t.checkpoint["channel_values"]["m"])
            await execute(
                fresh_db,
                """UPDATE checkpoint_blobs SET type = %s, blob = %s
                   WHERE thread_id = 't-mix' AND channel = 'm' AND version = %s""",
                (typ, blob, ver),
            )

    resumed = await compact(fresh_db)
    # Versions 02..05 patch directly against existing opc:zstd:* version 01; version 06
    # (latest) is compressed as a full copy.
    assert resumed.blobs_compressed == 1
    assert resumed.blobs_patched == 4

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        assert [without_token(t) async for t in ours.alist(None)] == expected


async def test_compact_keeps_existing_patch_base_as_full_copy(
    fresh_db: str,
) -> None:
    """A plain upstream blob already referenced by opc_blob_patch.base_version (from a
    live OPC write after adoption) is compressed as a full copy, never converted into a
    patch, preserving the 1-hop invariant."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-base", 6, with_writes=False)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
        # Live OPC reads c06 (plain version "06") and writes c07 as a patch against "06".
        latest = await ours.aget_tuple(config("t-base"))
        assert latest is not None
        await put_step(ours, latest.config, 7, step_value(7))

        assert await fetch(
            fresh_db,
            "SELECT base_version FROM opc_blob_patch WHERE thread_id = 't-base' AND version = '07'",
        ) == [("06",)]

        report = await compact(fresh_db)
        assert report.blobs_patched >= 1

        # Version "06" must be a full copy (opc:zstd:*), NOT a patch.
        ((v06_type,),) = await fetch(
            fresh_db,
            "SELECT type FROM checkpoint_blobs WHERE thread_id = 't-base' AND channel = 'm' AND version = '06'",
        )
        assert v06_type.startswith("opc:zstd:")
        assert not v06_type.startswith("opc:zstd-patch:")

        # Reading c07 and all earlier steps succeeds cleanly.
        for i in range(1, 8):
            tup = await ours.aget_tuple(config("t-base", f"c{i:02d}"))
            assert tup is not None
            assert tup.checkpoint["channel_values"]["m"] == step_value(i)

    # Full rollback via rehydrate still succeeds.
    await rehydrate(fresh_db)
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        tup = await upstream.aget_tuple(config("t-base", "c07"))
        assert tup is not None
        assert tup.checkpoint["channel_values"]["m"] == step_value(7)


async def test_compact_respects_custom_patch_config_and_requires_setup(
    fresh_db: str,
) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-cfg", 4, with_writes=False)

    # Before OPC setup(), compact refuses with MigrationError.
    with pytest.raises(MigrationError):
        await compact(fresh_db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    # With a very high min_compress_bytes, all rows stay unchanged.
    high = await compact(
        fresh_db,
        patch_config=PatchConfig(
            min_compress_bytes=1_000_000, min_patch_bytes=1_000_000
        ),
    )
    assert high.blobs_compressed == 0
    assert high.blobs_patched == 0
    assert high.threads_compacted == 0

    # With normal thresholds, rows compact.
    normal = await compact(
        fresh_db,
        patch_config=PatchConfig(min_compress_bytes=256, min_patch_bytes=1024),
    )
    assert normal.blobs_compressed >= 1
    assert normal.blobs_patched >= 1


async def test_compact_aborts_if_opc_patching_off_set_mid_run(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If rehydrate sets opc_patching_off while compact is running, the in-flight write
    CTE refuses without modifying rows and raises CheckpointerError."""
    from open_postgres_checkpointer import compact as compact_module

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-mid", 6, with_writes=False)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    real_apply = compact_module._apply_blob_updates

    async def flip_switch_before_apply(
        conn: Any, thread_id: str, updates: Any
    ) -> tuple[int, int, int, int]:
        # Commit opc_patching_off on a separate connection right before the write CTE runs.
        await execute(
            fresh_db,
            "INSERT INTO opc_patching_off DEFAULT VALUES ON CONFLICT DO NOTHING",
        )
        return await real_apply(conn, thread_id, updates)

    monkeypatch.setattr(compact_module, "_apply_blob_updates", flip_switch_before_apply)

    with pytest.raises(CheckpointerError, match="opc_patching_off"):
        await compact(fresh_db)

    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    assert await fetch(
        fresh_db, "SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%'"
    ) == [(0,)]


async def test_compact_fences_warm_time_travel_reader_and_keeps_forked_head_full_copy(
    fresh_db: str,
) -> None:
    """CC-1: (1) a warm saver that read an older checkpoint before compaction is fenced
    with ThreadConflictError instead of writing a 2-hop patch chain; re-reading and
    resuming succeeds cleanly. (2) A forked head whose version sorts below an abandoned
    branch stays a full copy (never converted into a patch)."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-tt", 7, with_writes=False)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
        # 1. Warm saver reads older checkpoint c03 (priming BaseCache with version "03").
        old_read = await ours.aget_tuple(config("t-tt", "c03"))
        assert old_read is not None

        # Run compact: patches "03" and bumps opc_thread_head.seq.
        report = await compact(fresh_db)
        assert report.blobs_patched >= 4

        # Resuming from the pre-compaction c03 read must be fenced, never creating a 2-hop chain.
        with pytest.raises(ThreadConflictError):
            await put_step(ours, old_read.config, 8, step_value(8))

        # Re-reading c03 now primes BaseCache with c03's full-copy base ("01"), so resuming succeeds.
        fresh_old = await ours.aget_tuple(config("t-tt", "c03"))
        assert fresh_old is not None
        await put_step(ours, fresh_old.config, 8, step_value(8))
        resumed = await ours.aget_tuple(config("t-tt", "c08"))
        assert resumed is not None
        assert resumed.checkpoint["channel_values"]["m"] == step_value(8)

    # 2. Forked head test: abandoned branch has version "07", while head_id points to "c09"
    #    whose channel_versions["m"] is "04" (sorts below "07").
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await _seed_upstream_steps(upstream, "t-fork", 7, with_writes=False)
        # Write checkpoint c09 (lexicographically latest) referencing plain version "04".
        c04 = await upstream.aget_tuple(config("t-fork", "c04"))
        assert c04 is not None
        fork_cp = dict(c04.checkpoint)
        fork_cp["id"] = "c09"
        await upstream.aput(
            config("t-fork", "c04"),
            cast("Any", fork_cp),
            {"source": "fork", "step": 4, "parents": {}},
            {},
        )
    await execute(
        fresh_db,
        """INSERT INTO opc_thread_head (thread_id, head_id, seq)
           VALUES ('t-fork', 'c09', 0)
           ON CONFLICT (thread_id) DO UPDATE SET head_id = 'c09', seq = 0""",
    )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        # Warm saver reads latest (c09 -> version "04"), priming BaseCache with "04".
        head_read = await ours.aget_tuple(config("t-fork"))
        assert head_read is not None
        assert head_read.checkpoint["id"] == "c09"

        rep = await compact(fresh_db, thread_ids=["t-fork"])
        assert rep.blobs_patched >= 1

        # Version "04" (forked head's channel version) MUST stay a full copy, not a patch.
        ((v04_type,),) = await fetch(
            fresh_db,
            "SELECT type FROM checkpoint_blobs WHERE thread_id = 't-fork' AND channel = 'm' AND version = '04'",
        )
        assert v04_type.startswith("opc:zstd:")
        assert not v04_type.startswith("opc:zstd-patch:")

        # Warm saver's forward put from c09 writes a valid 1-hop patch against "04".
        await put_step(ours, head_read.config, 10, step_value(10))
        after = await ours.aget_tuple(config("t-fork", "c10"))
        assert after is not None
        assert after.checkpoint["channel_values"]["m"] == step_value(10)


async def test_compact_update_guard_never_patches_row_that_became_base_between_batches(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CC-2 / AG-1: if a live patch referencing a plain row commits between batches (or
    just before COMPACT_UPDATE_BLOBS_SQL executes), that row is never converted into a patch."""
    from open_postgres_checkpointer import compact as compact_module

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-race", 6, with_writes=False)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    real_apply = compact_module._apply_blob_updates
    injected = False

    async def inject_live_patch_base(
        conn: Any, thread_id: str, updates: Any
    ) -> tuple[int, int, int, int]:
        nonlocal injected
        # Before applying updates that would patch version "03", inject a live patch
        # referencing "03" as its base_version on a separate connection.
        if not injected and any(
            u.version == "03" and u.base_version is not None for u in updates
        ):
            injected = True
            await execute(
                fresh_db,
                """INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
                   VALUES ('t-race', '', 'm', '99', 'opc:zstd-patch:msgpack', %s)""",
                (b"placeholder",),
            )
            await execute(
                fresh_db,
                """INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
                   VALUES ('t-race', '', 'm', '99', '03')""",
            )
        return await real_apply(conn, thread_id, updates)

    monkeypatch.setattr(compact_module, "_apply_blob_updates", inject_live_patch_base)

    await compact(fresh_db, thread_ids=["t-race"], batch_bytes=1024)
    assert injected

    # Version "03" must NOT have been converted into a patch (no 2-hop chain).
    ((v03_type,),) = await fetch(
        fresh_db,
        "SELECT type FROM checkpoint_blobs WHERE thread_id = 't-race' AND channel = 'm' AND version = '03'",
    )
    assert not v03_type.startswith("opc:zstd-patch:")
    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM opc_blob_patch WHERE thread_id = 't-race' AND version = '03'",
    ) == [(0,)]


async def test_compact_after_thread_cursor_advances_past_incompressible_threads(
    fresh_db: str,
) -> None:
    """CC-3: passing after_thread=report.last_thread_id lets bounded max_threads loops
    advance past incompressible threads and terminate cleanly."""
    import random

    rng = random.Random(42)
    # Random high-entropy bytes cannot be compressed by zstd, so thread "t-00" remains a
    # candidate row in checkpoint_blobs after compaction.
    incompressible = rng.randbytes(4096)

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await upstream.aput(
            config("t-00"),
            {
                "v": 4,
                "id": "c01",
                "ts": "2026-01-01T00:00:00+00:00",
                "channel_values": {"m": incompressible},
                "channel_versions": {"m": "01"},
                "versions_seen": {},
                "updated_channels": ["m"],
            },
            {"source": "loop", "step": 1, "parents": {}},
            {"m": "01"},
        )
        await _seed_upstream_steps(upstream, "t-01", 4, with_writes=False)
        await _seed_upstream_steps(upstream, "t-02", 4, with_writes=False)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    cursor: str | None = None
    seen_last: list[str | None] = []
    total_compacted = 0
    while True:
        rep = await compact(fresh_db, max_threads=1, after_thread=cursor)
        seen_last.append(rep.last_thread_id)
        total_compacted += rep.threads_compacted
        if not rep.has_more:
            break
        cursor = rep.last_thread_id
        assert len(seen_last) < 10

    assert seen_last == ["t-00", "t-01", "t-02"]
    assert total_compacted == 2


async def test_compact_candidate_thread_queries_use_index_scans(fresh_db: str) -> None:
    """CC-5 / AG-1: the combined loose-index-scan candidate query walks primary-key
    indexes instead of scanning whole tables and orders in PostgreSQL's collation."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        for tid in ("a", "B", "c", "D"):
            await _seed_upstream_steps(upstream, tid, 3, with_writes=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        await conn.execute("SET enable_seqscan = off")
        cur = await conn.execute(
            "EXPLAIN (FORMAT TEXT) "
            + _sql.COMPACT_CANDIDATE_THREADS_SQL.format(after="TRUE"),
            {"min_compress_bytes": 256, "limit": 50},
        )
        plan_text = "\n".join(str(r[0]) for r in await cur.fetchall())
        assert "Index" in plan_text
        assert "Seq Scan" not in plan_text

    # AG-1: mixed-case thread IDs under en_US.utf8 collation must paginate cleanly via
    # after_thread without skipping or double-counting any thread.
    cursor: str | None = None
    visited: list[str | None] = []
    while True:
        rep = await compact(fresh_db, max_threads=1, after_thread=cursor, dry_run=True)
        visited.append(rep.last_thread_id)
        if not rep.has_more:
            break
        cursor = rep.last_thread_id
        assert len(visited) < 10

    assert len(visited) == 4
    assert set(visited) == {"a", "B", "c", "D"}

    # CC-3: explicit thread_ids truncated by max_threads leaves last_thread_id=None.
    trunc = await compact(fresh_db, thread_ids=["a", "B"], max_threads=1, dry_run=True)
    assert trunc.has_more is True
    assert trunc.last_thread_id is None
    assert "--after-thread" not in trunc.format_text()


async def test_compact_preserves_positive_post_aput_claim_and_handles_negative_write_claim(
    fresh_db: str,
) -> None:
    """CC-1 & CC-2:
    1. A live run holding a positive post-aput claim keeps its claim across compaction's
       seq bump so its next root aput_writes stays admitted.
    2. A thread holding a negative pre-aput write claim (e.g. parked at an interrupt) is
       compacted as full copies only without bumping seq or miscounting as skipped_locked.
    """
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-pos", 6, with_writes=False)
        await _seed_upstream_steps(upstream, "t-neg", 6, with_writes=False)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

        # 1. Positive post-aput claim on t-pos.
        pos_read = await ours.aget_tuple(config("t-pos"))
        assert pos_read is not None
        pos_after_put = await put_step(ours, pos_read.config, 7, step_value(7))
        ((pos_claim_id_before, pos_seq_before),) = await fetch(
            fresh_db,
            "SELECT claim_id, seq FROM opc_thread_head WHERE thread_id = 't-pos'",
        )
        assert pos_claim_id_before is not None

        rep_pos = await compact(fresh_db, thread_ids=["t-pos"])
        assert rep_pos.blobs_patched >= 1

        # Positive claim_id is preserved and claim_seq advances with seq.
        ((pos_claim_id_after, pos_claim_seq_after, pos_seq_after),) = await fetch(
            fresh_db,
            "SELECT claim_id, claim_seq, seq FROM opc_thread_head WHERE thread_id = 't-pos'",
        )
        assert pos_claim_id_after == pos_claim_id_before
        assert pos_seq_after > pos_seq_before
        assert pos_claim_seq_after == pos_seq_after

        # Next fenced root aput_writes (carrying the run's HEAD_TOKEN_KEY, as LangGraph
        # does) must still be admitted (no ThreadConflictError).
        fenced_after_put: RunnableConfig = {
            **pos_read.config,
            "configurable": {
                **pos_read.config.get("configurable", {}),
                **pos_after_put.get("configurable", {}),
            },
        }
        await ours.aput_writes(
            fenced_after_put, [("m", step_value(8))], task_id="task-after-compact"
        )

        # 2. Negative pre-aput write claim on t-neg (parked at an interrupt after resume).
        neg_read = await ours.aget_tuple(config("t-neg"))
        assert neg_read is not None
        await ours.aput_writes(
            neg_read.config, [("__resume__", "go")], task_id="task-resume"
        )
        ((seq_before, claim_before),) = await fetch(
            fresh_db,
            "SELECT seq, claim_seq FROM opc_thread_head WHERE thread_id = 't-neg'",
        )
        assert claim_before == -seq_before

        # Dry run must match the real run (full copies only, 0 patches) on a claimed thread.
        dry_neg = await compact(fresh_db, thread_ids=["t-neg"], dry_run=True)
        assert dry_neg.blobs_compressed >= 6
        assert dry_neg.blobs_patched == 0

        rep_neg = await compact(fresh_db, thread_ids=["t-neg"])
        assert rep_neg.threads_skipped_locked == 0
        assert rep_neg.threads_compacted == 1
        assert rep_neg.blobs_compressed == dry_neg.blobs_compressed
        assert rep_neg.blobs_patched == 0

        # Head row's seq and negative claim_seq are untouched; the parked run can still
        # write more pending writes and commit its aput.
        ((seq_after, claim_after),) = await fetch(
            fresh_db,
            "SELECT seq, claim_seq FROM opc_thread_head WHERE thread_id = 't-neg'",
        )
        assert (seq_after, claim_after) == (seq_before, claim_before)
        await ours.aput_writes(
            neg_read.config, [("__interrupt__", "pause")], task_id="task-int"
        )
        await put_step(ours, neg_read.config, 7, step_value(7))
