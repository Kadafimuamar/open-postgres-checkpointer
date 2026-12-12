"""``stats()``: each counter moves on its own path, and a ``with_allowlist`` clone (which
LangGraph hands every run under strict msgpack) counts into its owner's figures."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    SaverStats,
    ThreadConflictError,
)

from ._lifecycle import (
    META,
    config,
    grow,
    new_checkpoint,
    put_checkpoint,
    put_step,
    put_values,
    read_config,
    step_value,
)

if TYPE_CHECKING:
    from langgraph.checkpoint.base import ChannelVersions

pytestmark = pytest.mark.integration

_NONE = SaverStats(
    base_cache_hits=0,
    base_cache_misses=0,
    base_cache_evictions=0,
    wire_skip_hits=0,
    patch_writes=0,
    full_copy_writes=0,
    thread_conflicts=0,
    fk_retries=0,
)


async def test_a_new_saver_counts_nothing(ours: AsyncOpenPostgresCheckpointer) -> None:
    assert ours.stats() == _NONE


async def test_puts_count_cache_lookups_and_patch_against_full_copy_writes(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    # put 1 finds no base and writes a full copy; puts 2 and 3 patch against it
    await grow(ours, "t", 3)

    stats = ours.stats()
    assert (stats.base_cache_hits, stats.base_cache_misses) == (2, 1)
    assert (stats.patch_writes, stats.full_copy_writes) == (2, 1)


async def test_a_warm_read_counts_the_base_it_did_not_transfer(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    last = await grow(ours, "t", 3)  # checkpoint 3 is a patch on checkpoint 1's base
    before = ours.stats().wire_skip_hits

    assert await ours.aget_tuple(last) is not None

    assert ours.stats().wire_skip_hits == before + 1


async def test_a_base_pushed_out_past_the_bound_counts_an_eviction(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as probe:
        await grow(probe, "probe", 1)
        one_base = probe._base_cache.held
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, base_cache_bytes=one_base + one_base // 2
    ) as saver:
        await grow(saver, "a", 1)
        assert saver.stats().base_cache_evictions == 0

        await grow(saver, "b", 1)

        assert saver.stats().base_cache_evictions == 1


async def test_refused_puts_and_writes_count_thread_conflicts(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    await put_checkpoint(ours, config("t"), "01")
    read_a = await read_config(ours, "t")
    read_b = await read_config(ours, "t")
    await ours.aput_writes(read_a, [("__resume__", ["a"])], "task-a")

    with pytest.raises(ThreadConflictError):
        await ours.aput_writes(read_b, [("__resume__", ["b"])], "task-b")
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(ours, read_b, "b1")

    assert ours.stats().thread_conflicts == 2


async def test_a_put_whose_base_was_pruned_counts_one_fk_retry(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    # as test_patch_failures: another process prunes the base `ours` still holds
    last = await grow(ours, "t", 5)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as other:
        handed = await put_step(other, last, 6, step_value(6))
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aprune(["t"], strategy="keep_latest")
    assert ours.stats().fk_retries == 0

    await put_step(ours, handed, 7, step_value(7))

    assert ours.stats().fk_retries == 1


async def test_an_allowlist_clone_counts_into_its_owners_stats(db: str) -> None:
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=strict
    ) as saver:
        clone = cast(
            "AsyncOpenPostgresCheckpointer",
            saver.with_allowlist({("collections", "OrderedDict")}),
        )
        assert clone is not saver

        await put_values(clone, "t", "01", {"m": ["x" * 40] * 50})

        assert saver.stats().full_copy_writes == 1
        assert saver.stats() == clone.stats()


def test_the_sync_saver_reports_its_async_savers_stats(db: str) -> None:
    versions: ChannelVersions = {"m": "01"}
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        saver.put(
            config("t"),
            new_checkpoint("c01", {"m": step_value(1)}, versions),
            META,
            versions,
        )

        stats = saver.stats()

    assert (stats.base_cache_misses, stats.full_copy_writes) == (1, 1)
