# ADR-0049 — Small pending writes serialize and compress on the event loop

- **Status:** Accepted
- **Date:** 2026-12-14
- **Supersedes:** _none_ (amends rule 5 of the `aio.py` module docstring)
- **Authors:** project maintainers

## Context

Rule 5 of `aio.py` put every serialize, compress, patch and decode of the async saver on its one
codec thread (`_on_codec_thread`), never on the event loop. The [optimization
backlog](../design/optimization-backlog.md) §3 kept that rule for small payloads unless profiling
showed the hop costing something.

The profile now does ([issue #47](https://github.com/davidallada/open-postgres-checkpointer/issues/47#issuecomment-7703907352)).
At W-delta K=1, ours ran at about half of upstream's turns/s. An `aput_writes` call serializes
about 0.04 ms of real work, but the hop around it (queue wait plus resume) adds about 1 ms. In
W-delta every message write serializes to 397–765 bytes, so all of them are above
`MIN_COMPRESS_BYTES` (256). Gating the hop on that threshold would keep every one of them on the
thread. A measurement-only override that ran only `aput_writes`' codec work on the loop took K=1
from 47.8 to 60.7 turns/s, with K=8 unchanged (129 vs 131) (one node, c8e1).

On a second quiet 16-core node (`011b`, `boot_id 011b322d`), the implemented change (`038e421`)
moved `ours` at W-delta K=1 from 65.1 (57.9–74.0) to 79.1 (77.6–81.9) turns/s (against upstream's
96.8–98.1 turns/s; `aput_writes` wall p50 fell from 2.43 to 1.27 ms), and at K=8 from 110.5
(109.0–112.0) to 128.0 (123.6–134.4) turns/s with event-loop lag p99 11.28 ms mean
(10.04–12.26 ms across 4 reps, versus base's 12.04 ms mean, 11.74–12.34 ms — inside the 15 ms
budget; inlining every codec job on the same node pushed lag p99 to 39.09 ms mean).

## Decision

`aput_writes` serializes its writes on the event loop, as upstream does. It compresses them
there too when the call's serialized writes total at most `_INLINE_WRITES_BYTES` (64 KiB, a
module constant, not an option). A larger call still compresses on the codec thread. In
full-copies mode nothing is compressed, so it never hops. Everything else in rule 5 is
unchanged: `aput`'s serialize, encode and patch, every read's decode, and history decoding all
stay on the codec thread.

Budget: at W-delta K=8, the event loop's lag p99 (a 1 ms `asyncio.sleep` probe beside the
turns) stays at or below 15 ms.

## Alternatives considered

- **Gate on `PatchConfig.min_compress_bytes`.** Every W-delta write is above it, so nothing
  would change.
- **Gate on `min_patch_bytes`.** That threshold covers W-delta's writes, but it is a
  user-tunable patching knob. Tuning patches would then move work on or off the loop.
- **Inline every codec job.** That was 168 vs 131 turns/s at K=8, but lag p99 rose from about
  10 to about 33 ms, mostly from history decoding. That is over the budget.
- **Keep the hop.** That leaves about 1 ms of hop on every pending write, 2 per W-delta turn.

## Consequences

- Each small write call saves the codec-thread hop. The A/B is in References.
- The loop now does `aput_writes`' serialization at any size, and its compression up to
  64 KiB per call. This is the same serialization upstream does on the loop. Compressing 64 KiB
  with zstd takes well under 1 ms.
- Small writes compress in the event loop's thread, not in the codec thread's one allocator
  arena. Their buffers are a few KB, unlike the large, short-lived buffers rule 5 exists for.
- `aclose` has nothing to drain for an inline write. The write still takes its connection
  through `_connection`, which refuses a closed saver with `CheckpointerError` (or
  `PoolClosed` after `from_conn_string` exits) before anything is written.

## References

- [Issue #47](https://github.com/davidallada/open-postgres-checkpointer/issues/47), the K=1
  profile comment above.
- `aio.py` module docstring, rule 5; `AsyncOpenPostgresCheckpointer.aput_writes`.
- `tests/integration/test_patch_storage.py::test_small_pending_writes_compress_on_the_loop_and_large_ones_hop`.
- Four-arm A/B (`e2a9abf` base vs `038e421` fix, two swapped-order pairs on Coder nodes
  `c8e1ae38` and `011b322d`, all PASS, clean and uncontended, `n=6` reps per side):
  `benchmarks/results/2026-12-14-e2a9abf-i47wiab1`,
  `benchmarks/results/2026-12-14-038e421-i47wiab1`,
  `benchmarks/results/2026-12-14-038e421-i47wiab2`, and
  `benchmarks/results/2026-12-14-e2a9abf-i47wiab2` (summary table in
  `benchmarks/results/2026-12-14-e2a9abf-i47wiab2/_ab.md`). `aput_writes` wall p50 fell
  41.6 % on `W-delta` (2.69 → 1.57 ms) and 44.3 % on `W-graph` (3.58 → 2.00 ms);
  `CONC W-delta K=1` `ours-core` rose 32.1 % (52.95 → 69.95 turns/s; `ours` 54.65 → 60.15);
  `CONC W-graph K=32` `ours` rose 6.3 % (133.8 → 142.25 turns/s, `aput` p50 50.20 → 39.73 ms);
  disk unchanged (within ±0.5 %).
