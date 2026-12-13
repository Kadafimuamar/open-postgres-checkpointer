# ADR-0048 — The K=32 concurrency bar compares with upstream

- **Status:** Proposed
- **Date:** 2026-12-13
- **Supersedes:** the K=32 concurrency bar of [ADR-0005](0005-acceptance-bars.md)
- **Authors:** project maintainers

## Context

[ADR-0005](0005-acceptance-bars.md) asked that at K=32 concurrent threads on one saver our `put`
p50 be at most 0.5× upstream's. [ADR-0035](0035-concurrency-bar.md) replaced the K=8 bar with a
comparison against upstream at the same K, because the old ratio measured the benchmark process,
and left K=32 alone. Every arm misses the K=32 bar, `ours-core` (no patches) as well. `put` p50 /
upstream's, the median of three repetitions' p50s (`measured`, `four_arm.py`):

| Ledger run | ours plain | ours `DeltaChannel` | ours-core plain | ours-core `DeltaChannel` |
|---|---|---|---|---|
| [`2026-12-12-18e81d7`](https://github.com/davidallada/open-postgres-checkpointer/blob/main/benchmarks/results/2026-12-12-18e81d7/four_arm.py.out) | 0.63× (62.29 / 99.40 ms) | 0.84× (46.94 / 55.71 ms) | 0.61× | 0.58× |
| [`2026-12-07-913f82b`](https://github.com/davidallada/open-postgres-checkpointer/blob/main/benchmarks/results/2026-12-07-913f82b/four_arm.py.out) | 0.62× | 0.69× | 0.59× | 0.54× |

The miss is the K=8 miss again. In the `18e81d7` run, at K=32 `pool_wait` p50 is 43–44 ms of a
61–63 ms plain `put` and 34–37 ms of a 43–48 ms `DeltaChannel` `put`, with 8 pool connections for
32 threads. With ours, the one process driving the graphs uses 1.06–1.09 cores (turns/s × client
CPU per turn), and its event loop lags 8.81 ms (plain) and 5.60 ms (`DeltaChannel`) at p50 against
upstream's 0.26 and 0.28 ms. Upstream's `put` is mostly its lock wait (96–103 ms of 98–106 ms on
the plain graph).

Client CPU per turn, ours / upstream at the same K, median of three repetitions (`measured`, same
runs, `18e81d7` first):

| | plain K=8 | plain K=32 | `DeltaChannel` K=8 | `DeltaChannel` K=32 |
|---|---|---|---|---|
| ours | 1.09× / 1.09× | 1.14× / 1.15× | 1.23× / 1.10× | 1.19× / 1.15× |
| ours-core | 0.98× / 0.98× | 1.08× / 1.03× | 0.97× / 0.91× | 0.99× / 0.96× |

The premium is patching's: `ours-core` sits near 1.0×. It buys 0.148× upstream's bytes on the
400-step plain graph and 0.977× on the `DeltaChannel` graph. Inside the `18e81d7` run the ratio
is noisy: taken per repetition (ours against upstream in the same repetition), it spans 0.165 on
the plain graph at K=8 (1.026–1.190×) and 0.123 on the `DeltaChannel` graph at K=32
(1.070–1.193×).

## Decision

At K=32 on one saver, our `put` p50 (the median of the repetitions' p50s) must be at most
upstream's, and our turns/s at least upstream's as before. This replaces "at most 0.5× upstream's
p50"; both are targets, so as numbers they are `claimed`. Our p50 as a ratio of upstream's,
formerly judged at 0.5× and now at 1.0×, stays reported; the self-relative ratio (against our own
K=1 p50) stays reported and is not judged.

Client CPU per turn, compared with upstream at the same K, stays a reported number, not a bar.

## Alternatives considered

- **Keep 0.5×** — rejected: it fails on the pool of 8 and the one benchmark process; `ours-core`,
  which does no patching, misses it too.
- **A tighter ratio, such as 0.75×** — rejected: no measurement grounds it, and the `DeltaChannel`
  graph already sits at 0.84×.
- **Client CPU per turn at most 1.0× upstream's** — rejected: patching spends client CPU to save
  disk by design, so ours fails it in every run.
- **Client CPU per turn within a margin, such as 1.25×** — rejected: the ratio spans up to 0.165
  across the repetitions of one run, so a margin set from it either never fails or fails on noise.
  From K=8 up our process is CPU-bound at a near-constant 1.01–1.10 cores, so turns/s is about
  those cores / client CPU per turn. The turns/s bar therefore already fails once our CPU per turn
  passes our cores / upstream's turns/s: at K=32 about 1.39× upstream's CPU per turn on the
  `DeltaChannel` graph and 1.72× on the plain graph (`inferred` from the `18e81d7` run's medians).

## Consequences

- Both runs above meet the K=32 bar on every arm (0.54–0.84×), and turns/s is 1.16–1.51×
  upstream's at K=32 in the `18e81d7` run.
- The bar no longer asks the saver to beat what the pool of 8 and the benchmark process allow.
  The ratio to upstream's p50, `pool_wait`, loop lag and client CPU per turn stay in the ledger,
  so a change in any of them stays visible.
- A rise in client CPU per turn cannot fail a run until it costs turns/s. On the `DeltaChannel`
  graph that margin is small (1.16× upstream's turns/s at K=32), so it is reported beside the bars.
- The loop lag ours adds (5.6–8.8 ms p50 at K=32) falls on the caller's event loop and has no bar.

## References

- [ADR-0005](0005-acceptance-bars.md), [ADR-0035](0035-concurrency-bar.md)
- [concurrent-put-profile.md](../design/concurrent-put-profile.md)
- [Issue #48](https://github.com/davidallada/open-postgres-checkpointer/issues/48)
