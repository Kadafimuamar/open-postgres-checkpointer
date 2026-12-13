# `DeltaChannel` turn profile at K=1 (2026-12-13)

Why ours ran a `DeltaChannel` chat thread at about half of upstream's turns per second at K=1
(#47), where each turn's wall time goes, and the fix.

Every number is **`measured`** unless labelled **`inferred`** ([labels](README.md#labels-on-numbers)).
The profile is ledger run `benchmarks/results/2026-12-13-817c14b/` (`turn_profile.py.out`), on a
quiet Coder workspace (`_env.json`: commit clean, host not contended, IO `full` peak 0.0). The
fix's A/B is in [The fix, A/B](#the-fix-ab).

## How a turn is measured

`benchmarks/turn_profile.py` drives one `W-delta` thread (the `four_arm.py` chat graph with a
`DeltaChannel`) for 100 turns, three repetitions with the arms rotated, on a pool of 8. It times
every saver call a turn makes, start to end. LangGraph runs `aput` and `aput_writes` in the
background, so calls overlap; each instant of the turn is shared equally among the calls in
flight then, or goes to "no saver call". The parts add up to the turn's wall time.

Arms: `upstream` (its `AsyncPostgresSaver`), `ours`, `ours-core` (full copies only), and
`ours plain-writes` (below).

## Where the turn goes

Mean of three repetitions, ms per turn:

| | upstream | ours | ours-core |
|---|---|---|---|
| turns/s | 85.2 (93.2, 99.3, 63.2) | 41.4 (39.8, 43.5, 40.8) | 46.3 (50.3, 41.5, 47.1) |
| wall per turn | 12.20 | 24.20 | 21.73 |
| client CPU per turn | 8.56 | 11.06 | 10.19 |
| wall minus CPU | 3.65 | 13.14 | 11.54 |
| `aget_delta_channel_history` (0.98 calls/turn) | 3.73 (3.80/call) | 12.02 (12.26/call) | 10.32 (10.53/call) |
| `aput` (3 calls/turn) | 3.47 (1.66/call) | 5.16 (2.49/call) | 5.20 (2.45/call) |
| `aget_tuple` (1 call/turn) | 1.00 | 2.37 | 1.85 |
| `aput_writes` (2 calls/turn) | 2.69 (2.82/call) | 3.08 (3.50/call) | 2.73 (3.11/call) |
| no saver call | 1.32 | 1.58 | 1.64 |

`alist` is never called. Upstream's third repetition ran slower on every call and on client CPU;
the harness did not flag the host, so it is kept.

Ours is 12.0 ms per turn slower than upstream. The history read is 8.3 ms of it, `aput` 1.7 ms,
`aget_tuple` 1.4 ms, `aput_writes` 0.4 ms. Inside the history read, the statement takes 10.03 ms
(ours) and 8.92 ms (ours-core) against upstream's two statements' 2.32 ms; decoding on the codec
thread takes 1.96 ms (ours) and 1.34 ms (ours-core).

## Why the history statement is slow

**Plan choice is not it.** After 100 turns the eight pool connections held our statement with 58
generic and 40 custom plans (five custom per connection, then generic). `EXPLAIN (ANALYZE)` at ten
checkpoints along the thread: planning 0.72 ms, execution 4.86 ms (ours). On one built thread,
the latest checkpoint's statement executed in 9.9 ms under `force_custom_plan` and 9.2 ms under
`force_generic_plan`.

**The walk's seed check reads every blob of the thread at every hop.** The walk
(`_sql.walk_sql`) checks at each hop whether the checkpoint seeds a channel, with
`EXISTS (SELECT 1 FROM checkpoint_blobs b WHERE … b.channel = ch AND b.version = …)`. Postgres
planned it as a hashed subplan: `NOT (hashed SubPlan 2)` over an index scan of
`checkpoint_blobs_pkey` whose only condition is `(thread_id, checkpoint_ns)`. The subplan
depends on the hop's row, so it is rebuilt at every hop. At the latest checkpoint of a 100-turn
thread, it ran 149 times and read 102 rows each time: 13,857 of the statement's 14,720 buffer
hits, and about 7.6 of its 9.9 ms. The cost grows with hops times the thread's blob count.

The planner makes this choice when it has no fresh statistics, as on a new database: every
benchmark database. On a 400-turn thread, after autovacuum had analysed the tables during the
run, the plan probed by key again (**`inferred`** from the plan changing mid-run; the tables were
not analysed by hand). The repo's rule for read SQL already covers this case
([`read-sql-no-planner-statistics`](https://github.com/davidallada/open-postgres-checkpointer/blob/main/.wiki/read-sql-no-planner-statistics.md)):
every correlated lookup is a key probe with `LIMIT 1` or `OFFSET 0`. This one had neither.

`LIMIT 1` does not help: Postgres drops a constant `LIMIT` inside `EXISTS`. `OFFSET 0` does. On a
100-turn thread, reading the history at every one of its 300 checkpoints three times as a
prepared statement:

| seed probe | mean ms per read | latest: execution, buffer hits | hashed subplan | rows equal to the original's |
|---|---|---|---|---|
| as it was | 4.587 | 9.656 ms, 14,419 | yes | 900 / 900 |
| `… OFFSET 0` | 1.442 | 2.640 ms, 1,159 | no | 900 / 900 |
| `… LIMIT 1` | 4.545 | 9.706 ms, 14,419 | yes | 900 / 900 |

## Upstream's path and ours

Upstream (`langgraph/checkpoint/postgres/aio.py:459-554` in `langgraph-checkpoint-postgres`
3.2.0) reads history in two statements. Stage 1 (`base.py:395-494`) is one range scan of the
thread's checkpoints, newest first from the target, 1,024 rows a page (`base.py:26`), each row
with its channel version and an `EXISTS` blob probe per channel. Python walks the parent chain
over the page. Stage 2 (`base.py:497-540`) reads the chain's writes with
`checkpoint_id = ANY(...)` and the seed blob by key. Its first page executed in 0.48 ms here.

Ours (`src/open_postgres_checkpointer/aio.py` `aget_delta_channel_history`, SQL in
`_sql.delta_history_sql`) walks the parent chain inside Postgres in one recursive statement, one
key probe per hop, and stops at the seed. With the seed probe fixed, its `EXPLAIN (ANALYZE)`
execution is still about three times upstream's first page (1.45 to 1.80 ms against 0.46 to
0.62 ms, ledger `2026-12-13-3ec23f6`), and in the turn its statement takes 6.4 to 7.7 ms against
upstream's 1.9 ms. Why the statement takes so much longer in the turn than in `EXPLAIN` is open
(see [What is left](#what-is-left)).

## Pending-write compression (ADR-0036) on a `DeltaChannel` graph

`ours plain-writes` is `ours` with pending writes stored as upstream stores them. A switch local
to the harness: it wraps `_patch.encode` for `aput_writes`' calls only (the only caller with
`version=""`), so blobs are patched and compressed as before. No `PatchConfig` field.

| | ours | ours plain-writes |
|---|---|---|
| `aput_writes` ms per call | 3.50 | 3.24 |
| `aput_writes`, ms per turn of wall | 3.08 | 2.80 |
| client CPU per turn | 11.06 | 10.20 |
| turns/s | 41.4 | 44.3 (36.3, 47.6, 48.9) |
| 400-turn thread, bytes above the empty schema | 3,276,800 | 3,375,104 |
| … of which `checkpoint_writes` | 802,816 | 942,080 |
| … against upstream (ADR-0005 bar 1.05×) | 0.955× | 0.983× |

Upstream: 3,432,448 bytes above its empty schema, 933,888 in `checkpoint_writes` (one repetition
each, `DISK` lines). Both modes meet the 1.05× bar. Compression saves 139 KB (15 %) of the
writes table for about 0.3 ms of `aput_writes` wall per call, which runs beside the graph. The
CPU difference is within the spread of the repetitions (**`inferred`**). Decision: keep
compressed pending writes as ADR-0036 has them.

## The fix, A/B

The fix adds `OFFSET 0` to the seed probe in `_sql.walk_sql`. Rows are unchanged (the table
above). `tests/integration/test_query_plans.py::test_delta_walk_seed_probe_is_a_key_probe_per_hop`
fails without it under both plan modes.

The A/B ran on one Coder workspace, base `66c50f9` and fix `3ec23f6` interleaved: base, fix,
base, fix. Each run is `four_arm.py --arms upstream-delta,ours-delta --ks 1`. Ledgers:
`benchmarks/results/2026-12-13-66c50f9-ab1`, `…-3ec23f6-ab1`, `…-66c50f9-ab2`, and
`…-3ec23f6-ab2`. In all four, `_context.json` shows a clean commit, the host not contended, and an IO
`full` peak of 0.0.

`CONC W-delta K=1` turns/s, three repetitions per run:

| | base ab1 | fix ab1 | base ab2 | fix ab2 | median of six, base → fix |
|---|---|---|---|---|---|
| upstream | 77.0, 100.6, 106.5 | 96.5, 101.9, 83.2 | 102.7, 93.9, 87.1 | 114.4, 96.4, 88.4 | 97.3 → 96.5 |
| ours | 40.7, 45.1, 42.7 | 41.0, 42.9, 40.6 | 39.5, 38.2, 40.0 | 46.3, 36.6, 52.8 | 40.4 → 42.0 |
| ours-core | 42.1, 41.4, 39.6 | 53.4, 54.8, 42.3 | 52.3, 45.5, 49.8 | 40.6, 43.6, 50.0 | 43.8 → 46.8 |
| ours ÷ upstream (medians) | | | | | 0.415 → 0.435 |

The history read is faster. But the turn rate is not measurably faster: the spread across
repetitions is larger than the change. Medians of the six per-repetition p50s, ms:

| `aget_delta_channel_history`, ours | base | fix |
|---|---|---|
| K=1 call wall p50 | 10.1 | 7.8 |
| K=1 statement p50 | 7.5 | 5.7 |
| N=400 sequential statement p50 (ours-core) | 17.7 | 11.9 |

A 2.3 ms faster history call on a 24 ms turn is about 10 % (**`inferred`**), and the
repetitions vary by more than that. Disk did not change: the sequential `W-delta` `bytes/upstream` ratios were
0.975 → 0.970 (ours) and 1.096 → 1.094 (ours-core) in ab1.

The turn profile at the fix (`benchmarks/results/2026-12-13-3ec23f6`, not interleaved with
`817c14b`) gives these turns/s:

- upstream: 104.9, 97.5, 79.1
- ours: 43.3, 49.3, 52.4
- ours-core: 51.0, 41.1, 53.8

The history read takes 8.6 to 10.4 ms of each ours turn.

### Target

**Proposed: ours and ours-core at 0.8× upstream's `CONC W-delta K=1` turns/s or better**, as the
median of six interleaved repetitions. **Not met**: 0.435× after the fix.

The figure of 0.8× is **`inferred`**. On the `817c14b` profile, removing the excess ours has over
upstream would give that ratio:

- the history read: 8.3 ms
- `aget_tuple`: 1.4 ms
- `aput`: 1.7 ms

### What is left

1. **The history statement takes 5 to 7 ms in the turn, but runs in about 2.5 ms alone.** On the
   workspace, at the latest checkpoint of a 100-turn thread, prepared and run 10 times per plan mode, the fix's
   statement took 2.5 to 3.5 ms p50 wall. Its execution took 2.2 to 2.9 ms, under either plan
   mode, before and after `ANALYZE`. The base took 7.2 to 11.2 ms. This is scratch, not a
   ledger.

   Why the turn's statement takes longer is open. Some candidates (all **`inferred`**):
   - Postgres is serving the turn's background `aput` and `aput_writes` at the same time.
   - The client is CPU-bound: about half of each turn is client CPU, so the event loop is late
     to resume after the statement.
   - Transferring and parsing the rows of pending writes takes time.

   Finding which one would need server-side timing (`pg_stat_statements`) in the harness.
2. **`aput` (+1.7 ms per turn) and `aget_tuple` (+1.4 ms)** are unprofiled.
3. **Recursion against upstream's two stages.** Upstream reads one page of up to 1,024 rows and
   walks it in Python. Ours walks in a recursive CTE. To read history the way upstream does
   would change the SQL's shape. That is a design decision, not part of this fix.
