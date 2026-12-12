# ADR-0047 — Fence `aput_writes` with a per-read claim

- **Status:** Accepted
- **Date:** 2026-12-12
- **Supersedes:** _none_ (extends [ADR-0017](0017-fence-scope.md) and [ADR-0018](0018-fence-token.md))
- **Authors:** project maintainers

## Context

[ADR-0017](0017-fence-scope.md) fenced root-namespace `aput`, leaving `aput_writes` unfenced.
When two concurrent `Command(resume=...)` runs resume from the same interrupted checkpoint and
both stop at a subsequent interrupt without calling `aput`, neither raises `ThreadConflictError`
and the second overwrites the first's `__resume__` / `__interrupt__` rows
([issue #36](https://github.com/davidallada/open-postgres-checkpointer/issues/36)).

The `aput` token rule alone cannot fence `aput_writes` because LangGraph reuses one read token
across every `aput_writes` of a run (including parallel `Send` tasks), skips the upfront
`__resume__` write on dict-form `Command(resume={id: val})`, and can commit `aput_writes` before
`aput`. However, `PregelLoop.__aenter__` calls `aget_tuple` once per run and propagates that
read's `configurable` dict to every `aput_writes` and `aput` of the run, so two concurrent runs
receive two distinct `aget_tuple` reads while all tasks of one run share one read.

## Decision

We will fence root-namespace `aput_writes` (in addition to root `aput`) using a per-read claim
carried in the fence token and stored on `opc_thread_head`:

- `opc_migrations` version 9 adds two nullable, unindexed columns to `opc_thread_head`:
  `claim_id text` and `claim_seq bigint` (preserving HOT updates per [ADR-0024](0024-no-head-time-index.md)).
- `aget_tuple` mints a 4-element token `[thread_id, seq, checkpoint_id, read_id]` with a random
  128-bit `read_id`; `alist` keeps the 3-element token shape for backward compatibility with
  recorded history reads, and `_head_token` accepts both 3- and 4-element tokens.
- A fenced root `aput_writes` (4-element token) is admitted in one statement when either
  `h.seq = token_seq` (first write of the run: atomically advances `seq` via `opc_head_seq` and
  records `claim_id = read_id, claim_seq = -new_seq`),
  `h.claim_id = read_id AND abs(h.claim_seq) = h.seq` (subsequent writes of the same run,
  including parallel `Send` tasks and post-`aput` steps), or `token_seq = 0` on an adopted thread
  with no head row yet. Otherwise it writes nothing and raises `ThreadConflictError`.
- `PUT_SQL` records `claim_id = read_id, claim_seq = +new_seq` whenever it advances `seq` (or
  clears both on tokenless/legacy puts), requires the forward arm (`h.head_id = parent`) to hold
  no conflicting active claim (`h.claim_id IS NULL OR abs(h.claim_seq) <> h.seq OR h.claim_id = read_id`),
  and admits a run's first `aput` after `aput_writes` on the from-the-read arm when
  `h.claim_id = read_id AND h.claim_seq = -h.seq` (so time-travel and adopted-thread runs that
  write before putting stay admitted, while a duplicate conflicting `aput` with the same token
  after `claim_seq` flips positive is still refused).

## Alternatives considered

- **Close issue #36 without fencing `aput_writes`** — rejected: leaves silent pending-write
  overwrites on concurrent multi-interrupt resumes when a one-round-trip stateless claim closes
  the gap without leases.
- **Pessimistic run leases (TTL + heartbeat)** — rejected: remains out of scope under
  [ADR-0039](0039-out-of-scope.md); introduces lease tables, heartbeat renewal, and stuck-lock
  recovery windows on worker crash. With a per-read claim, a crashed run blocks nothing because
  the next sequential run reads the bumped `seq` and claims cleanly.
- **Fence `__resume__` (`NULL_TASK_ID`) only** — rejected: bypassed by dict-form
  `Command(resume={id: val})`, which skips the upfront `__resume__` write.

## Consequences

- Concurrent resumes from an interrupted checkpoint—both scalar `Command(resume=val)` and
  dict-form `Command(resume={id: val})`—no longer silently overwrite each other's pending writes;
  one wins and the loser raises `ThreadConflictError`.
- Both `aput` and `aput_writes` remain a single SQL round trip, upstream's conformance suite
  passes unchanged, parallel `Send` tasks of one run stay admitted, and `opc_thread_head` stays
  unindexed beyond its primary key (HOT updates preserved).
- `abs(claim_seq) = h.seq` automatically invalidates any claim if an older replica (rolling
  deploy) or `copy_thread` advances `seq` without updating `claim_seq`.
- The fence remains optimistic: under concurrent resumes, the losing run's node can still execute
  side effects before its `aput_writes` is refused. Applications with side-effecting interrupt
  nodes should still serialize resumes per `thread_id` above the checkpointer.
- Repeated `aget_tuple` calls on an unchanged thread produce distinct `__opc_head` tokens; callers
  comparing full `CheckpointTuple` objects across reads must strip `__opc_head`.
- Subgraph-only interrupts (`checkpoint_ns <> ''`) remain unfenced per [ADR-0017](0017-fence-scope.md).
- Adds `OPC_MIGRATIONS` version 9 (`OPC_HEAD = 9`).

## References

- [Issue #36](https://github.com/davidallada/open-postgres-checkpointer/issues/36)
- [ADR-0017](0017-fence-scope.md), [ADR-0018](0018-fence-token.md), [ADR-0024](0024-no-head-time-index.md), [ADR-0039](0039-out-of-scope.md)
- [fence-and-expiry.md §2](../design/fence-and-expiry.md)
