---
type: gotcha
title: with_allowlist clone drops saver attributes set on the saver
description: "with_allowlist clone of a LangGraph saver: a count kept as a plain attribute loses updates made on the clone; keep it in a holder shared by reference, like _CodecState."
tags: [dependencies, concurrency]
generated: {by: okf-wiki/unknown, at: 2026-12-13T00:41:21Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-13T00:41:21Z, commit: a3947565ac70}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/65, title: PR 65 (open) keeps stats() counters in BaseCache and _CodecState}
  - {id: s2, resource: src/open_postgres_checkpointer/aio.py, title: "_CodecState docstring: shared across a saver and its with_allowlist() shallow clones"}
  - {id: s3, resource: tests/integration/test_saver_stats.py, title: test_an_allowlist_clone_counts_into_its_owners_stats}
  - {id: s4, resource: uv.lock, title: langgraph-checkpoint pinned at 4.3.2}
  - {id: s5, resource: "langgraph/checkpoint/base/__init__.py (installed langgraph-checkpoint copy, version not checked)", title: BaseCheckpointSaver.with_allowlist makes its clone with copy.copy(self)}
---

# with_allowlist clone drops saver attributes set on the saver

## Symptom

A count or flag kept as a plain attribute on the saver may read its old value after a graph
runs through a `with_allowlist()` clone. Cause unconfirmed: no run here reproduces it yet
(check: move one counter to a plain attribute and run the test named in Verify).

## What fails

A plain attribute written on a clone is not seen by the owning saver. This is unconfirmed here
(see Symptom); the state that is meant to be shared is held in `_CodecState`.

## What works

Keep saver-wide mutable state in a holder the clone shares by reference: `_CodecState`
(closing, patching switch, executor, stats counters) or `BaseCache`. Each counter has one
writer thread, so none needs a lock.

## Why

Observed: `_CodecState` is documented as shared across a saver and its `with_allowlist()`
shallow clones [^s2]. PR 65 puts its `stats()` counters there and in `BaseCache` for this
reason, and its integration test checks that a clone counts into its owner's stats [^s1][^s3].
Observed: the locked version is `langgraph-checkpoint` 4.3.2 [^s4]. Observed in an installed
copy of `langgraph-checkpoint` (not checked against 4.3.2): `with_allowlist` builds its clone
with `copy.copy(self)` [^s5].

Open question: whether a plain attribute is copied by value into the clone in 4.3.2, so that
updates on the clone never reach the owner. Confirm by reading the locked
`langgraph/checkpoint/base/__init__.py` and running the Verify test with a plain-attribute counter.

## Verify

- `src/open_postgres_checkpointer/aio.py` :: `_CodecState`
