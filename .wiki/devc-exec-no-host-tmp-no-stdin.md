---
type: gotcha
title: devc exec cannot see host /tmp or forward stdin
description: devc exec -- python3 on a host /tmp script fails with ENOENT, and a piped script into python3 - prints nothing; host /tmp is not mounted, so pass the script inline with -c or keep it in the worktree.
tags: [devcontainer, portability]
generated: {by: okf-wiki/unknown, at: 2026-12-14T15:33:41Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-14T15:33:41Z, commit: d1fbb94c12a5}
sources:
  - {id: s1, resource: "observed on devc exec <worktree> -- ls /tmp/opc-roadmap/pr-99.md, 2026-12-14: No such file or directory, rc=2 while the file existed on the host", title: Host /tmp file is absent inside the dev container}
  - {id: s2, resource: "observed on echo 'print(\"stdin-ok\")' | devc exec <worktree> -- python3 -, 2026-12-14: rc=0 and no output", title: Piped stdin never reaches python inside devc exec}
  - {id: s3, resource: .devcontainer/devcontainer.json, title: "Mounts bind only the workspace folder and the listed .devcontainer and cache paths, not host /tmp"}
---

# devc exec cannot see host /tmp or forward stdin

## Symptom

A script under the host's `/tmp` fails inside the container: `devc exec <worktree> -- ls /tmp/opc-roadmap/pr-99.md` returns `No such file or directory`, rc=2, although the file exists on the host[^s1]. Piping a script into `devc exec <worktree> -- python3 -` exits 0 and prints nothing[^s2].

## What fails

- Any host-`/tmp` path passed to `devc exec`.
- `python3 -` reading its script from a piped stdin.

## What works

Pass the script inline, as the #99 calibrate worker did: `devc exec <worktree> -- python3 -c "$(cat /path/to/script.py)"`, with the script file read on the host. Or keep the script inside the worktree, which the container does see.

## Why

The mounts in `.devcontainer/devcontainer.json` bind only the workspace folder, the `.devcontainer` helper files and the cache volumes, so host `/tmp` does not exist in the container[^s3]. The stdin symptom is observed only; the cause is not confirmed. Inferred: `devc exec` drops stdin. Check: run `devc exec` with a `python3 -c 'import sys; print(sys.stdin.read())'` probe and compare with and without a pipe.

## Verify

- `.devcontainer/devcontainer.json` :: `"workspaceMount"`
