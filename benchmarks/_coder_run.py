"""Run one ledger benchmark detached on a Coder workspace, so no agent waits on it.

Copy this file outside the checkout, so the run stays on a clean commit (an older commit does
not have it), and run it from the repository root on the workspace (README "Detached runs on
Coder")::

    uv run python ~/opc-bench/_coder_run.py start --case supervisor --tag sup
    uv run python ~/opc-bench/_coder_run.py wait
    uv run python ~/opc-bench/_coder_run.py baseline core-b3-mixed-ours-delta

``start`` writes ``~/opc-bench/manifest.json``, starts ``run_all.py --ledger <args>`` in its
own session and returns at once, printing the manifest. When the run ends, it writes
``~/opc-bench/exit.json``: the exit code and the ledger directory the run wrote. ``wait``
returns when the run is over (exit 0, printing ``exit.json``), or exits 1 when it is still
running after ``--timeout`` seconds. ``baseline <unit>`` starts one unit of :data:`BASELINE`
(``baseline`` alone lists them), and ``check <run dir>...``, run where the dirs were
collected, judges a fanned-out baseline. Linux only.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

#: A fixed place, so the collector needs only the workspace name to find the run.
STATE = Path.home() / "opc-bench"
MANIFEST = STATE / "manifest.json"
LOG = STATE / "run.log"
EXIT = STATE / "exit.json"
#: The line run_all.py prints before its harnesses run: the ledger directory, from the repo root.
_LEDGER_LINE = re.compile(r"^# ledger: (benchmarks/results/\S+)$", re.MULTILINE)
#: A ledger directory's name: ``<UTC date>-<short sha>-<tag>``.
_RUN_DIR = re.compile(r"^\d{4}-\d{2}-\d{2}-[0-9a-f]+-(?P<tag>.+)$")

#: The release baseline, one ledger run per workspace, all at one commit: each unit's
#: ``--tag`` and its ``run_all.py`` case and harness arguments. Benchmark 3 runs as its six
#: threads, one per graph and arm, so no unit runs much past the ``four-arm`` case.
BASELINE: dict[str, tuple[str, ...]] = {
    **{
        case: (case,)
        for case in (
            *("four-arm", "large", "listing", "history", "fleet"),
            *("concurrency", "supervisor", "retention", "small-values"),
        )
    },
    "core-b1": ("core", "--benches", "1"),
    "core-b2": ("core", "--benches", "2"),
    **{
        f"core-b3-{kind}-{arm}": (
            "core",
            "--benches",
            "3",
            "--long-kinds",
            kind,
            "--arms",
            arm,
        )
        for kind, arms in (
            ("plain", ("upstream", "ours")),
            ("delta", ("upstream-delta", "ours-delta")),
            ("mixed", ("upstream-delta", "ours-delta")),
        )
        for arm in arms
    },
}


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def start(args: list[str]) -> int:
    if MANIFEST.exists():
        sys.exit(f"{MANIFEST} exists: one run per workspace")
    repo = Path.cwd()
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"],  # noqa: S607 — `git` from PATH, as _facts.py runs it
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    workspace_id = os.environ.get("CODER_WORKSPACE_ID")
    manifest = {
        "workspace": {
            "name": os.environ.get("CODER_WORKSPACE_NAME"),
            "id": workspace_id,
        },
        "commit": sha,
        "cwd": str(repo),
        "command": [sys.executable, "benchmarks/run_all.py", "--ledger", *args],
        "log": str(LOG),
        "exit": str(EXIT),
        "started_at": _now(),
        "delete": {
            "tool": "coderagents-coder_create_workspace_build",
            "arguments": {"workspace_id": workspace_id, "transition": "delete"},
        },
    }
    STATE.mkdir(parents=True, exist_ok=True)
    with LOG.open("w") as log:
        # Its own session: the run outlives the shell that started it.
        child = subprocess.Popen(  # noqa: S603 — sys.executable and this script
            [sys.executable, __file__, "_run", *manifest["command"]],
            cwd=repo,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    manifest["pid"] = child.pid
    MANIFEST.write_text(json.dumps(manifest, indent=2) + "\n")
    sys.stdout.write(MANIFEST.read_text())
    return 0


def _run(command: list[str]) -> int:
    code = subprocess.run(command, check=False).returncode  # noqa: S603 — the command start built
    found = _LEDGER_LINE.findall(LOG.read_text(errors="replace"))
    record = {
        "exit_code": code,
        "finished_at": _now(),
        "ledger_dir": str(Path.cwd() / found[-1]) if found else None,
    }
    # Written whole or not at all: wait reads it as soon as it exists.
    tmp = EXIT.with_name(EXIT.name + ".tmp")
    tmp.write_text(json.dumps(record) + "\n")
    tmp.replace(EXIT)
    return 0


def _alive(pid: int) -> bool:
    # Linux /proc: a zombie (state Z) has exited but still answers os.kill(pid, 0).
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except FileNotFoundError:
        return False
    return stat.rsplit(")", 1)[1].split()[0] != "Z"


def baseline(unit: str | None) -> int:
    if unit is None:
        for name, (case, *harness) in BASELINE.items():
            sys.stdout.write(f"{name}: --case {case} -- {' '.join(harness)}\n")
        return 0
    if unit not in BASELINE:
        sys.exit(f"no baseline unit {unit!r}; units: {', '.join(BASELINE)}")
    case, *harness = BASELINE[unit]
    return start(["--case", case, "--tag", unit, "--", *harness])


def check(dirs: list[Path]) -> int:
    """Each run's provenance, the fan-out's wall time against its longest run; exit 1 on a
    missing or extra unit, more than one commit, or a run that failed, is dirty or contended."""
    problems: list[str] = []
    records: dict[str, tuple[Path, dict[str, Any]]] = {}
    for d in dirs:
        found = _RUN_DIR.match(d.name)
        tag = found["tag"] if found else d.name
        runs = [
            r
            for f in sorted(d.glob("*.json"))
            if (r := json.loads(f.read_text())).get("kind") == "run"
        ]
        if tag not in BASELINE or tag in records or len(runs) != 1:
            problems.append(f"{d}: not one run of a new baseline unit")
            continue
        records[tag] = (d, runs[0])
    problems += [f"{u}: no run" for u in BASELINE if u not in records]
    spans: list[tuple[float, float]] = []
    for d, r in records.values():
        host = r["host"]
        end = datetime.datetime.fromisoformat(r["ts"]).timestamp()
        spans.append((end - r["duration_s"], end))
        sys.stdout.write(
            f"{d.name}: {r['verdict']} {r['duration_s']:.0f}s "
            f"dirty={r['commit']['dirty']} contended={host['contended']} "
            f"io full peak={host.get('io_full_peak')} "
            f"load/core peak={host.get('load_per_core_peak')}\n"
        )
        if (
            r["verdict"] != "PASS"
            or r["commit"]["dirty"]
            or host["contended"] is not False
        ):
            problems.append(f"{d.name}: not a quotable run; re-run it")
    shas = {r["commit"]["sha"] for _, r in records.values()}
    if len(shas) > 1:
        problems.append(f"runs of {len(shas)} commits: {sorted(shas)}")
    if spans:
        wall = max(e for _, e in spans) - min(s for s, _ in spans)
        longest = max(e - s for s, e in spans)
        sys.stdout.write(f"wall {wall:.0f}s, longest run {longest:.0f}s\n")
    for p in problems:
        sys.stdout.write(f"PROBLEM {p}\n")
    return 1 if problems else 0


def wait(timeout: float) -> int:
    pid = json.loads(MANIFEST.read_text())["pid"]
    deadline = time.monotonic() + timeout
    while True:
        # Liveness first: the run writes exit.json before it ends, so a dead pid means it is there now.
        alive = _alive(pid)
        if EXIT.exists():
            sys.stdout.write(EXIT.read_text())
            return 0
        if not alive:
            # Killed (an OOM, a lost pod) before it could record its exit: still over.
            error = f"run ended without {EXIT}; read {LOG}"
            sys.stdout.write(json.dumps({"exit_code": None, "error": error}) + "\n")
            return 0
        if time.monotonic() >= deadline:
            sys.stdout.write(f"still running after {timeout:g}s; log: {LOG}\n")
            return 1
        time.sleep(2)


def main() -> int:
    # Dispatched by hand: argparse would consume the runner's own flags and its "--".
    cmd, rest = (sys.argv[1], sys.argv[2:]) if len(sys.argv) > 1 else ("", [])
    if cmd == "start":
        return start(rest)
    if cmd == "_run":
        return _run(rest)
    if cmd == "baseline":
        return baseline(rest[0] if rest else None)
    if cmd == "check":
        return check([Path(d) for d in rest])
    if cmd == "wait":
        parser = argparse.ArgumentParser(prog="_coder_run.py wait")
        parser.add_argument(
            "--timeout", type=float, default=45, help="seconds (default 45)"
        )
        return wait(parser.parse_args(rest).timeout)
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main())
