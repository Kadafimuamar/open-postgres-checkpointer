"""Run one ledger benchmark detached on a Coder workspace, so no agent waits on it.

Run it from the repository root on the workspace (README "Detached runs on Coder")::

    uv run python benchmarks/coder_run.py start --case supervisor --tag sup
    uv run python benchmarks/coder_run.py wait --timeout 240

``start`` writes ``~/opc-bench/manifest.json``, starts ``run_all.py --ledger <args>`` in its
own session and returns at once, printing the manifest. When the run ends, it writes
``~/opc-bench/exit.json``. ``wait`` returns when the run is over (exit 0, printing
``exit.json``), or exits 1 when it is still running after ``--timeout`` seconds.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

#: A fixed place, so the collector needs only the workspace name to find the run.
STATE = Path.home() / "opc-bench"


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _tag(args: list[str]) -> str | None:
    """The runner's ``--tag``, which names the ledger directory; flags after ``--`` are the harness's."""
    head = args[: args.index("--")] if "--" in args else args
    for i, arg in enumerate(head):
        if arg == "--tag" and i + 1 < len(head):
            return head[i + 1]
        if arg.startswith("--tag="):
            return arg.removeprefix("--tag=")
    return None


def start(args: list[str]) -> int:
    manifest_path = STATE / "manifest.json"
    if manifest_path.exists():
        sys.exit(f"{manifest_path} exists: one run per workspace")
    repo = Path.cwd()
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"],  # noqa: S607 — `git` from PATH, as _facts.py runs it
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    # The same name run_all.py gives the directory (its date is taken when the run starts).
    stamp = f"{time.strftime('%Y-%m-%d', time.gmtime())}-{sha[:7]}"
    tag = _tag(args)
    workspace_id = os.environ.get("CODER_WORKSPACE_ID")
    manifest = {
        "workspace": {
            "name": os.environ.get("CODER_WORKSPACE_NAME"),
            "id": workspace_id,
        },
        "commit": sha,
        "cwd": str(repo),
        "command": [sys.executable, "benchmarks/run_all.py", "--ledger", *args],
        "ledger_dir": str(
            repo / "benchmarks" / "results" / (f"{stamp}-{tag}" if tag else stamp)
        ),
        "log": str(STATE / "run.log"),
        "exit": str(STATE / "exit.json"),
        "started_at": _now(),
        "delete": {
            "tool": "coderagents-coder_create_workspace_build",
            "arguments": {"workspace_id": workspace_id, "transition": "delete"},
        },
    }
    STATE.mkdir(parents=True, exist_ok=True)
    with (STATE / "run.log").open("w") as log:
        # Its own session: the run outlives the shell that started it.
        child = subprocess.Popen(  # noqa: S603 — sys.executable and this script
            [sys.executable, __file__, "_run", manifest["exit"], *manifest["command"]],
            cwd=repo,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    manifest["pid"] = child.pid
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    sys.stdout.write(manifest_path.read_text())
    return 0


def _run(exit_path: str, command: list[str]) -> int:
    code = subprocess.run(command, check=False).returncode  # noqa: S603 — the command start built
    Path(exit_path).write_text(
        json.dumps({"exit_code": code, "finished_at": _now()}) + "\n"
    )
    return 0


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def wait(timeout: float) -> int:
    manifest = json.loads((STATE / "manifest.json").read_text())
    exit_path = Path(manifest["exit"])
    deadline = time.monotonic() + timeout
    while True:
        if exit_path.exists():
            sys.stdout.write(exit_path.read_text())
            return 0
        if not _alive(manifest["pid"]):
            # Killed (an OOM, a lost pod) before it could record its exit: still over.
            error = f"run ended without {exit_path}; read {manifest['log']}"
            sys.stdout.write(json.dumps({"exit_code": None, "error": error}) + "\n")
            return 0
        if time.monotonic() >= deadline:
            sys.stdout.write(
                f"still running after {timeout:g}s; log: {manifest['log']}\n"
            )
            return 1
        time.sleep(2)


def main() -> int:
    # Dispatched by hand: argparse would consume the runner's own flags and its "--".
    cmd, rest = (sys.argv[1], sys.argv[2:]) if len(sys.argv) > 1 else ("", [])
    if cmd == "start":
        return start(rest)
    if cmd == "_run":
        return _run(rest[0], rest[1:])
    if cmd == "wait":
        parser = argparse.ArgumentParser(prog="coder_run.py wait")
        parser.add_argument(
            "--timeout", type=float, default=240, help="seconds (default 240)"
        )
        return wait(parser.parse_args(rest).timeout)
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main())
