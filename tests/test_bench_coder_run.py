"""Unit tests for ``benchmarks/coder_run.py``: the script runs as a real subprocess, with ``HOME``
in a temporary directory and a fake ``benchmarks/run_all.py`` in a temporary git repository.
"""

from __future__ import annotations

import importlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

# The script runs only on Linux Coder workspaces: it detaches with a new POSIX session and probes
# its pid with os.kill(pid, 0), which on Windows terminates the process.
pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="POSIX-only benchmark helper"
)

BENCH = Path(__file__).resolve().parents[1] / "benchmarks"
SCRIPT = BENCH / "coder_run.py"
sys.path.insert(0, str(BENCH))
coder_run = importlib.import_module("coder_run")


def _repo(tmp_path: Path, run_all: str) -> Path:
    repo = tmp_path / "repo"
    (repo / "benchmarks").mkdir(parents=True)
    (repo / "benchmarks" / "run_all.py").write_text(run_all)
    subprocess.run(["git", "init", "-q", str(repo)], check=True)  # noqa: S603, S607 — git from PATH
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(repo)]
    subprocess.run([*git, "add", "."], check=True)  # noqa: S603
    subprocess.run([*git, "commit", "-qm", "init"], check=True)  # noqa: S603
    return repo


def _script(repo: Path, home: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "HOME": str(home),
        "CODER_WORKSPACE_NAME": "ws",
        "CODER_WORKSPACE_ID": "id-1",
    }
    return subprocess.run(  # noqa: S603 — sys.executable and the script under test
        [sys.executable, str(SCRIPT), *args],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_start_returns_then_wait_reports_the_exit_code(tmp_path: Path) -> None:
    # The fake runner records its arguments and fails, so the exit code must reach exit.json.
    repo = _repo(
        tmp_path,
        "import json, sys, time\ntime.sleep(2)\nprint(json.dumps(sys.argv[1:]))\nsys.exit(3)\n",
    )
    home = tmp_path / "home"
    out = _script(
        repo,
        home,
        "start",
        "--case",
        "supervisor",
        "--tag",
        "t1",
        "--",
        "--tag",
        "harness",
    )
    assert out.returncode == 0, out.stderr
    assert not (
        home / "opc-bench" / "exit.json"
    ).exists()  # returned before the run ended
    manifest = json.loads(out.stdout)
    sha = subprocess.run(  # noqa: S603
        ["git", "-C", str(repo), "rev-parse", "HEAD"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    assert manifest["commit"] == sha.stdout.strip()
    assert manifest["workspace"] == {"name": "ws", "id": "id-1"}
    assert manifest["delete"]["arguments"] == {
        "workspace_id": "id-1",
        "transition": "delete",
    }
    assert manifest["command"][1:] == [
        "benchmarks/run_all.py",
        "--ledger",
        "--case",
        "supervisor",
        "--tag",
        "t1",
        "--",
        "--tag",
        "harness",
    ]
    stamp = time.strftime("%Y-%m-%d", time.gmtime())
    assert manifest["ledger_dir"] == str(
        repo / "benchmarks" / "results" / f"{stamp}-{sha.stdout[:7]}-t1"
    )
    assert json.loads((home / "opc-bench" / "manifest.json").read_text()) == manifest

    waited = _script(repo, home, "wait", "--timeout", "30")
    assert waited.returncode == 0, waited.stdout + waited.stderr
    assert json.loads(waited.stdout)["exit_code"] == 3
    log = (home / "opc-bench" / "run.log").read_text()
    assert json.loads(log) == manifest["command"][2:]


def test_start_refuses_a_second_run(tmp_path: Path) -> None:
    repo = _repo(tmp_path, "")
    home = tmp_path / "home"
    assert _script(repo, home, "start").returncode == 0
    second = _script(repo, home, "start")
    assert second.returncode != 0
    assert "one run per workspace" in second.stderr


def test_wait_times_out_while_the_run_is_going(tmp_path: Path) -> None:
    repo = _repo(tmp_path, "import time\ntime.sleep(3)\n")
    home = tmp_path / "home"
    assert _script(repo, home, "start").returncode == 0
    waited = _script(repo, home, "wait", "--timeout", "0.2")
    assert waited.returncode == 1
    assert "still running" in waited.stdout
    assert _script(repo, home, "wait", "--timeout", "30").returncode == 0


def test_wait_reports_a_run_killed_before_its_exit_record(tmp_path: Path) -> None:
    gone = subprocess.Popen([sys.executable, "-c", ""])
    gone.wait()
    state = tmp_path / "home" / "opc-bench"
    state.mkdir(parents=True)
    manifest = {
        "exit": str(state / "exit.json"),
        "log": str(state / "run.log"),
        "pid": gone.pid,
    }
    (state / "manifest.json").write_text(json.dumps(manifest))
    waited = _script(tmp_path, tmp_path / "home", "wait", "--timeout", "5")
    assert waited.returncode == 0
    assert json.loads(waited.stdout)["exit_code"] is None


def test_tag_is_read_before_the_harness_arguments_only() -> None:
    assert coder_run._tag(["--case", "x", "--tag", "a", "--", "--tag", "b"]) == "a"
    assert coder_run._tag(["--tag=a"]) == "a"
    assert coder_run._tag(["--case", "x", "--", "--tag", "b"]) is None
