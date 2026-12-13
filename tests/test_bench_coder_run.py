"""Unit tests for ``benchmarks/_coder_run.py``: the script runs as a real subprocess from outside
the repository it runs in (as on a workspace), with ``HOME`` in a temporary directory and a fake
``benchmarks/run_all.py`` in a temporary git repository.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

# The script runs only on Linux Coder workspaces: it detaches with a new POSIX session and reads
# its run's state from /proc; on Windows Path.home() also ignores HOME.
pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Linux-only benchmark helper"
)

SCRIPT = Path(__file__).resolve().parents[1] / "benchmarks" / "_coder_run.py"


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


def _wait_record(repo: Path, home: Path) -> dict[str, object]:
    waited = _script(repo, home, "wait", "--timeout", "30")
    assert waited.returncode == 0, waited.stdout + waited.stderr
    return json.loads(waited.stdout)


def _manifest_with_pid(home: Path, pid: int) -> None:
    state = home / "opc-bench"
    state.mkdir(parents=True)
    (state / "manifest.json").write_text(json.dumps({"pid": pid}))


#: A runner that prints its arguments and the ledger line run_all.py prints, then fails.
_RUNNER = """import json, sys, time
time.sleep(2)
print(json.dumps(sys.argv[1:]))
print("# ledger: benchmarks/results/2026-01-01-abc1234-t1")
sys.exit(3)
"""


def test_start_returns_at_once_with_the_manifest(tmp_path: Path) -> None:
    repo = _repo(tmp_path, _RUNNER)
    home = tmp_path / "home"
    out = _script(repo, home, "start", "--case", "supervisor", "--", "--tag", "x")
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
    assert manifest["cwd"] == str(repo)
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
        "--",
        "--tag",
        "x",
    ]
    assert json.loads((home / "opc-bench" / "manifest.json").read_text()) == manifest


def test_exit_record_carries_the_exit_code_and_the_ledger_dir_the_run_printed(
    tmp_path: Path,
) -> None:
    repo = _repo(tmp_path, _RUNNER)
    home = tmp_path / "home"
    assert _script(repo, home, "start", "--case", "supervisor").returncode == 0
    record = _wait_record(repo, home)
    assert record["exit_code"] == 3
    assert record["ledger_dir"] == str(
        repo / "benchmarks/results/2026-01-01-abc1234-t1"
    )
    log = (home / "opc-bench" / "run.log").read_text().splitlines()
    assert json.loads(log[0]) == ["--ledger", "--case", "supervisor"]


def test_exit_record_has_no_ledger_dir_when_the_run_printed_none(
    tmp_path: Path,
) -> None:
    repo = _repo(tmp_path, "")
    home = tmp_path / "home"
    assert _script(repo, home, "start").returncode == 0
    record = _wait_record(repo, home)
    assert record["exit_code"] == 0
    assert record["ledger_dir"] is None


def test_the_run_has_its_own_session(tmp_path: Path) -> None:
    # A run in the starting shell's session would die with that shell when the MCP call ends.
    repo = _repo(tmp_path, "import time\ntime.sleep(3)\n")
    home = tmp_path / "home"
    out = _script(repo, home, "start")
    assert out.returncode == 0, out.stderr
    assert os.getsid(json.loads(out.stdout)["pid"]) != os.getsid(0)
    _wait_record(repo, home)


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
    _wait_record(repo, home)


def test_wait_reports_a_run_killed_before_its_exit_record(tmp_path: Path) -> None:
    gone = subprocess.Popen([sys.executable, "-c", ""])
    gone.wait()
    _manifest_with_pid(tmp_path / "home", gone.pid)
    assert _wait_record(tmp_path, tmp_path / "home")["exit_code"] is None


def test_wait_treats_a_zombie_run_as_over(tmp_path: Path) -> None:
    zombie = subprocess.Popen([sys.executable, "-c", ""])
    # Not reaped until after wait: the exited child stays a zombie that os.kill(pid, 0) still finds.
    while (
        Path(f"/proc/{zombie.pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    ):
        time.sleep(0.01)
    _manifest_with_pid(tmp_path / "home", zombie.pid)
    waited = _script(tmp_path, tmp_path / "home", "wait", "--timeout", "3")
    zombie.wait()
    assert waited.returncode == 0, waited.stdout
    assert json.loads(waited.stdout)["exit_code"] is None


def test_baseline_starts_a_unit_under_its_own_tag(tmp_path: Path) -> None:
    repo = _repo(tmp_path, "")
    home = tmp_path / "home"
    out = _script(repo, home, "baseline", "core-b3-mixed-ours-delta")
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout)["command"][2:] == [
        "--ledger",
        "--case",
        "core",
        "--tag",
        "core-b3-mixed-ours-delta",
        "--",
        "--benches",
        "3",
        "--long-kinds",
        "mixed",
        "--arms",
        "ours-delta",
    ]
    _wait_record(repo, home)


def test_baseline_refuses_an_unknown_unit(tmp_path: Path) -> None:
    out = _script(tmp_path, tmp_path / "home", "baseline", "core-b3")
    assert out.returncode != 0
    assert "no baseline unit" in out.stderr
    assert not (tmp_path / "home" / "opc-bench").exists()


def _units() -> list[str]:
    listed = _script(Path.cwd(), Path.cwd(), "baseline").stdout.splitlines()
    return [line.split(":")[0] for line in listed]


def _ledger(tmp_path: Path, units: list[str], **changed: object) -> list[Path]:
    """One passing run dir per unit, each 100 s long and starting 10 s after the one before."""
    dirs: list[Path] = []
    for i, unit in enumerate(units):
        d = tmp_path / f"2026-12-13-abc1234-{unit}"
        d.mkdir()
        record: dict[str, object] = {
            "kind": "run",
            "verdict": "PASS",
            "duration_s": 100.0,
            "ts": f"2026-12-13T00:{i // 6:02d}:{i % 6 * 10:02d}+00:00",
            "commit": {"sha": "abc1234" + "0" * 33, "dirty": False},
            "host": {
                "contended": False,
                "io_full_peak": 0.1,
                "load_per_core_peak": 0.2,
            },
        }
        if unit == units[0]:
            record.update(changed)
        (d / "x.py.json").write_text(json.dumps(record))
        (d / "_env.json").write_text("{}")
        dirs.append(d)
    return dirs


def _check(dirs: list[Path]) -> subprocess.CompletedProcess[str]:
    return _script(Path.cwd(), Path.cwd(), "check", *map(str, dirs))


def test_check_passes_a_full_baseline_and_prints_its_wall_time(tmp_path: Path) -> None:
    units = _units()
    out = _check(_ledger(tmp_path, units))
    assert out.returncode == 0, out.stdout
    # The last run ends (len(units) - 1) * 10 s after the first ends; each lasted 100 s.
    assert f"wall {(len(units) - 1) * 10 + 100}s, longest run 100s" in out.stdout


@pytest.mark.parametrize(
    "changed",
    [
        {"verdict": "FAIL"},
        {"commit": {"sha": "f" * 40, "dirty": False}},
        {"commit": {"sha": "abc1234" + "0" * 33, "dirty": True}},
        {"host": {"contended": True}},
        {"host": {"contended": None}},
    ],
    ids=["failed", "other-commit", "dirty", "contended", "load-not-measured"],
)
def test_check_refuses_a_run_it_cannot_quote(
    tmp_path: Path, changed: dict[str, object]
) -> None:
    out = _check(_ledger(tmp_path, _units(), **changed))
    assert out.returncode == 1
    assert "PROBLEM" in out.stdout


def test_check_refuses_a_missing_or_unknown_unit(tmp_path: Path) -> None:
    dirs = _ledger(tmp_path, [*_units()[1:], "nightly"])
    out = _check(dirs)
    assert out.returncode == 1
    assert f"PROBLEM {_units()[0]}: no run" in out.stdout
    assert "nightly: not one run of a new baseline unit" in out.stdout
