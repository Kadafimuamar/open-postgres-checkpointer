"""``just bench-ab <base> <fix> [-- <harness args>]``: an A/B of two commits on one host.

Runs the ``four-arm`` case on a clean checkout of each commit in the order base, fix, base,
fix, and copies each run's ledger directory (``<date>-<sha>-ab<n>``) into
``benchmarks/results/``. With no harness arguments that is every arm, upstream with and
without pipeline mode, so the benchmark rule holds. Then it prints one table over every
repetition of every run and writes it to the last run's ``_ab.md``.

The table is read from each run's output (its record's ``stdout_path``), not the cells:
cells are gitignored, so the ``.out`` is what a committed ledger keeps. ``--summarize DIR...``
tables runs already in the ledger, of ``four_arm.py`` or ``core_set.py``; the first
directory's commit is the base.
"""

from __future__ import annotations

import argparse
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import run_all

if TYPE_CHECKING:
    from collections.abc import Sequence

HERE = Path(__file__).resolve().parent
RESULTS = HERE / "results"
TABLE = "_ab.md"

#: One repetition's line: ``[<prefix> ]<workload> N=|K=<n> rep=<r> <arm>[:] <metrics>``.
#: After ``<arm>:`` (op and ``split`` lines) the metrics are the rest of the line; without
#: the colon the first metric is one word, which ends a two-word arm (``upstream pipeline``).
_REP_LINE = re.compile(
    r"\s*(?P<prefix>(?:\S+ )?)(?P<workload>W-\S+)\s+(?P<size>[NK]=\d+)\s+rep=\d+\s+"
    r"(?P<arm>[^=:]+?)(?::\s+|\s+(?=[^\s=]+=))(?P<metrics>.*)"
)
#: A line naming one repetition. Aggregates (``SUMMARY``, ``LAG``, ``CONC-MEDIAN``'s
#: ``per rep=1.97, ...``) have none; one that ``_REP_LINE`` cannot read is an error.
_HAS_REP = re.compile(r"(?<!\S)rep=\d+\s")
#: ``core_set.py``'s line, one per arm and point of a run: ``<workload> <arm> steps=<n> <metrics>``.
_STEPS_LINE = re.compile(
    r"(?P<workload>\S+)\s+(?P<arm>\S+)\s+(?P<size>steps=\d+)\s+(?P<metrics>.*)"
)
#: A line naming one ``core_set.py`` point; one ``_STEPS_LINE`` cannot read is an error.
_HAS_STEPS = re.compile(r"(?<!\S)steps=\d+(?!\S)")
_NUM = r"-?[\d,]+(?:\.\d+)?"
#: ``name=value[unit]`` or ``name p50/p95=a/b[unit]``; a quoted or non-numeric value
#: (``toast='pglz'``, ``roundtrip=ok(...)``) does not match.
_METRIC = re.compile(
    rf"(?P<name>[A-Za-z_][\w/() -]*?)=\s*(?P<a>{_NUM})(?:/(?P<b>{_NUM}))?(?P<unit>[A-Za-z%]*)"
)

Key = tuple[str, str, str]  # (where, arm, metric)


def parse_reps(text: str) -> dict[Key, list[float]]:
    """Every repetition's value of each (where, arm, metric) in a ``four_arm.py`` or
    ``core_set.py`` output."""
    values: dict[Key, list[float]] = {}
    for line in text.splitlines():
        row = _REP_LINE.fullmatch(line) or _STEPS_LINE.fullmatch(line)
        if not row:
            if _HAS_REP.search(line) or _HAS_STEPS.search(line):
                msg = f"a repetition line the A/B table cannot read: {line!r}"
                raise ValueError(msg)
            continue
        where = f"{row.groupdict().get('prefix') or ''}{row['workload']} {row['size']}"
        arm = row["arm"].strip()
        # One line is one repetition: a label it names twice would pool two values.
        seen: set[str] = set()
        for m in _METRIC.finditer(row["metrics"]):
            name = m["name"].strip()
            pairs = [(name, m["a"])]
            if m["b"] is not None:
                if "p50/p95" not in name:
                    msg = f"a value pair that is not p50/p95 in {line!r}"
                    raise ValueError(msg)
                pairs = [
                    (name.replace("p50/p95", "p50"), m["a"]),
                    (name.replace("p50/p95", "p95"), m["b"]),
                ]
            for metric, value in pairs:
                label = f"{metric} ({m['unit']})" if m["unit"] else metric
                if label in seen:
                    msg = f"metric {label!r} named twice in {line!r}"
                    raise ValueError(msg)
                seen.add(label)
                values.setdefault((where, arm, label), []).append(
                    float(value.replace(",", ""))
                )
    return values


def _fmt(x: float, sign: str = "") -> str:
    # Three places: a median of two 2-place values is exact, so the table never rounds.
    return f"{x:{sign},.3f}".rstrip("0").rstrip(".")


def _side(xs: list[float]) -> list[str]:
    if not xs:
        return ["0", "-", "-", "-"]
    lo, hi = min(xs), max(xs)
    return [
        str(len(xs)),
        _fmt(statistics.median(xs)),
        f"{_fmt(lo)}..{_fmt(hi)}",
        _fmt(hi - lo),
    ]


def _change(base: list[float], fix: list[float]) -> str:
    if not base or not fix:
        return "-"
    b, f = statistics.median(base), statistics.median(fix)
    pct = f" ({(f - b) / b * 100:+.1f}%)" if b else ""
    return _fmt(f - b, "+") + pct


def _record(d: Path) -> dict[str, Any]:
    """The one run record in ledger directory *d*."""
    records = run_all.run_records(d)
    if len(records) != 1:
        msg = f"{d}: an A/B needs one run record per directory, got {len(records)}"
        raise SystemExit(msg)
    return records[0]


def summarize(dirs: Sequence[Path]) -> str:
    """One Markdown table over every repetition of every run in *dirs*.

    The base is the first directory's commit; every directory must be a run of the base
    or of one other commit.
    """
    records = [_record(d) for d in dirs]
    shas = list(dict.fromkeys(r["commit"]["sha"] for r in records))
    if len(shas) != 2:
        msg = f"an A/B needs runs of exactly two commits, got {len(shas)}: {shas}"
        raise SystemExit(msg)
    base, fix = shas
    by_sha: dict[str, dict[Key, list[float]]] = {base: {}, fix: {}}
    for d, r in zip(dirs, records, strict=True):
        for key, xs in parse_reps(
            (d / r["stdout_path"]).read_text(encoding="utf-8")
        ).items():
            by_sha[r["commit"]["sha"]].setdefault(key, []).extend(xs)

    lines = [
        f"# A/B: base {base[:7]}, fix {fix[:7]}",
        "",
        "Runs, in the order they ran, with provenance from each run record:",
        "",
    ]
    ran = sorted(
        zip(dirs, records, strict=True),
        key=lambda run: datetime.fromisoformat(run[1]["ts"]),
    )
    for d, r in ran:
        lines.append(f"- `{d.name}`: {run_all.provenance(r)}")
    lines += [
        "",
        "Every repetition of every run: n, median, min..max and spread (max - min) per"
        " side; change is the fix median minus the base median.",
        "",
        "| where | arm | metric | base n | base median | base min..max | base spread"
        " | fix n | fix median | fix min..max | fix spread | change |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for key in dict.fromkeys([*by_sha[base], *by_sha[fix]]):
        b, f = by_sha[base].get(key, []), by_sha[fix].get(key, [])
        cells = [*key, *_side(b), *_side(f), _change(b, f)]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


# ─────────────────────────────────────────────────────────────────────── run


def _git(*args: str, cwd: Path) -> str:
    # `git` from PATH with fixed arguments and the caller's commit names.
    proc = subprocess.run(  # noqa: S603
        ["git", *args],  # noqa: S607
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout.strip()


def checkout(repo: Path, sha: str, dest: Path) -> None:
    """A clean checkout of *sha* at *dest*. A clone sharing *repo*'s objects has every
    commit *repo* has, and its run records the real sha and a clean tree."""
    _git(
        "clone", "--quiet", "--shared", "--no-checkout", str(repo), str(dest), cwd=repo
    )
    _git("checkout", "--quiet", "--detach", sha, cwd=dest)


def _run(tree: Path, tag: str, harness_args: list[str]) -> Path:
    """The commit's own runner on the ``four-arm`` case; returns the copied ledger dir."""
    cmd = ["uv", "run", "--frozen", "python", "benchmarks/run_all.py", "--ledger"]
    cmd += ["--tag", tag, "--case", "four-arm", "--", *harness_args]
    ledger = None
    with subprocess.Popen(  # noqa: S603 — fixed command, the caller's harness arguments
        cmd,
        cwd=tree,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    ) as proc:
        assert proc.stdout is not None  # noqa: S101 — stdout=PIPE
        for line in proc.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            if line.startswith("# ledger: "):
                ledger = tree / line.removeprefix("# ledger: ").strip()
    if ledger is None:
        msg = f"# bench-ab: {tag} in {tree} exited {proc.returncode} before writing a ledger"
        raise SystemExit(msg)
    passed = proc.returncode == 0
    # A failed run is kept outside benchmarks/results/, so it is never read as a result.
    dest = (
        RESULTS / ledger.name
        if passed
        else Path(tempfile.gettempdir()) / f"opc-ab-failed-{ledger.name}"
    )
    if dest.exists():
        shutil.rmtree(dest)
    shutil.copytree(ledger, dest)
    if not passed:
        msg = (
            f"# bench-ab: {tag} exited {proc.returncode}; its run is kept at {dest}; "
            "the A/B stops here"
        )
        raise SystemExit(msg)
    return dest


def main(argv: list[str]) -> int:
    own, harness_args = (
        (argv[: argv.index("--")], argv[argv.index("--") + 1 :])
        if "--" in argv
        else (argv, [])
    )
    parser = argparse.ArgumentParser(
        prog="_ab.py",
        description="Run the four-arm case on two commits as base, fix, base, fix and "
        "table every repetition; arguments after `--` go to the harness.",
    )
    parser.add_argument("commits", nargs="*", metavar="COMMIT", help="base, then fix")
    parser.add_argument(
        "--summarize",
        nargs="+",
        type=Path,
        metavar="DIR",
        help="table these ledger directories instead of running; the first one's "
        "commit is the base",
    )
    args = parser.parse_args(own)

    if args.summarize:
        if args.commits or harness_args:
            parser.error(
                "--summarize runs nothing: name no commits or harness arguments"
            )
        dirs: list[Path] = args.summarize
    else:
        if len(args.commits) != 2:
            parser.error("name a base and a fix commit")
        repo = HERE.parent
        shas = [
            _git("rev-parse", "--verify", f"{c}^{{commit}}", cwd=repo)
            for c in args.commits
        ]
        if shas[0] == shas[1]:
            parser.error("base and fix are the same commit")
        with tempfile.TemporaryDirectory(prefix="opc-ab-") as tmp:
            trees = {sha: Path(tmp) / sha for sha in shas}
            for sha, tree in trees.items():
                checkout(repo, sha, tree)
            dirs = [
                _run(trees[sha], f"ab{n}", harness_args) for n in (1, 2) for sha in shas
            ]

    table = summarize(dirs)
    sys.stdout.write("\n" + table)
    (dirs[-1] / TABLE).write_text(table, encoding="utf-8")
    sys.stdout.write(f"# table: {dirs[-1] / TABLE}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
