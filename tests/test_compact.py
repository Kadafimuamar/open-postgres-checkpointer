"""Unit tests for ``open_postgres_checkpointer.compact``: report formatting, argument
refusals, sync wrapper, and CLI error handling."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from typing import Any

import psycopg
import pytest

from open_postgres_checkpointer import (
    CheckpointerError,
    PatchConfig,
    PoolConfigError,
)
from open_postgres_checkpointer import compact as compact_module


def _fails_with(error: BaseException) -> object:
    async def compact(*_args: object, **_kwargs: object) -> None:
        raise error

    return compact


def test_compact_report_is_frozen_serializable_and_formats_text() -> None:
    report = compact_module.CompactReport(
        threads_scanned=5,
        threads_compacted=3,
        threads_skipped_locked=1,
        blobs_patched=18,
        blobs_compressed=4,
        blobs_unchanged=2,
        writes_compressed=6,
        writes_unchanged=1,
        bytes_before=100_000,
        bytes_after=20_000,
        has_more=True,
        dry_run=False,
    )

    with pytest.raises(dataclasses.FrozenInstanceError):
        report.threads_compacted = 99  # type: ignore[misc]

    assert report.bytes_saved == 80_000
    payload = report.to_dict()
    assert json.loads(json.dumps(payload)) == payload
    assert payload["threads_scanned"] == 5
    assert payload["threads_compacted"] == 3
    assert payload["threads_skipped_locked"] == 1
    assert payload["blobs_patched"] == 18
    assert payload["blobs_compressed"] == 4
    assert payload["blobs_unchanged"] == 2
    assert payload["writes_compressed"] == 6
    assert payload["writes_unchanged"] == 1
    assert payload["bytes_before"] == 100_000
    assert payload["bytes_after"] == 20_000
    assert payload["bytes_saved"] == 80_000
    assert payload["has_more"] is True
    assert payload["dry_run"] is False

    text = report.format_text()
    assert "Compaction Report" in text
    assert "patched=18" in text
    assert "compressed=4" in text
    assert "skipped_locked=1" in text
    assert "has_more" in text.lower() or "more threads remain" in text.lower()

    dry_text = compact_module.CompactReport(dry_run=True).format_text()
    assert "dry run" in dry_text.lower()


async def test_compact_refuses_invalid_arguments_before_connecting() -> None:
    """Every validation error raises before opening a database connection."""
    for bad in (0, -1):
        with pytest.raises(ValueError, match="batch_bytes"):
            await compact_module.compact("dbname=x", batch_bytes=bad)
        with pytest.raises(ValueError, match="max_threads"):
            await compact_module.compact("dbname=x", max_threads=bad)

    with pytest.raises(TypeError, match="not a str"):
        await compact_module.compact("dbname=x", thread_ids="t1")

    with pytest.raises(PoolConfigError, match="autocommit"):
        await compact_module.compact("dbname=x", conn_kwargs={"autocommit": False})


def test_cli_rejects_invalid_flags() -> None:
    for argv in (
        ["--batch-bytes", "0"],
        ["--max-threads", "0"],
        ["--min-compress-bytes", "2048", "--min-patch-bytes", "1024"],
        ["--patch-fraction", "0"],
        ["--patch-fraction", "1.5"],
    ):
        with pytest.raises(SystemExit) as exited:
            compact_module.main(argv)
        assert exited.value.code == 2


def test_cli_forwards_arguments_and_supports_json(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen: list[dict[str, Any]] = []
    expected = compact_module.CompactReport(
        threads_scanned=2,
        threads_compacted=2,
        blobs_patched=4,
        blobs_compressed=2,
        bytes_before=10_000,
        bytes_after=2_000,
        dry_run=True,
    )

    async def fake_compact(
        conn_string: str = "",
        *,
        patch_config: PatchConfig | None = None,
        batch_bytes: int = compact_module.DEFAULT_BATCH_BYTES,
        max_threads: int | None = None,
        thread_ids: Any = None,
        dry_run: bool = False,
        conn_kwargs: Any = None,
    ) -> compact_module.CompactReport:
        seen.append(
            {
                "conn_string": conn_string,
                "patch_config": patch_config,
                "batch_bytes": batch_bytes,
                "max_threads": max_threads,
                "thread_ids": thread_ids,
                "dry_run": dry_run,
                "conn_kwargs": conn_kwargs,
            }
        )
        return expected

    monkeypatch.setattr(compact_module, "compact", fake_compact)

    compact_module.main(
        [
            "--dry-run",
            "--batch-bytes",
            "8192",
            "--max-threads",
            "5",
            "--thread-id",
            "t1",
            "--thread-id",
            "t2",
            "--min-compress-bytes",
            "128",
            "--min-patch-bytes",
            "512",
            "--patch-fraction",
            "0.3",
            "--json",
        ]
    )

    assert len(seen) == 1
    assert seen[0] == {
        "conn_string": "",
        "patch_config": PatchConfig(128, 512, 0.3),
        "batch_bytes": 8192,
        "max_threads": 5,
        "thread_ids": ["t1", "t2"],
        "dry_run": True,
        "conn_kwargs": None,
    }
    parsed = json.loads(capsys.readouterr().out)
    assert parsed == expected.to_dict()


def test_cli_reports_errors_without_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for err in (
        psycopg.OperationalError("boom"),
        CheckpointerError("opc_patching_off is set"),
    ):
        monkeypatch.setattr(compact_module, "compact", _fails_with(err))
        with pytest.raises(SystemExit) as raised:
            compact_module.main(["dbname=x"])
        assert raised.value.code == 1
        assert capsys.readouterr().err.startswith(f"compact: {err}")


def test_cli_interrupted_exits_130_with_resume_note(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(compact_module, "compact", _fails_with(KeyboardInterrupt()))

    with pytest.raises(SystemExit) as raised:
        compact_module.main(["dbname=x"])

    assert raised.value.code == 130
    assert "running compact again" in capsys.readouterr().err


def test_cli_runs_on_the_loop_psycopg_needs(monkeypatch: pytest.MonkeyPatch) -> None:
    """On Windows the default loop is one psycopg's async connections refuse."""
    made: list[asyncio.AbstractEventLoop] = []
    ran_on: list[asyncio.AbstractEventLoop] = []

    def factory() -> asyncio.AbstractEventLoop:
        made.append(asyncio.new_event_loop())
        return made[-1]

    async def records_its_loop(
        *_args: object, **_kwargs: object
    ) -> compact_module.CompactReport:
        ran_on.append(asyncio.get_running_loop())
        return compact_module.CompactReport()

    monkeypatch.setattr(compact_module._connection, "new_event_loop", factory)
    monkeypatch.setattr(compact_module, "compact", records_its_loop)

    compact_module.main(["dbname=x"])

    assert ran_on == made


def test_compact_sync_forwards_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[Any, ...]] = []
    expected = compact_module.CompactReport(threads_scanned=1, threads_compacted=1)

    async def fake_compact(
        conn_string: str,
        *,
        patch_config: PatchConfig | None,
        batch_bytes: int,
        max_threads: int | None,
        thread_ids: Any,
        dry_run: bool,
        conn_kwargs: Any,
    ) -> compact_module.CompactReport:
        seen.append(
            (
                conn_string,
                patch_config,
                batch_bytes,
                max_threads,
                thread_ids,
                dry_run,
                conn_kwargs,
            )
        )
        return expected

    monkeypatch.setattr(compact_module, "compact", fake_compact)

    cfg = PatchConfig(512, 2048, 0.25)
    report = compact_module.compact_sync(
        "postgresql://fake",
        patch_config=cfg,
        batch_bytes=4096,
        max_threads=10,
        thread_ids=["t1"],
        dry_run=True,
        conn_kwargs={"application_name": "sync-compact"},
    )

    assert report == expected
    assert seen == [
        (
            "postgresql://fake",
            cfg,
            4096,
            10,
            ["t1"],
            True,
            {"application_name": "sync-compact"},
        )
    ]


async def test_compact_sync_refuses_running_event_loop() -> None:
    with pytest.raises(RuntimeError, match="running event loop"):
        compact_module.compact_sync("postgresql://fake", dry_run=True)
