"""CLI unit tests for bounded legacy schedule bootstrap."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
import io
from types import SimpleNamespace

import pytest

from app.cli import bootstrap_source_schedules


def _run(argv: list[str]) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        code = bootstrap_source_schedules.main(argv)
    return code, stdout.getvalue(), stderr.getvalue()


def test_help_and_invalid_arguments_do_not_load_or_dispose_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "app.services.legacy_schedule_bootstrap.bootstrap_legacy_schedules",
        lambda *_args, **_kwargs: pytest.fail("runtime must not load"),
    )
    from app.core import database

    dispose_calls: list[None] = []
    monkeypatch.setattr(database.engine, "dispose", lambda: dispose_calls.append(None))

    help_code, help_out, help_err = _run(["--help"])
    invalid_code, invalid_out, invalid_err = _run(
        ["--rollout-start-at", "2027-01-01T00:00:00Z",
         "--spread-window-seconds", "600", "--limit", "501"]
    )

    assert help_code == 0
    assert "usage:" in help_out.lower()
    assert help_err == ""
    assert invalid_code == bootstrap_source_schedules.EXIT_ARGUMENT_ERROR
    assert invalid_out == ""
    assert "limit must not exceed 500" in invalid_err
    assert dispose_calls == []


@pytest.mark.parametrize("apply", [False, True])
def test_cli_runs_bounded_bootstrap_and_disposes_engine(
    monkeypatch: pytest.MonkeyPatch,
    apply: bool,
) -> None:
    from app.core import database
    from app.services import legacy_schedule_bootstrap

    dispose_calls: list[None] = []
    calls: list[dict[str, object]] = []
    monkeypatch.setattr(database.engine, "dispose", lambda: dispose_calls.append(None))

    def run_bootstrap(session_factory, **kwargs):
        calls.append({"session_factory": session_factory, **kwargs})
        return SimpleNamespace(
            dry_run=not kwargs["apply"],
            processed=4,
            initialized=3,
            skipped_inactive=1,
            remaining_active=7,
            provider_counts={
                "greenhouse": {
                    "candidates": 4,
                    "initialized": 3,
                    "skipped_inactive": 1,
                }
            },
        )

    monkeypatch.setattr(
        legacy_schedule_bootstrap,
        "bootstrap_legacy_schedules",
        run_bootstrap,
    )
    argv = [
        "--rollout-start-at",
        "2027-01-01T00:00:00Z",
        "--spread-window-seconds",
        "86400",
        "--limit",
        "25",
    ]
    if apply:
        argv.append("--apply")

    code, stdout, stderr = _run(argv)

    assert code == bootstrap_source_schedules.EXIT_SUCCESS
    assert stderr == ""
    assert f"mode={'apply' if apply else 'dry-run'}" in stdout
    assert "processed=4 initialized=3 skipped_inactive=1 remaining_active=7" in stdout
    assert "provider=greenhouse candidates=4 initialized=3 skipped_inactive=1" in stdout
    assert len(calls) == 1
    assert calls[0]["session_factory"] is database.SessionLocal
    assert calls[0]["rollout_start_at"] == datetime(
        2027, 1, 1, tzinfo=timezone.utc
    )
    assert calls[0]["spread_window_seconds"] == 86400
    assert calls[0]["limit"] == 25
    assert calls[0]["apply"] is apply
    assert dispose_calls == [None]


def test_cli_sanitizes_service_error_and_disposes_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.core import database
    from app.services import legacy_schedule_bootstrap

    dispose_calls: list[None] = []
    monkeypatch.setattr(database.engine, "dispose", lambda: dispose_calls.append(None))
    monkeypatch.setattr(
        legacy_schedule_bootstrap,
        "bootstrap_legacy_schedules",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            RuntimeError("postgresql://user:secret@db/password")
        ),
    )

    code, stdout, stderr = _run(
        [
            "--rollout-start-at",
            "2027-01-01T00:00:00Z",
            "--spread-window-seconds",
            "86400",
        ]
    )

    assert code == bootstrap_source_schedules.EXIT_FAILURE
    assert stdout == ""
    assert "RuntimeError" in stderr
    assert "postgresql://" not in stderr
    assert "secret" not in stderr
    assert dispose_calls == [None]
