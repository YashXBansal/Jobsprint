"""Tests for app.cli.dispatch_sources."""

from __future__ import annotations

import io
import sys
import uuid
from contextlib import redirect_stderr, redirect_stdout
from types import SimpleNamespace
from typing import Any

import pytest

from app.cli import dispatch_sources

SOURCE_ID = uuid.UUID("11111111-2222-3333-4444-555555555555")
BATCH_ID = uuid.UUID("87654321-4321-8765-4321-876543218765")


class Engine:
    def __init__(self, error: Exception | None = None) -> None:
        self.calls = 0
        self.error = error

    def dispose(self) -> None:
        self.calls += 1
        if self.error:
            raise self.error


class Service:
    def __init__(self, summary: Any = None, error: Exception | None = None) -> None:
        self.summary = summary
        self.error = error
        self.limit_calls: list[int] = []

    def dispatch_batch(self, limit: int, publisher: Any) -> Any:
        self.limit_calls.append(limit)
        if self.error:
            raise self.error
        return self.summary


def item(status: str = "published", mark: str | None = None,
         release: str | None = None, error: str | None = None) -> Any:
    return SimpleNamespace(source_id=SOURCE_ID, dispatch_version=7, status=status,
                           mark_status=mark, release_status=release, error=error)


def summary(*items: Any, stopped: str | None = "none") -> Any:
    return SimpleNamespace(batch_id=BATCH_ID, requested_limit=len(items) or 1,
                           claimed_count=len(items), items=tuple(items),
                           stopped_reason=stopped)


def install(monkeypatch: pytest.MonkeyPatch, service: Service, engine: Engine) -> None:
    def factory() -> Service:
        return service

    monkeypatch.setattr(dispatch_sources, "_load_runtime_dependencies",
                        lambda: dispatch_sources._RuntimeDependencies(
                            engine=engine,
                            publisher_cls=lambda app: object(),
                            celery_app=object(),
                            service_factory=factory,
                        ))


def run(argv: list[str] | None) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = dispatch_sources.main(argv)
    return code, out.getvalue(), err.getvalue()


@pytest.mark.parametrize("argv", [["--limit", "0"], ["--limit", "-2"],
                                  ["--limit", "abc"], ["--limit", "1.5"]])
def test_invalid_argument_returns_2(monkeypatch: pytest.MonkeyPatch,
                                    argv: list[str]) -> None:
    monkeypatch.setattr(dispatch_sources, "_load_runtime_dependencies",
                        lambda: (_ for _ in ()).throw(AssertionError("loaded")))
    code, out, err = run(argv)
    assert code == 2
    assert out == ""
    assert "usage:" in err.lower()


def test_help_returns_zero_without_loading(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dispatch_sources, "_load_runtime_dependencies",
                        lambda: (_ for _ in ()).throw(AssertionError("loaded")))
    code, out, err = run(["--help"])
    assert code == 0
    assert "usage:" in out.lower()
    assert err == ""


def test_default_explicit_and_max(monkeypatch: pytest.MonkeyPatch) -> None:
    import app.core.config as config
    monkeypatch.setattr(config.settings, "DISCOVERY_DISPATCH_BATCH_LIMIT", 3)
    monkeypatch.setattr(config.settings, "DISCOVERY_DISPATCH_MAX_LIMIT", 10)
    engine, service = Engine(), Service(summary())
    install(monkeypatch, service, engine)
    assert run([])[0] == 0
    assert service.limit_calls == [3]
    assert run(["--limit", "4"])[0] == 0
    assert service.limit_calls == [3, 4]
    monkeypatch.setattr(config.settings, "DISCOVERY_DISPATCH_MAX_LIMIT", 2)
    code, _, err = run(["--limit", "3"])
    assert code == 2
    assert "usage:" in err.lower()


@pytest.mark.parametrize("value,code", [
    (summary(), 0),
    (summary(item("published", "published")), 0),
    (summary(item("published", "already_released")), 1),
    (summary(item("ambiguous")), 1),
    (summary(item("rejected")), 1),
    (summary(item("publish_record_failed", "timeout")), 1),
    (summary(item("guard_failed")), 1),
    (summary(item("guard_timeout")), 1),
    (summary(item("not_published", release="released")), 1),
    (summary(stopped="ClaimTimeout"), 1),
])
def test_exit_contract(monkeypatch: pytest.MonkeyPatch, value: Any, code: int) -> None:
    engine, service = Engine(), Service(value)
    install(monkeypatch, service, engine)
    actual, out, err = run([])
    assert actual == code
    assert f"batch_id={BATCH_ID}" in out
    assert "claim-token" not in out + err
    assert "postgresql://" not in out + err
    assert engine.calls == 1


def test_unexpected_sanitized(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine()
    install(monkeypatch, Service(error=RuntimeError(
        "postgresql://secret:password@db SQL claim-token=abc"
    ),), engine)
    code, out, err = run([])
    assert code == 1
    assert "secret" not in out + err
    assert "claim-token" not in out + err
    assert engine.calls == 1


def test_keyboard_interrupt(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine()
    install(monkeypatch, Service(error=KeyboardInterrupt()), engine)
    code, _, err = run([])
    assert code == 130
    assert "Interrupted" in err
    assert engine.calls == 1


def test_partial_load_disposes(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine()
    def fail_load() -> dispatch_sources._RuntimeDependencies:
        engine.dispose()
        raise RuntimeError("postgresql://secret")
    monkeypatch.setattr(dispatch_sources, "_load_runtime_dependencies", fail_load)
    code, _, err = run([])
    assert code == 1
    assert engine.calls == 1
    assert "postgresql://" not in err


def test_configured_default_over_max_returns_2(monkeypatch: pytest.MonkeyPatch) -> None:
    import app.core.config as config
    monkeypatch.setattr(config.settings, "DISCOVERY_DISPATCH_BATCH_LIMIT", 12)
    monkeypatch.setattr(config.settings, "DISCOVERY_DISPATCH_MAX_LIMIT", 10)
    monkeypatch.setattr(dispatch_sources, "_load_runtime_dependencies",
                        lambda: (_ for _ in ()).throw(AssertionError("loaded")))
    code, out, err = run([])
    assert code == 2
    assert out == ""
    assert "default limit" in err.lower()
