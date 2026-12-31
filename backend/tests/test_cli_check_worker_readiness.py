"""Tests for app.cli.check_worker_readiness."""

from __future__ import annotations

import io
import sys
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from app.cli import check_worker_readiness


class Engine:
    def __init__(self, clock: Any | None = None, dispose_error: Exception | None = None) -> None:
        self.clock = clock
        self.dispose_calls = 0
        self.dispose_error = dispose_error
        self.connect_calls = 0
        self.kwargs: dict[str, Any] = {}

    def connect(self) -> "Connection":
        self.connect_calls += 1
        if self.clock:
            self.clock.advance(0.2)
        return Connection(self.clock)

    def dispose(self) -> None:
        self.dispose_calls += 1
        if self.dispose_error:
            raise self.dispose_error


class Connection:
    def __init__(self, clock: Any | None = None) -> None:
        self.clock = clock

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def begin(self) -> "Connection":
        return self

    def execute(self, statement: Any) -> None:
        if self.clock:
            self.clock.advance(0.1)
        return None


class Context:
    def __init__(self, heads: tuple[str, ...]) -> None:
        self.heads = heads

    def get_current_heads(self) -> tuple[str, ...]:
        return self.heads


class Migration:
    heads = ("0009",)

    @classmethod
    def configure(cls, connection: Any) -> Context:
        return Context(cls.heads)


class Script:
    def __init__(self, heads: tuple[str, ...] = ("0009",),
                 revisions: dict[str, str] | None = None) -> None:
        self.heads = heads
        self.revisions = revisions or {
            "0007": "0007",
            "0008": "0008",
            "0009": "0009",
        }

    def get_heads(self) -> tuple[str, ...]:
        return self.heads

    def get_revision(self, revision: str) -> object | None:
        if revision not in self.revisions:
            return None
        return SimpleNamespace(revision=revision)

    def iterate_revisions(self, heads: str, base: str):
        if heads == "0008":
            return [SimpleNamespace(revision="0008"), SimpleNamespace(revision="0007")]
        if heads == "0007":
            return [SimpleNamespace(revision="0007")]
        if heads == "0009":
            return [SimpleNamespace(revision="0009"), SimpleNamespace(revision="0008"),
                    SimpleNamespace(revision="0007")]
        return [SimpleNamespace(revision=str(heads))]


class FakeClock:
    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def make_deps(database_url: str = "postgresql+psycopg2://user:pass@db/jobsprint",
              timeout: float = 2.0, interval: float = 0.1,
              engine: Engine | None = None,
              script: Script | None = None) -> tuple[Any, Engine]:
    settings = SimpleNamespace(
        DATABASE_URL=database_url,
        WORKER_READINESS_TIMEOUT_SECONDS=timeout,
        WORKER_READINESS_RETRY_INTERVAL_SECONDS=interval,
    )
    engine = engine or Engine()
    return check_worker_readiness._Dependencies(
        settings=settings,
        engine_factory=lambda *args, **kwargs: engine,
        script_cls=lambda directory: script or Script(),
        migration_cls=Migration,
    ), engine


def run(monkeypatch: pytest.MonkeyPatch, dependency: Any,
        argv: list[str] | None = None, **kwargs: Any) -> tuple[int, str, str]:
    monkeypatch.setattr(check_worker_readiness, "_load", lambda: dependency)
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = check_worker_readiness.main(argv, **kwargs)
    return code, out.getvalue(), err.getvalue()


def test_unexpected_arguments_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    dependency, engine = make_deps()
    code, _, err = run(monkeypatch, dependency, ["--unexpected"])
    assert code == 2
    assert "unexpected" in err.lower()
    assert engine.dispose_calls == 0


def test_argv_none_uses_sys_argv(monkeypatch: pytest.MonkeyPatch) -> None:
    dependency, engine = make_deps()
    monkeypatch.setattr(sys, "argv", ["check_worker_readiness", "--unexpected"])
    code, _, err = run(monkeypatch, dependency, None)
    assert code == 2
    assert "unexpected" in err.lower()
    assert engine.dispose_calls == 0


def test_real_iterate_revisions_requires_0009() -> None:
    script = Script(("0009",), {"0007": "0007", "0008": "0008", "0009": "0009"})
    assert check_worker_readiness.REQUIRED_REVISION == "0009"
    assert check_worker_readiness.classify_revision(script, "0009") == "success"
    assert check_worker_readiness.classify_revision(script, "0008") == "older"


def test_real_iterate_revisions_classifies_older_and_unknown() -> None:
    script = Script()
    assert check_worker_readiness.classify_revision(script, "0007") == "older"
    assert check_worker_readiness.classify_revision(script, "ffff") == "unknown"


def test_real_iterate_revisions_rejects_project_heads() -> None:
    script = Script(("0009a", "0009b"), {"0009a": "0009a", "0009b": "0009b"})
    assert check_worker_readiness.classify_revision(script, "0009a") == "multiple"


@pytest.mark.parametrize("timeout,interval", [(0.0, 1.0), (0.5, 1.0),
                                               (1.0, 0.0), (1.0, -1.0)])
def test_invalid_config(monkeypatch: pytest.MonkeyPatch,
                        timeout: float, interval: float) -> None:
    dependency, engine = make_deps(timeout=timeout, interval=interval)
    code, out, err = run(monkeypatch, dependency, [])
    assert code == 2
    assert out == ""
    assert "invalid" in err.lower()
    assert engine.dispose_calls == 0


def test_timeout_bounds_retries_with_actual_check(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = FakeClock(0.0)
    script = Script(
        ("0009",),
        {"0007": "0007", "0008": "0008", "0009": "0009"},
    )

    class OlderMigration:
        @classmethod
        def configure(cls, connection: Any) -> Context:
            return Context(("0008",))

    settings = SimpleNamespace(
        DATABASE_URL="postgresql+psycopg2://user:pass@db/jobsprint",
        WORKER_READINESS_TIMEOUT_SECONDS=2.0,
        WORKER_READINESS_RETRY_INTERVAL_SECONDS=0.5,
    )

    attempts = 0
    engines: list[Engine] = []

    def engine_factory(url: str, **kwargs: Any) -> Engine:
        nonlocal attempts
        attempts += 1
        engine = Engine(clock)
        engine.kwargs = kwargs
        engines.append(engine)
        return engine

    dependency = check_worker_readiness._Dependencies(
        settings=settings,
        engine_factory=engine_factory,
        script_cls=lambda directory: script,
        migration_cls=OlderMigration,
    )

    monkeypatch.setattr(check_worker_readiness, "_script_directory",
                        lambda cls: script)

    code, _, err = run(
        monkeypatch,
        dependency,
        [],
        monotonic=clock,
        sleep=lambda seconds: clock.advance(seconds),
    )
    assert code == 1
    assert "timed out" in err.lower()
    assert check_worker_readiness._OLDER in err
    assert check_worker_readiness._CONNECTION not in err
    assert err.count(check_worker_readiness._OLDER) == 1
    assert err.count(check_worker_readiness._TIMEOUT) == 1
    assert attempts == 2
    assert len(engines) == 2
    assert all(engine.dispose_calls == 1 for engine in engines)
    assert all(
        engine.kwargs["pool_timeout"] >= 1.0
        and engine.kwargs["connect_args"]["connect_timeout"] >= 1
        for engine in engines
    )


def test_persistent_connection_failure_reports_condition_and_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sqlalchemy.exc import OperationalError

    clock = FakeClock()
    settings = SimpleNamespace(
        DATABASE_URL="postgresql+psycopg2://user:pass@db/jobsprint",
        WORKER_READINESS_TIMEOUT_SECONDS=2.0,
        WORKER_READINESS_RETRY_INTERVAL_SECONDS=0.5,
    )
    engines: list[Engine] = []

    class ConnectionFailureEngine(Engine):
        def connect(self) -> "Connection":
            self.connect_calls += 1
            raise OperationalError(
                None,
                None,
                OSError("private connection detail"),
            )

    def engine_factory(*args: Any, **kwargs: Any) -> Engine:
        engine = ConnectionFailureEngine(clock)
        engines.append(engine)
        return engine

    dependency = check_worker_readiness._Dependencies(
        settings=settings,
        engine_factory=engine_factory,
        script_cls=lambda directory: Script(),
        migration_cls=Migration,
    )

    code, out, err = run(
        monkeypatch,
        dependency,
        [],
        monotonic=clock,
        sleep=lambda seconds: clock.advance(seconds),
    )

    assert code == 1
    assert out == ""
    assert err.splitlines() == [
        check_worker_readiness._CONNECTION,
        check_worker_readiness._TIMEOUT,
    ]
    assert "private connection detail" not in err
    assert len(engines) == 3
    assert all(engine.connect_calls == 1 for engine in engines)
    assert all(engine.dispose_calls == 1 for engine in engines)


def test_transient_older_revision_retries_until_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock()
    script = Script()
    engines: list[Engine] = []

    class SequencedMigration:
        calls = 0

        @classmethod
        def configure(cls, connection: Any) -> Context:
            cls.calls += 1
            return Context(("0008",) if cls.calls == 1 else ("0009",))

    settings = SimpleNamespace(
        DATABASE_URL="postgresql+psycopg2://user:pass@db/jobsprint",
        WORKER_READINESS_TIMEOUT_SECONDS=3.0,
        WORKER_READINESS_RETRY_INTERVAL_SECONDS=0.1,
    )

    def engine_factory(*args: Any, **kwargs: Any) -> Engine:
        engine = Engine(clock)
        engines.append(engine)
        return engine

    dependency = check_worker_readiness._Dependencies(
        settings=settings,
        engine_factory=engine_factory,
        script_cls=lambda directory: script,
        migration_cls=SequencedMigration,
    )
    monkeypatch.setattr(
        check_worker_readiness,
        "_script_directory",
        lambda cls: script,
    )

    code, out, err = run(
        monkeypatch,
        dependency,
        [],
        monotonic=clock,
        sleep=lambda seconds: clock.advance(seconds),
    )

    assert code == 0
    assert out.strip() == "READINESS_OK revision=0009"
    assert err == ""
    assert SequencedMigration.calls == 2
    assert len(engines) == 2
    assert all(engine.dispose_calls == 1 for engine in engines)


def test_connection_near_deadline_is_not_started(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine()
    settings = SimpleNamespace(
        DATABASE_URL="postgresql+psycopg2://user:pass@db/jobsprint",
        WORKER_READINESS_TIMEOUT_SECONDS=1.0,
        WORKER_READINESS_RETRY_INTERVAL_SECONDS=0.1,
    )
    attempts = 0

    def engine_factory(url: str, **kwargs: Any) -> Engine:
        nonlocal attempts
        attempts += 1
        return engine

    dependency = check_worker_readiness._Dependencies(
        settings=settings,
        engine_factory=engine_factory,
        script_cls=lambda directory: Script(),
        migration_cls=Migration,
    )
    calls = 0

    def shared_clock() -> float:
        nonlocal calls
        calls += 1
        if calls == 1:
            return 0.0
        return 0.95

    code, _, err = run(
        monkeypatch,
        dependency,
        [],
        monotonic=shared_clock,
        sleep=lambda seconds: None,
    )
    assert code == 1
    assert attempts == 0
    assert "timed out" in err.lower()


@pytest.mark.parametrize("sqlstate,expected", [
    ("28P01", "unknown"),
    ("3D000", "unknown"),
    ("08006", "connection"),
    ("57014", "timeout"),
])
def test_sqlstate_error_classification(sqlstate: str, expected: str) -> None:
    exc = SimpleNamespace(orig=SimpleNamespace(pgcode=sqlstate))
    assert check_worker_readiness.classify_db_exception(exc) == expected
    assert check_worker_readiness.classify_engine_factory_exception(exc) == expected


@pytest.mark.parametrize("sqlstate", ["28P01", "3D000"])
def test_auth_config_engine_factory_failure_has_no_retry(
    monkeypatch: pytest.MonkeyPatch, sqlstate: str
) -> None:
    class FakeDbError(Exception):
        def __init__(self, code: str) -> None:
            super().__init__("database error")
            self.orig = SimpleNamespace(pgcode=code)

    settings = SimpleNamespace(
        DATABASE_URL="postgresql+psycopg2://user:pass@db/jobsprint",
        WORKER_READINESS_TIMEOUT_SECONDS=2.0,
        WORKER_READINESS_RETRY_INTERVAL_SECONDS=0.1,
    )
    attempts = 0

    def engine_factory(*args: Any, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        raise FakeDbError(sqlstate)

    dependency = check_worker_readiness._Dependencies(
        settings=settings,
        engine_factory=engine_factory,
        script_cls=lambda directory: Script(),
        migration_cls=Migration,
    )
    code, _, err = run(monkeypatch, dependency, [])
    assert code == 1
    assert attempts == 1
    assert "unknown" in err.lower()


def test_disposal_failure_is_not_success(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine(dispose_error=RuntimeError("dispose"))
    settings = SimpleNamespace(
        DATABASE_URL="postgresql+psycopg2://user:pass@db/jobsprint",
        WORKER_READINESS_TIMEOUT_SECONDS=2.0,
        WORKER_READINESS_RETRY_INTERVAL_SECONDS=0.1,
    )
    dependency = check_worker_readiness._Dependencies(
        settings=settings,
        engine_factory=lambda *args, **kwargs: engine,
        script_cls=lambda directory: Script(("0009",), {"0008": "0008", "0009": "0009"}),
        migration_cls=Migration,
    )
    Migration.heads = ("0009",)
    code, _, err = run(monkeypatch, dependency, [])
    assert code == 1
    assert engine.dispose_calls == 1
    assert "disposal" in err.lower()


def test_sanitized_output(monkeypatch: pytest.MonkeyPatch) -> None:
    dependency, engine = make_deps(
        "postgresql://secret_user:secret_password@db/private/jobsprint"
    )
    monkeypatch.setattr(check_worker_readiness, "_check_once",
                        lambda *args: ("unknown", "ffff"))
    code, out, err = run(monkeypatch, dependency, [])
    combined = out + err
    assert code == 1
    assert "secret_user" not in combined
    assert "secret_password" not in combined
    assert "postgresql://" not in combined


def _write_revision(path: Path, revision: str, down_revision: str | tuple[str, ...] | None) -> None:
    down = "None" if down_revision is None else repr(down_revision)
    path.write_text(
        f'revision = "{revision}"\n'
        f'down_revision = {down}\n'
        'branch_labels = None\n'
        'depends_on = None\n'
        'def upgrade():\n'
        '    pass\n'
        'def downgrade():\n'
        '    pass\n',
        encoding="utf-8",
    )


def test_temporary_alembic_descendant_and_older(tmp_path: Path) -> None:
    from alembic.script import ScriptDirectory

    versions = tmp_path / "versions"
    versions.mkdir()
    _write_revision(versions / "0007_test.py", "0007", None)
    _write_revision(versions / "0008_test.py", "0008", "0007")
    _write_revision(versions / "0009_test.py", "0009", "0008")
    _write_revision(versions / "0010_test.py", "0010", "0009")
    script = ScriptDirectory(str(tmp_path))

    assert script.get_heads() == ["0010"]
    assert check_worker_readiness.classify_revision(script, "0010") == "success"
    assert check_worker_readiness.classify_revision(script, "0009") == "success"
    assert check_worker_readiness.classify_revision(script, "0008") == "older"
    assert check_worker_readiness.classify_revision(script, "0007") == "older"
    assert check_worker_readiness.classify_revision(script, "ffff") == "unknown"


def test_temporary_alembic_multiple_heads(tmp_path: Path) -> None:
    from alembic.script import ScriptDirectory

    versions = tmp_path / "versions"
    versions.mkdir()
    _write_revision(versions / "0007_test.py", "0007", None)
    _write_revision(versions / "0008_test.py", "0008", "0007")
    _write_revision(versions / "0009a_test.py", "0009a", "0008")
    _write_revision(versions / "0009b_test.py", "0009b", "0008")
    script = ScriptDirectory(str(tmp_path))

    assert len(script.get_heads()) == 2
    assert check_worker_readiness.classify_revision(script, "0009a") == "multiple"


def test_temporary_alembic_divergent_branch(tmp_path: Path) -> None:
    from alembic.script import ScriptDirectory

    versions = tmp_path / "versions"
    versions.mkdir()
    _write_revision(versions / "0007_test.py", "0007", None)
    _write_revision(versions / "9000_test.py", "9000", "0007")
    script = ScriptDirectory(str(tmp_path))

    assert len(script.get_heads()) == 1
    assert check_worker_readiness.classify_revision(script, "9000") == "unknown"
    assert check_worker_readiness.classify_revision(script, "0008") == "unknown"


def test_statement_timeout_uses_bound_set_config(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlalchemy import text

    captured: list[tuple[str, dict[str, Any]]] = []

    class CapturingConnection(Connection):
        def execute(self, statement: Any) -> None:
            compiled = None
            try:
                compiled = statement.compile()
            except Exception:
                pass
            captured.append((str(statement), getattr(compiled, "params", {}) if compiled else {}))

    class CapturingEngine(Engine):
        def connect(self) -> CapturingConnection:
            return CapturingConnection()

    script = Script(("0009",), {"0007": "0007", "0008": "0008", "0009": "0009"})
    dependency, _ = make_deps(engine=CapturingEngine())
    monkeypatch.setattr(check_worker_readiness, "_script_directory",
                        lambda cls: script)
    status, revision = check_worker_readiness._check_once(
        dependency,
        CapturingEngine(),
        deadline=10.0,
        monotonic=lambda: 1.0,
    )
    assert status == "success"
    assert revision == "0009"
    assert captured
    set_config = captured[0][0]
    assert "set_config" in set_config
    assert "statement_timeout" in set_config
    assert ":timeout_ms" in set_config
    assert captured[0][1].get("timeout_ms") == "9000"


def test_project_head_divergent_from_database_revision(tmp_path: Path) -> None:
    from alembic.script import ScriptDirectory

    versions = tmp_path / "versions"
    versions.mkdir()
    _write_revision(versions / "0007_test.py", "0007", None)
    _write_revision(versions / "9000_test.py", "9000", "0007")
    script = ScriptDirectory(str(tmp_path))

    assert list(script.get_heads()) == ["9000"]
    assert check_worker_readiness.classify_revision(script, "0008") == "unknown"
