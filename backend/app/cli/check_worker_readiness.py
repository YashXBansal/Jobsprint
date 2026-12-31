"""Short-lived read-only PostgreSQL/Alembic worker readiness gate.

Usage:
    python -m app.cli.check_worker_readiness

Exit codes:
    0  readiness succeeded
    1  connection, timeout, missing, or incompatible state
    2  invalid arguments or configuration
    130 KeyboardInterrupt
"""

from __future__ import annotations

import math
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.engine import make_url

EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2
EXIT_INTERRUPTED = 130
REQUIRED_REVISION = "0009"

_INVALID_CONFIG = "ERROR: invalid worker readiness timeout or retry interval configuration."
_CONNECTION = "ERROR: PostgreSQL connectivity check failed."
_DIALECT = "ERROR: worker database dialect must be PostgreSQL."
_OLDER = "ERROR: Alembic revision is older than revision 0009."
_MISSING = "ERROR: Alembic revision is missing or empty."
_MULTIPLE = "ERROR: multiple or divergent Alembic current revisions are incompatible."
_UNKNOWN = "ERROR: Alembic revision is unknown or incompatible."
_TIMEOUT = "ERROR: worker readiness timed out."
_DISPOSE = "ERROR: worker readiness engine disposal failed."
_INIT = "ERROR: worker readiness initialization failed."


@dataclass(frozen=True)
class _Dependencies:
    settings: Any
    engine_factory: Callable[..., Any]
    script_cls: type[Any]
    migration_cls: type[Any]


def _load() -> _Dependencies:
    from alembic.runtime.migration import MigrationContext
    from alembic.script import ScriptDirectory
    from sqlalchemy import create_engine
    from app.core.config import settings

    return _Dependencies(
        settings=settings,
        engine_factory=create_engine,
        script_cls=ScriptDirectory,
        migration_cls=MigrationContext,
    )


def _valid_seconds(value: object) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(float(value))
        and float(value) >= 1.0
    )


def _valid_interval(value: object) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(float(value))
        and float(value) > 0
    )


def _script_directory(script_cls: type[Any]) -> Any:
    location = Path("alembic")
    if not location.is_dir():
        location = Path(__file__).resolve().parents[2] / "alembic"
    return script_cls(str(location))


def classify_revision(script: Any, revision: str) -> str:
    """Classify a known revision using ScriptDirectory public traversal APIs."""
    try:
        project_heads = tuple(script.get_heads())
        if len(project_heads) != 1:
            return "multiple"
        project_head = str(project_heads[0])
        if script.get_revision(project_head) is None:
            return "unknown"

        if project_head == REQUIRED_REVISION:
            valid_project_head = True
        else:
            try:
                project_chain = {
                    str(item.revision)
                    for item in script.iterate_revisions(project_head, "base")
                    if getattr(item, "revision", None)
                }
            except Exception:
                return "unknown"
            valid_project_head = REQUIRED_REVISION in project_chain
        if not valid_project_head:
            return "unknown"
    except Exception:
        return "unknown"

    try:
        if script.get_revision(revision) is None:
            return "unknown"
    except Exception:
        return "unknown"

    if revision == REQUIRED_REVISION:
        return "success"

    try:
        required_chain = {
            str(item.revision)
            for item in script.iterate_revisions(REQUIRED_REVISION, "base")
            if getattr(item, "revision", None)
        }
        candidate_chain = {
            str(item.revision)
            for item in script.iterate_revisions(revision, "base")
            if getattr(item, "revision", None)
        }
    except Exception:
        return "unknown"

    if revision in required_chain:
        return "older"
    if REQUIRED_REVISION in candidate_chain:
        return "success"
    return "unknown"


def _sqlstate(exc: Exception) -> Optional[str]:
    for obj in (exc, getattr(exc, "orig", None)):
        if obj is None:
            continue
        value = getattr(obj, "pgcode", None)
        if not value:
            value = getattr(obj, "sqlstate", None)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def classify_db_exception(exc: Exception) -> str:
    """Classify a database exception for bounded readiness retries."""
    from sqlalchemy.exc import (
        DBAPIError,
        NoSuchTableError,
        OperationalError,
        ProgrammingError,
    )

    if isinstance(exc, NoSuchTableError):
        return "missing"
    if isinstance(exc, ProgrammingError):
        return "unknown"

    sqlstate = _sqlstate(exc)
    if sqlstate == "57014":
        return "timeout"
    if sqlstate and (sqlstate.startswith("08") or sqlstate in {
        "57P01", "57P02", "57P03",
    }):
        return "connection"
    if sqlstate in {"28P01", "3D000"}:
        return "unknown"
    if sqlstate:
        return "unknown"
    if isinstance(exc, (OperationalError, DBAPIError)):
        return "connection"
    return "unknown"


def classify_engine_factory_exception(exc: Exception) -> str:
    """Classify engine construction errors without retrial as connectivity."""
    from sqlalchemy.exc import (
        ArgumentError,
        DBAPIError,
        InvalidRequestError,
        NoSuchModuleError,
        OperationalError,
        ProgrammingError,
    )

    if isinstance(exc, (ArgumentError, InvalidRequestError,
                        NoSuchModuleError, ProgrammingError,
                        ImportError, TypeError, ValueError)):
        return "unknown"

    sqlstate = _sqlstate(exc)
    if sqlstate == "57014":
        return "timeout"
    if sqlstate and (sqlstate.startswith("08") or sqlstate in {
        "57P01", "57P02", "57P03",
    }):
        return "connection"
    if sqlstate:
        return "unknown"
    if isinstance(exc, (OperationalError, DBAPIError)):
        return "connection"
    return "unknown"


def _check_once(
    deps: _Dependencies,
    engine: Any,
    deadline: float,
    monotonic: Callable[[], float],
) -> tuple[str, Optional[str]]:
    try:
        url = make_url(str(deps.settings.DATABASE_URL))
    except Exception:
        return "unknown", None
    if not str(url.drivername).lower().startswith("postgresql"):
        return "dialect", None

    try:
        remaining = deadline - monotonic()
        if remaining <= 0:
            return "timeout", None

        with engine.connect() as connection:
            after_connect = deadline - monotonic()
            if after_connect <= 0:
                return "timeout", None

            with connection.begin():
                remaining_ms = max(1, int(after_connect * 1000))
                connection.execute(
                    text(
                        "SELECT set_config('statement_timeout', :timeout_ms, true)"
                    ).bindparams(
                        timeout_ms=str(remaining_ms)
                    )
                )
                connection.execute(text("SELECT 1"))

                context = deps.migration_cls.configure(connection)
                heads = tuple(context.get_current_heads())
                if not heads:
                    return "missing", None
                if len(heads) != 1:
                    return "multiple", None

                revision = heads[0]
                if not isinstance(revision, str) or not revision.strip():
                    return "missing", None
                revision = revision.strip()

                script = _script_directory(deps.script_cls)
                status = classify_revision(script, revision)
                if status == "older":
                    return "older", revision
                return status, revision
    except Exception as exc:
        return classify_db_exception(exc), None


def main(
    argv: Optional[Sequence[str]] = None,
    *,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    effective_args = list(sys.argv[1:] if argv is None else argv)
    if effective_args:
        print("Usage: python -m app.cli.check_worker_readiness", file=sys.stderr)
        print("ERROR: unexpected worker readiness arguments.", file=sys.stderr)
        return EXIT_USAGE

    try:
        deps = _load()
    except Exception:
        print(_INIT, file=sys.stderr)
        return EXIT_FAILURE

    timeout = getattr(deps.settings, "WORKER_READINESS_TIMEOUT_SECONDS", 60.0)
    interval = getattr(deps.settings, "WORKER_READINESS_RETRY_INTERVAL_SECONDS", 2.0)
    if not _valid_seconds(timeout) or not _valid_interval(interval):
        print(_INVALID_CONFIG, file=sys.stderr)
        return EXIT_USAGE

    timeout = float(timeout)
    interval = float(interval)
    deadline = monotonic() + timeout
    retry_messages = {
        "missing": _MISSING,
        "older": _OLDER,
        "connection": _CONNECTION,
        "timeout": _CONNECTION,
    }
    last_retry_message = _CONNECTION
    try:
        try:
            url = make_url(str(deps.settings.DATABASE_URL))
        except Exception:
            print(_UNKNOWN, file=sys.stderr)
            return EXIT_FAILURE
        if not str(url.drivername).lower().startswith("postgresql"):
            print(_DIALECT, file=sys.stderr)
            return EXIT_FAILURE

        while True:
            remaining = deadline - monotonic()
            if remaining < 1.0:
                print(last_retry_message, file=sys.stderr)
                print(_TIMEOUT, file=sys.stderr)
                return EXIT_FAILURE

            connect_timeout = int(math.floor(remaining))
            engine = None
            try:
                engine = deps.engine_factory(
                    str(deps.settings.DATABASE_URL),
                    pool_pre_ping=True,
                    pool_timeout=remaining,
                    connect_args={"connect_timeout": connect_timeout},
                )
            except KeyboardInterrupt:
                print("ERROR: worker readiness was interrupted.", file=sys.stderr)
                return EXIT_INTERRUPTED
            except Exception as exc:
                status = classify_engine_factory_exception(exc)
                if status == "connection":
                    engine = None
                    last_retry_message = retry_messages["connection"]
                elif status == "timeout":
                    print(_CONNECTION, file=sys.stderr)
                    print(_TIMEOUT, file=sys.stderr)
                    return EXIT_FAILURE
                else:
                    print(_UNKNOWN, file=sys.stderr)
                    return EXIT_FAILURE

            if engine is not None:
                disposal_failed = False
                try:
                    status, revision = _check_once(
                        deps,
                        engine,
                        deadline,
                        monotonic,
                    )
                except KeyboardInterrupt:
                    print("ERROR: worker readiness was interrupted.", file=sys.stderr)
                    return EXIT_INTERRUPTED
                except Exception:
                    status, revision = "unknown", None
                finally:
                    try:
                        engine.dispose()
                    except Exception:
                        print(_DISPOSE, file=sys.stderr)
                        disposal_failed = True

                if disposal_failed:
                    return EXIT_FAILURE

                if status in retry_messages:
                    last_retry_message = retry_messages[status]

                if monotonic() >= deadline:
                    if status in retry_messages:
                        print(last_retry_message, file=sys.stderr)
                    print(_TIMEOUT, file=sys.stderr)
                    return EXIT_FAILURE

                if status == "success":
                    print(f"READINESS_OK revision={revision}")
                    return EXIT_SUCCESS
                if status == "dialect":
                    print(_DIALECT, file=sys.stderr)
                    return EXIT_FAILURE
                if status in retry_messages:
                    message = retry_messages[status]
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        print(message, file=sys.stderr)
                        print(_TIMEOUT, file=sys.stderr)
                        return EXIT_FAILURE
                    if status == "timeout":
                        print(message, file=sys.stderr)
                        print(_TIMEOUT, file=sys.stderr)
                        return EXIT_FAILURE
                    sleep(min(interval, remaining))
                    continue
                if status == "multiple":
                    print(_MULTIPLE, file=sys.stderr)
                    return EXIT_FAILURE
                print(_UNKNOWN, file=sys.stderr)
                return EXIT_FAILURE

            remaining = deadline - monotonic()
            if remaining <= 0:
                print(last_retry_message, file=sys.stderr)
                print(_TIMEOUT, file=sys.stderr)
                return EXIT_FAILURE
            sleep(min(interval, remaining))
    except KeyboardInterrupt:
        print("ERROR: worker readiness was interrupted.", file=sys.stderr)
        return EXIT_INTERRUPTED
    except Exception:
        print(_CONNECTION, file=sys.stderr)
        return EXIT_FAILURE


if __name__ == "__main__":
    raise SystemExit(main())
