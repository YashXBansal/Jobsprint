"""Dedicated integration fixtures for the mandatory broker-backed test.

This harness deliberately does not use ``pg_test_session_factory`` from
``tests/conftest.py``.  It preserves the Alembic-migrated ``jobsprint_test``
schema (never ``drop_all``/``create_all``/truncate), validates test service
configuration, tracks only synthetic rows it created, manages isolated Redis
queue keys, and tracks worker process/container termination before cleanup.
Missing required services/configuration fails clearly rather than skipping.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import Any, Callable, Iterator, Mapping, Optional, Sequence
import urllib.parse
import uuid

import pytest


BACKEND_DIR = Path(__file__).resolve().parents[2]
ALLOWED_SYNC_POSTGRES_DRIVERS = frozenset(
    {
        "postgresql",
        "postgresql+psycopg",
        "postgresql+psycopg2",
        "postgresql+pg8000",
    }
)
DEFAULT_DISCOVERY_QUEUE = "discovery.dispatch"
_QUEUE_NAME_ALLOWED_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-"
)
DEFAULT_WORKER_IMAGE = "jobsprint-backend:test"
DEFAULT_WORKER_COMMAND = (
    "celery",
    "-A",
    "tests.integration.worker_bootstrap:celery_app",
    "worker",
    "--loglevel=INFO",
)
DEFAULT_SCHEDULER_COMMAND = ("python", "-m", "app.cli.run_scheduler")
ACK_LOSS_SHORT_TTL_ENV = {
    "DISCOVERY_DISPATCH_PUBLISH_ATTEMPT_BUDGET_SECONDS": "1.0",
    "DISCOVERY_DISPATCH_RESERVATION_TTL_SECONDS": "10.0",
    "DISCOVERY_DISPATCH_DELIVERY_TTL_SECONDS": "30.0",
}
_SCRUBBED_ENV_PREFIXES = (
    "DISCOVERY_DISPATCH_",
    "DISCOVERY_SCHEDULER_",
    "DISCOVERY_SUCCESS_",
    "DISCOVERY_PROVIDER_SUCCESS_",
    "DISCOVERY_MIN_POLL_",
    "DISCOVERY_MAX_POLL_",
    "DISCOVERY_RETRY_",
    "WORKER_READINESS_",
    "WP4_FAKE_CONNECTOR_",
)
_SCRUBBED_ENV_KEYS = (
    "DATABASE_URL",
    "REDIS_URL",
    "CELERY_BROKER_URL",
    "CELERY_DISCOVERY_QUEUE",
    "CELERY_WORKER_CONCURRENCY",
    "JOBSPRINT_TEST_REDIS_URL",
)
def _fail(message: str) -> None:
    pytest.fail(message, pytrace=False)


def _normalized_pg_identity(url_obj: Any) -> tuple[str, int, str]:
    host = (url_obj.host or "localhost").strip().lower()
    port = int(url_obj.port or 5432)
    database = (url_obj.database or "").strip()
    return host, port, database


def _connect_args_for_drivername(drivername: str, timeout_seconds: int = 5) -> dict[str, Any]:
    driver = (drivername or "").strip().lower()
    if driver == "postgresql+pg8000":
        return {"timeout": timeout_seconds}
    if driver in ("postgresql+psycopg2", "postgresql+psycopg", "postgresql"):
        return {"connect_timeout": timeout_seconds}
    return {}


def _load_app_config_snapshot() -> tuple[str, str, str, str]:
    """Return app DB/Redis/broker/queue settings for isolation comparisons."""
    try:
        from app.core.config import settings
    except Exception as exc:
        _fail(
            "Unable to load application settings for integration safety checks: "
            f"{type(exc).__name__}."
        )
    database_url = str(getattr(settings, "DATABASE_URL", "") or "").strip()
    redis_url = str(getattr(settings, "REDIS_URL", "") or "").strip()
    broker_url = str(getattr(settings, "CELERY_BROKER_URL", "") or "").strip()
    queue = str(getattr(settings, "CELERY_DISCOVERY_QUEUE", "") or "").strip()
    return database_url, redis_url, broker_url, queue


def _validate_database_url(raw_url: str, app_database_url: str) -> str:
    from sqlalchemy.engine import make_url

    raw = (raw_url or "").strip()
    if not raw:
        _fail(
            "JOBSPRINT_TEST_DATABASE_URL is required for broker integration tests. "
            "Provide a synchronous PostgreSQL URL targeting the exact database "
            "'jobsprint_test' (pre-migrated through Alembic revision 0009). "
            "SQLite, application DB, and silent skipping are not permitted."
        )
    try:
        parsed = make_url(raw)
    except Exception:
        _fail("JOBSPRINT_TEST_DATABASE_URL is not a valid SQLAlchemy database URL.")

    drivername = (parsed.drivername or "").strip().lower()
    if drivername not in ALLOWED_SYNC_POSTGRES_DRIVERS:
        _fail(
            "JOBSPRINT_TEST_DATABASE_URL must use one of the synchronous "
            f"PostgreSQL drivers {sorted(ALLOWED_SYNC_POSTGRES_DRIVERS)}; "
            f"got {parsed.drivername!r}."
        )

    test_db_name = (parsed.database or "").strip()
    if test_db_name != "jobsprint_test":
        _fail(
            "JOBSPRINT_TEST_DATABASE_URL must target the exact database "
            f"'jobsprint_test' (got {test_db_name!r})."
        )

    if app_database_url:
        try:
            app_parsed = make_url(app_database_url)
        except Exception:
            _fail(
                "Application settings.DATABASE_URL could not be parsed for "
                "integration safety validation."
            )
        if (app_parsed.drivername or "").strip().lower().startswith("postgresql"):
            if _normalized_pg_identity(parsed) == _normalized_pg_identity(app_parsed):
                _fail(
                    "JOBSPRINT_TEST_DATABASE_URL must not target the same "
                    "PostgreSQL (host, port, database) as settings.DATABASE_URL."
                )
    return raw


def _parse_redis_target(
    url: str, *, require_db_index: bool = True
) -> tuple[str, str, int, int]:
    parts = urllib.parse.urlsplit((url or "").strip())
    scheme = (parts.scheme or "").strip().lower()
    if scheme not in {"redis", "rediss"}:
        raise ValueError("unsupported Redis URL scheme")
    hostname = (parts.hostname or "").strip().lower()
    if not hostname:
        raise ValueError("Redis URL is missing a hostname")
    try:
        port = int(parts.port or 6379)
    except ValueError as exc:
        raise ValueError("invalid Redis port") from exc
    path = (parts.path or "").strip()
    if path.startswith("/"):
        path = path[1:]
    if not path:
        if not require_db_index:
            db_index = 0
        else:
            raise ValueError(
                "Redis URL must include an explicit numeric DB index path"
            )
    elif not path.isdigit():
        raise ValueError("Redis DB index path must be numeric")
    else:
        db_index = int(path)
    return hostname, scheme, port, db_index


def _validate_redis_url(raw_url: str, app_redis_urls: Sequence[str]) -> str:
    raw = (raw_url or "").strip()
    if not raw:
        _fail(
            "JOBSPRINT_TEST_REDIS_URL is required for broker integration tests. "
            "Provide an isolated Redis URL with an explicit DB index (for "
            "example redis://127.0.0.1:16379/15), never the application Redis DB."
        )
    try:
        test_identity = _parse_redis_target(raw)
    except ValueError as exc:
        _fail(
            "JOBSPRINT_TEST_REDIS_URL must be a redis:// (or rediss://) URL with "
            f"a hostname and explicit numeric DB index path (got: {exc})."
        )

    for candidate in app_redis_urls:
        candidate = (candidate or "").strip()
        if not candidate:
            continue
        try:
            app_identity = _parse_redis_target(candidate, require_db_index=False)
        except ValueError:
            continue
        # Compare the logical target (host, port, DB index); scheme variants
        # still address the same Redis DB when host/port/index match.
        if test_identity[0] == app_identity[0] and test_identity[2] == app_identity[2] and test_identity[3] == app_identity[3]:
            _fail(
                "JOBSPRINT_TEST_REDIS_URL must not target the same Redis "
                "(host, port, DB index) as the application Redis/broker URL."
            )
    return raw


def _validate_queue_base(raw_queue: str, app_queue: str) -> str:
    del app_queue  # host env may legitimately hold the isolated test base
    queue = (raw_queue or "").strip()
    if not queue:
        _fail(
            "CELERY_DISCOVERY_QUEUE is required for broker integration tests "
            "and must name an isolated test queue (for example "
            "'discovery.dispatch.integration-test'), never the default queue."
        )
    if queue == DEFAULT_DISCOVERY_QUEUE:
        _fail(
            "CELERY_DISCOVERY_QUEUE must not be the production default queue "
            f"{DEFAULT_DISCOVERY_QUEUE!r} for integration tests."
        )
    if queue.endswith("."):
        _fail(
            "CELERY_DISCOVERY_QUEUE test queue base must not end with '.' so "
            "per-test queues can be derived as '<base>.<unique-suffix>'."
        )
    if any(character not in _QUEUE_NAME_ALLOWED_CHARS for character in queue):
        _fail(
            "CELERY_DISCOVERY_QUEUE test queue base contains unsupported "
            "characters; use letters, digits, '.', '_', ':', or '-' so Redis "
            "key scoping is safe."
        )
    return queue


def _alembic_script_directory() -> Any:
    from alembic.script import ScriptDirectory

    location = Path("alembic")
    if not location.is_dir():
        location = BACKEND_DIR / "alembic"
    if not location.is_dir():
        _fail(
            f"Alembic script directory not found at {location}; cannot verify "
            "the required 0009 schema revision read-only."
        )
    try:
        return ScriptDirectory(str(location))
    except Exception as exc:
        _fail(
            "Unable to load Alembic ScriptDirectory for revision validation: "
            f"{type(exc).__name__}."
        )


def _expected_schema_inventory() -> dict[str, dict[str, Any]]:
    """Derive required discovery/dispatch/lease/ingestion schema from ORM models.

    The inventory is intentionally derived from the real model metadata rather
    than duplicated as handwritten names, so the preflight tracks the actual
    tables, columns, indexes, constraints, and foreign keys used by the
    integration path and migration 0009.
    """
    from sqlalchemy import CheckConstraint, UniqueConstraint

    from app.models.job import (
        DiscoveryRun,
        GeographicPlace,
        GeographicRegion,
        Job,
        JobSkill,
        JobSource,
        JobSourcePosting,
        JobSourcePostingLocation,
        JobSourcePostingRemoteEligibility,
        SourceDispatchClaim,
        SourceExecutionLease,
        TransactionalOutbox,
    )
    from app.models.profile import Skill

    models = (
        JobSource,
        Job,
        JobSourcePosting,
        JobSkill,
        Skill,
        DiscoveryRun,
        SourceExecutionLease,
        SourceDispatchClaim,
        TransactionalOutbox,
        GeographicPlace,
        GeographicRegion,
        JobSourcePostingLocation,
        JobSourcePostingRemoteEligibility,
    )
    inventory: dict[str, dict[str, Any]] = {}
    for model in models:
        table = model.__table__
        indexes = {
            str(index.name): bool(index.unique)
            for index in table.indexes
            if index.name
        }
        uniques: set[str] = set()
        unique_columns: set[tuple[str, ...]] = set()
        for constraint in table.constraints:
            if not isinstance(constraint, UniqueConstraint):
                continue
            if constraint.name:
                uniques.add(str(constraint.name))
            else:
                unique_columns.add(
                    tuple(str(column.name) for column in constraint.columns)
                )
        checks = {
            str(constraint.name)
            for constraint in table.constraints
            if isinstance(constraint, CheckConstraint) and constraint.name
        }
        foreign_keys = set()
        for constraint in table.foreign_key_constraints:
            elements = tuple(constraint.elements)
            if not elements:
                continue
            local_columns = tuple(str(element.parent.name) for element in elements)
            referenced_table = str(elements[0].column.table.name)
            referenced_columns = tuple(
                str(element.column.name) for element in elements
            )
            ondelete = (constraint.ondelete or "NO ACTION").strip().upper()
            foreign_keys.add(
                (
                    local_columns,
                    referenced_table,
                    referenced_columns,
                    ondelete,
                )
            )
        inventory[str(table.name)] = {
            "columns": {str(column.name) for column in table.columns},
            "indexes": indexes,
            "unique_constraints": uniques,
            "unique_columns": {cols for cols in unique_columns if cols},
            "check_constraints": checks,
            "primary_key": tuple(
                str(column.name) for column in table.primary_key.columns
            ),
            "foreign_keys": foreign_keys,
        }
    return inventory


def _inspect_postgres_schema_catalog(connection: Any) -> dict[str, Any]:
    """Read tables/columns/indexes/constraints/FKs using catalog SELECTs only."""
    from sqlalchemy import text

    table_rows = connection.execute(
        text(
            "SELECT table_name, column_name "
            "FROM information_schema.columns "
            "WHERE table_schema::text = ANY (current_schemas(false)::text[])"
        )
    ).all()
    tables: dict[str, set[str]] = {}
    for table_name, column_name in table_rows:
        tables.setdefault(str(table_name), set()).add(str(column_name))

    index_rows = connection.execute(
        text(
            "SELECT t.relname, i.relname, ix.indisunique "
            "FROM pg_index ix "
            "JOIN pg_class t ON t.oid = ix.indrelid "
            "JOIN pg_class i ON i.oid = ix.indexrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = ANY (current_schemas(false))"
        )
    ).all()
    indexes: dict[str, dict[str, bool]] = {}
    for table_name, index_name, is_unique in index_rows:
        indexes.setdefault(str(table_name), {})[str(index_name)] = bool(
            is_unique
        )

    constraint_rows = connection.execute(
        text(
            "SELECT t.relname, c.conname, c.contype, c.confdeltype, "
            "rt.relname, "
            "ARRAY(SELECT a.attname "
            "FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_attribute a ON a.attrelid = c.conrelid "
            "AND a.attnum = k.attnum ORDER BY k.ord), "
            "ARRAY(SELECT a.attname "
            "FROM unnest(c.confkey) WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_attribute a ON a.attrelid = c.confrelid "
            "AND a.attnum = k.attnum ORDER BY k.ord) "
            "FROM pg_constraint c "
            "JOIN pg_class t ON t.oid = c.conrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "LEFT JOIN pg_class rt ON rt.oid = c.confrelid "
            "WHERE n.nspname = ANY (current_schemas(false))"
        )
    ).all()

    uniques: dict[str, set[str]] = {}
    unique_columns: dict[str, set[tuple[str, ...]]] = {}
    checks: dict[str, set[str]] = {}
    primary_keys: dict[str, set[tuple[str, ...]]] = {}
    foreign_keys: set[tuple[str, tuple[str, ...], str, tuple[str, ...], str]] = set()
    delete_actions = {
        "a": "NO ACTION",
        "r": "RESTRICT",
        "c": "CASCADE",
        "n": "SET NULL",
        "d": "SET DEFAULT",
    }
    for (
        table_name,
        constraint_name,
        constraint_type,
        delete_type,
        referenced_table,
        columns,
        referenced_columns,
    ) in constraint_rows:
        table = str(table_name)
        name = str(constraint_name)
        ctype = str(constraint_type).strip()
        column_tuple = tuple(str(item) for item in (columns or ()))
        if ctype == "u":
            uniques.setdefault(table, set()).add(name)
            if column_tuple:
                unique_columns.setdefault(table, set()).add(column_tuple)
        elif ctype == "c":
            checks.setdefault(table, set()).add(name)
        elif ctype == "p":
            primary_keys.setdefault(table, set()).add(column_tuple)
        elif ctype == "f":
            if referenced_table is None:
                continue
            action = delete_actions.get(str(delete_type or "").strip().lower(), "")
            foreign_keys.add(
                (
                    table,
                    column_tuple,
                    str(referenced_table),
                    tuple(str(item) for item in (referenced_columns or ())),
                    action,
                )
            )
    return {
        "tables": tables,
        "indexes": indexes,
        "uniques": uniques,
        "unique_columns": unique_columns,
        "checks": checks,
        "primary_keys": primary_keys,
        "foreign_keys": foreign_keys,
    }


def _validate_required_schema_objects(actual: Mapping[str, Any]) -> None:
    expected = _expected_schema_inventory()
    actual_tables = actual["tables"]
    actual_indexes = actual["indexes"]
    actual_uniques = actual["uniques"]
    actual_unique_columns = actual.get("unique_columns", {})
    actual_checks = actual["checks"]
    actual_primary_keys = actual["primary_keys"]
    actual_foreign_keys = actual["foreign_keys"]

    missing: list[str] = []
    for table_name, spec in expected.items():
        if table_name not in actual_tables:
            missing.append(f"table {table_name}")
            continue
        actual_columns = actual_tables[table_name]
        for column_name in sorted(spec["columns"] - actual_columns):
            missing.append(f"column {table_name}.{column_name}")
        actual_table_indexes = actual_indexes.get(table_name, {})
        for index_name, expected_unique in sorted(spec["indexes"].items()):
            if index_name not in actual_table_indexes:
                missing.append(f"index {table_name}.{index_name}")
                continue
            actual_unique = bool(actual_table_indexes[index_name])
            if actual_unique != bool(expected_unique):
                expected_label = "unique" if expected_unique else "non-unique"
                actual_label = "unique" if actual_unique else "non-unique"
                missing.append(
                    f"index {table_name}.{index_name} uniqueness mismatch: "
                    f"expected {expected_label}, found {actual_label}"
                )
        for constraint_name in sorted(
            spec["unique_constraints"] - actual_uniques.get(table_name, set())
        ):
            missing.append(
                f"unique constraint {table_name}.{constraint_name}"
            )
        for columns in sorted(spec.get("unique_columns", set())):
            if columns not in actual_unique_columns.get(table_name, set()):
                missing.append(
                    "unique constraint "
                    f"{table_name}({', '.join(columns)})"
                )
        for constraint_name in sorted(
            spec["check_constraints"] - actual_checks.get(table_name, set())
        ):
            missing.append(f"check constraint {table_name}.{constraint_name}")
        expected_pk = tuple(spec["primary_key"])
        if expected_pk and expected_pk not in actual_primary_keys.get(
            table_name, set()
        ):
            missing.append(
                f"primary key {table_name}({', '.join(expected_pk)})"
            )
        for (
            local_columns,
            referenced_table,
            referenced_columns,
            ondelete,
        ) in sorted(spec["foreign_keys"]):
            expected_fk = (
                table_name,
                local_columns,
                referenced_table,
                referenced_columns,
                ondelete,
            )
            if expected_fk not in actual_foreign_keys:
                missing.append(
                    "foreign key "
                    f"{table_name}({', '.join(local_columns)}) -> "
                    f"{referenced_table}({', '.join(referenced_columns)}) "
                    f"ON DELETE {ondelete}"
                )

    if missing:
        preview_limit = 60
        preview = "; ".join(missing[:preview_limit])
        remainder = len(missing) - preview_limit
        if remainder > 0:
            preview += f"; ... (+{remainder} more)"
        _fail(
            "Integration schema preflight failed on jobsprint_test: missing or "
            "incompatible database objects required by the discovery/dispatch/"
            f"lease/ingestion integration path: {preview}. Apply the repository "
            "Alembic migrations externally before running integration tests; "
            "this harness is read-only and never runs migrations or reconstructs "
            "schema."
        )


def _verify_required_schema_objects_read_only(engine: Any) -> None:
    from sqlalchemy import text

    db_name: Any = None
    try:
        with engine.connect() as connection:
            try:
                connection.execute(text("SET TRANSACTION READ ONLY"))
                connection.execute(text("SET LOCAL statement_timeout = '10000ms'"))
                db_name = connection.execute(
                    text("SELECT current_database()")
                ).scalar_one()
                actual = _inspect_postgres_schema_catalog(connection)
            finally:
                connection.rollback()
    except Exception as exc:
        _fail(
            "Unable to inspect PostgreSQL schema objects on jobsprint_test: "
            f"{type(exc).__name__}. Ensure the test database is reachable; the "
            "harness never skips and never modifies schema."
        )
    if str(db_name).strip() != "jobsprint_test":
        _fail(
            "Connected PostgreSQL database is not 'jobsprint_test' "
            f"(got {str(db_name)!r}); refusing schema preflight."
        )
    _validate_required_schema_objects(actual)


def _verify_alembic_revision_read_only(database_url: str) -> None:
    from alembic.runtime.migration import MigrationContext
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    from app.cli.check_worker_readiness import REQUIRED_REVISION, classify_revision

    script = _alembic_script_directory()
    try:
        parsed_database_url = make_url(database_url)
    except Exception:
        _fail("JOBSPRINT_TEST_DATABASE_URL could not be parsed for revision check.")
    drivername = (parsed_database_url.drivername or "").strip().lower()
    engine = None
    try:
        try:
            engine = create_engine(
                parsed_database_url,
                pool_pre_ping=True,
                pool_timeout=5,
                connect_args=_connect_args_for_drivername(drivername, 5),
            )
        except Exception as exc:
            _fail(
                "Unable to construct a PostgreSQL engine for JOBSPRINT_TEST_DATABASE_URL: "
                f"{type(exc).__name__}."
            )

        try:
            with engine.connect() as connection:
                try:
                    connection.execute(text("SET TRANSACTION READ ONLY"))
                    connection.execute(text("SET LOCAL statement_timeout = '10000ms'"))
                    db_name = connection.execute(
                        text("SELECT current_database()")
                    ).scalar_one()
                    if str(db_name).strip() != "jobsprint_test":
                        _fail(
                            "Connected PostgreSQL database is not 'jobsprint_test' "
                            f"(got {str(db_name)!r}); refusing to use it."
                        )
                    connection.execute(text("SELECT 1"))
                    context = MigrationContext.configure(connection)
                    heads = tuple(context.get_current_heads())
                finally:
                    connection.rollback()
        except Exception as exc:
            _fail(
                "Unable to perform read-only PostgreSQL/Alembic revision check on "
                f"jobsprint_test: {type(exc).__name__}. Ensure the PostgreSQL test "
                "service is running and JOBSPRINT_TEST_DATABASE_URL is correct; "
                "the harness never runs migrations and never skips."
            )

        if not heads:
            _fail(
                "Alembic current revision is missing/empty on jobsprint_test. "
                f"Expected revision {REQUIRED_REVISION} or a compatible descendant; "
                "migrate the test database before running integration tests."
            )
        if len(heads) != 1:
            _fail(
                "Multiple or divergent Alembic current revisions found on "
                f"jobsprint_test: {heads!r}. Expected a single revision "
                f"{REQUIRED_REVISION} or compatible descendant."
            )
        revision = heads[0]
        if not isinstance(revision, str) or not revision.strip():
            _fail(
                "Alembic current revision returned an invalid empty/unknown value "
                "on jobsprint_test."
            )
        revision = revision.strip()
        status = classify_revision(script, revision)
        if status != "success":
            _fail(
                f"Alembic revision check failed on jobsprint_test: current "
                f"revision {revision!r} classified as {status!r}; expected "
                f"revision {REQUIRED_REVISION} or a compatible descendant. "
                "The harness is read-only and will not migrate."
            )
        _verify_required_schema_objects_read_only(engine)
    finally:
        if engine is not None:
            try:
                engine.dispose()
            except Exception:
                pass


@dataclass(frozen=True)
class IntegrationTestConfig:
    database_url: str
    redis_url: str
    queue_base: str
    backend_dir: Path = BACKEND_DIR

    def make_queue_name(self) -> str:
        suffix = uuid.uuid4().hex[:12]
        queue = f"{self.queue_base}.{suffix}"
        self.assert_isolated_queue_name(queue)
        return queue

    def assert_isolated_queue_name(self, queue_name: str) -> None:
        if self.queue_base == DEFAULT_DISCOVERY_QUEUE:
            _fail(
                "Configured test queue base must not be the production default "
                f"queue {DEFAULT_DISCOVERY_QUEUE!r}."
            )
        if not isinstance(queue_name, str) or not queue_name.strip():
            _fail("Isolated integration queue name must be a non-empty string.")
        if queue_name == DEFAULT_DISCOVERY_QUEUE:
            _fail(
                "Refusing to use the production default queue "
                f"{DEFAULT_DISCOVERY_QUEUE!r} in integration harness."
            )
        if any(character not in _QUEUE_NAME_ALLOWED_CHARS for character in queue_name):
            _fail(
                "Isolated integration queue name contains unsupported characters "
                "for safe Redis key scoping; use letters, digits, '.', '_', ':', "
                "or '-'."
            )
        if (
            not queue_name.startswith(self.queue_base + ".")
            or len(queue_name) <= len(self.queue_base) + 1
            or queue_name == self.queue_base
        ):
            # A per-test queue must always be uniquely generated from the
            # configured isolated test queue base; the bare base queue is not
            # an acceptable isolated per-test queue.
            _fail(
                f"Queue {queue_name!r} must be a uniquely generated queue "
                f"derived from configured test queue base {self.queue_base!r} "
                "as '<base>.<unique-suffix>'."
            )

    def build_worker_env(
        self,
        queue_name: str,
        *,
        extra: Optional[Mapping[str, str]] = None,
        for_container: bool = False,
    ) -> dict[str, str]:
        self.assert_isolated_queue_name(queue_name)
        protected = {
            "DATABASE_URL": self.database_url,
            "REDIS_URL": self.redis_url,
            "CELERY_BROKER_URL": self.redis_url,
            "CELERY_DISCOVERY_QUEUE": queue_name,
            # Worker-side test-only barrier helpers use the same isolated test
            # Redis target and can never inherit an ambient application URL.
            "JOBSPRINT_TEST_REDIS_URL": self.redis_url,
        }
        if for_container:
            env: dict[str, str] = {
                "APP_ENV": "test",
                "PYTHONUNBUFFERED": "1",
                "PYTHONDONTWRITEBYTECODE": "1",
                "PYTHONPATH": "/app",
                "CELERY_WORKER_CONCURRENCY": "1",
            }
        else:
            env = dict(os.environ)
            for key in list(env.keys()):
                if key in _SCRUBBED_ENV_KEYS or key.startswith(_SCRUBBED_ENV_PREFIXES):
                    env.pop(key, None)
            env.update(
                {
                    "APP_ENV": "test",
                    "CELERY_WORKER_CONCURRENCY": "1",
                }
            )
        if extra:
            for key, value in extra.items():
                if not isinstance(key, str) or not key.strip():
                    _fail("Integration env override keys must be non-empty strings.")
                if not isinstance(value, str):
                    _fail(f"Integration env override for {key!r} must be a string.")
                env[key] = value
        # Test DB/broker/queue targets are always authoritative and cannot be
        # overridden by extra mappings or ambient host application env.
        env.update(protected)
        return env

    def build_cli_env(
        self,
        queue_name: str,
        *,
        extra: Optional[Mapping[str, str]] = None,
        for_container: bool = False,
    ) -> dict[str, str]:
        return self.build_worker_env(
            queue_name, extra=extra, for_container=for_container
        )


def wait_for_condition(
    predicate: Callable[[], Any],
    *,
    timeout: float,
    interval: float = 0.05,
    description: str = "condition",
    diagnostics: Optional[Callable[[], Any]] = None,
) -> Any:
    """Bounded condition polling with monotonic deadline and clear timeout."""
    if timeout <= 0:
        raise ValueError("timeout must be positive")
    if interval <= 0:
        raise ValueError("interval must be positive")
    deadline = time.monotonic() + float(timeout)
    last_error: Optional[BaseException] = None
    while True:
        try:
            result = predicate()
            if result:
                return result
            last_error = None
        except Exception as exc:  # diagnostics must not hide timeout failure
            last_error = exc
        now = time.monotonic()
        if now >= deadline:
            diagnostic_text = ""
            if diagnostics is not None:
                try:
                    diagnostic_text = f" diagnostics={diagnostics()!r}"
                except Exception as diag_exc:
                    diagnostic_text = (
                        f" diagnostics_error={type(diag_exc).__name__}"
                    )
            error_type = type(last_error).__name__ if last_error else None
            raise TimeoutError(
                f"Timed out after {timeout:.3f}s waiting for {description}; "
                f"last_error={error_type}{diagnostic_text}"
            )
        time.sleep(min(interval, max(0.0, deadline - now)))


@dataclass
class SourceRowLock:
    source_id: Any
    backend_pid: int
    _connection: Any = field(repr=False)
    _transaction: Any = field(repr=False)
    _released: bool = field(default=False, repr=False)

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        try:
            self._transaction.rollback()
        finally:
            try:
                self._connection.close()
            except Exception:
                pass


class PgAlembicIntegrationFixture:
    """Per-test PostgreSQL handle with tracked synthetic rows only."""

    def __init__(
        self,
        *,
        config: IntegrationTestConfig,
        engine: Any,
        session_factory: Any,
    ) -> None:
        self.config = config
        self.engine = engine
        self.session_factory = session_factory
        # Only synthetic sources created by seed_source() are owned and may be
        # locked or used to derive postings/jobs eligible for cleanup.
        self._source_ids: set[uuid.UUID] = set()
        self._preexisting_job_ids: set[uuid.UUID] = set()
        self._active_locks: list[SourceRowLock] = []

    def seed_source(
        self,
        *,
        ats_provider: str = "greenhouse",
        board_identifier: Optional[str] = None,
        company_name: Optional[str] = None,
        api_region: str = "global",
        is_active: bool = True,
    ) -> uuid.UUID:
        from app.models.job import JobSource

        provider = (ats_provider or "").strip().lower()
        if not provider or len(provider) > 50:
            raise ValueError("ats_provider must be a non-empty string <= 50 chars.")
        board = board_identifier or f"wp3b-{uuid.uuid4().hex}"
        if not board.strip() or len(board) > 120:
            raise ValueError(
                "board_identifier must be a non-empty string <= 120 chars."
            )
        company = company_name or f"WP3B Synthetic {board[:32]}"
        if not company.strip() or len(company) > 255:
            raise ValueError("company_name must be a non-empty string <= 255 chars.")
        region = (api_region or "global").strip().lower()
        if not region or len(region) > 20:
            raise ValueError("api_region must be a non-empty string <= 20 chars.")

        source_id = uuid.uuid4()
        with self.session_factory() as session:
            with session.begin():
                session.add(
                    JobSource(
                        id=source_id,
                        company_name=company,
                        ats_provider=provider,
                        board_identifier=board,
                        api_region=region,
                        is_active=bool(is_active),
                        failure_count=0,
                    )
                )
        self._source_ids.add(source_id)
        return source_id

    def snapshot_preexisting_jobs(self) -> None:
        """Record pre-existing Job IDs so cleanup can never delete them."""
        from sqlalchemy import select

        from app.models.job import Job

        with self.session_factory() as session:
            self._preexisting_job_ids = set(
                session.execute(select(Job.id)).scalars()
            )

    def _require_owned_source(self, source_id: uuid.UUID) -> uuid.UUID:
        try:
            candidate = source_id if isinstance(source_id, uuid.UUID) else uuid.UUID(str(source_id))
        except (TypeError, ValueError) as exc:
            raise ValueError("source_id must be a UUID created by seed_source().") from exc
        if candidate not in self._source_ids:
            raise AssertionError(
                "Refusing to operate on a JobSource that was not created by "
                "this fixture's seed_source()."
            )
        return candidate

    @contextmanager
    def source_row_lock(self, source_id: uuid.UUID) -> Iterator[SourceRowLock]:
        """Hold an uncommitted FOR UPDATE lock only on a fixture-owned source."""
        owned_source_id = self._require_owned_source(source_id)
        from sqlalchemy import text

        connection = self.engine.connect()
        transaction = connection.begin()
        lock: Optional[SourceRowLock] = None
        try:
            row = connection.execute(
                text(
                    "SELECT id FROM job_sources "
                    "WHERE id = CAST(:source_id AS uuid) FOR UPDATE"
                ),
                {"source_id": str(owned_source_id)},
            ).first()
            if row is None:
                raise AssertionError(
                    "Fixture-owned JobSource row was not found for FOR UPDATE lock."
                )
            backend_pid = int(
                connection.execute(text("SELECT pg_backend_pid()")).scalar_one()
            )
            lock = SourceRowLock(
                source_id=owned_source_id,
                backend_pid=backend_pid,
                _connection=connection,
                _transaction=transaction,
            )
            self._active_locks.append(lock)
            yield lock
        finally:
            if lock is not None:
                lock.release()
            else:
                try:
                    transaction.rollback()
                finally:
                    connection.close()

    def release_active_locks(self) -> None:
        for lock in self._active_locks:
            lock.release()
        self._active_locks.clear()

    def find_lock_waits(self, blocker_pid: int) -> list[dict[str, Any]]:
        """Return safe lock-wait diagnostics for sessions blocked by ``blocker_pid``.

        Only PID/wait-event categories are returned; query text and bind
        parameters are never read or exposed.
        """
        from sqlalchemy import text

        with self.engine.connect() as connection:
            rows = connection.execute(
                text(
                    "SELECT pid, wait_event_type, wait_event "
                    "FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "AND pid <> pg_backend_pid() "
                    "AND wait_event_type = 'Lock' "
                    "AND CAST(:blocker_pid AS integer) = ANY(pg_blocking_pids(pid)) "
                    "ORDER BY pid"
                ),
                {"blocker_pid": int(blocker_pid)},
            ).mappings().all()
        return [
            {
                "pid": int(row["pid"]),
                "wait_event_type": str(row["wait_event_type"]),
                "wait_event": str(row["wait_event"]),
            }
            for row in rows
        ]

    def wait_for_lock_wait(
        self,
        blocker_pid: int,
        *,
        timeout: float = 20.0,
        interval: float = 0.05,
    ) -> dict[str, Any]:
        """Wait boundedly until a PostgreSQL session blocks on ``blocker_pid``."""
        return wait_for_condition(
            lambda: next(
                iter(self.find_lock_waits(blocker_pid)),
                None,
            ),
            timeout=timeout,
            interval=interval,
            description=f"session blocked by PostgreSQL PID {int(blocker_pid)}",
            diagnostics=lambda: {"lock_waits": self.find_lock_waits(blocker_pid)},
        )

    def cleanup_tracked_rows(self) -> None:
        """Delete only rows owned by fixture-created synthetic sources."""
        from sqlalchemy import delete, select

        from app.models.job import (
            DiscoveryRun,
            Job,
            JobSkill,
            JobSource,
            JobSourcePosting,
            JobSourcePostingLocation,
            JobSourcePostingRemoteEligibility,
            SourceDispatchClaim,
            SourceExecutionLease,
        )

        self.release_active_locks()
        source_ids = list(self._source_ids)
        if not source_ids:
            return

        with self.session_factory() as session:
            with session.begin():
                posting_rows = session.execute(
                    select(
                        JobSourcePosting.id,
                        JobSourcePosting.job_id,
                    ).where(JobSourcePosting.source_id.in_(source_ids))
                ).all()
                posting_ids = [posting_id for posting_id, _ in posting_rows]
                candidate_job_ids = {
                    job_id for _, job_id in posting_rows if job_id is not None
                } - self._preexisting_job_ids

                if posting_ids:
                    session.execute(
                        delete(JobSourcePostingLocation).where(
                            JobSourcePostingLocation.posting_id.in_(posting_ids)
                        )
                    )
                    session.execute(
                        delete(JobSourcePostingRemoteEligibility).where(
                            JobSourcePostingRemoteEligibility.posting_id.in_(posting_ids)
                        )
                    )
                    session.execute(
                        delete(JobSourcePosting).where(
                            JobSourcePosting.id.in_(posting_ids)
                        )
                    )

                session.execute(
                    delete(DiscoveryRun).where(
                        DiscoveryRun.source_id.in_(source_ids)
                    )
                )
                session.execute(
                    delete(SourceDispatchClaim).where(
                        SourceDispatchClaim.source_id.in_(source_ids)
                    )
                )
                session.execute(
                    delete(SourceExecutionLease).where(
                        SourceExecutionLease.source_id.in_(source_ids)
                    )
                )

                if candidate_job_ids:
                    still_referenced = set(
                        session.execute(
                            select(JobSourcePosting.job_id).where(
                                JobSourcePosting.job_id.in_(list(candidate_job_ids))
                            )
                        ).scalars()
                    )
                    deletable_job_ids = [
                        job_id
                        for job_id in candidate_job_ids
                        if job_id not in still_referenced
                    ]
                    if deletable_job_ids:
                        session.execute(
                            delete(JobSkill).where(
                                JobSkill.job_id.in_(deletable_job_ids)
                            )
                        )
                        session.execute(
                            delete(Job).where(Job.id.in_(deletable_job_ids))
                        )

                session.execute(
                    delete(JobSource).where(JobSource.id.in_(source_ids))
                )

        self._source_ids.clear()
        self._preexisting_job_ids.clear()


class RedisQueueHarness:
    """Scoped Redis queue/key helpers; never flushes the Redis database."""

    def __init__(
        self,
        *,
        config: IntegrationTestConfig,
        queue_name: str,
        client: Any,
    ) -> None:
        config.assert_isolated_queue_name(queue_name)
        self.config = config
        self.queue_name = queue_name
        self.client = client
        self._active_barriers: list[Any] = []

    def create_fake_connector_barrier(
        self,
        *,
        provider: str,
        board_identifier: str,
        namespace: Optional[str] = None,
    ) -> Any:
        """Create a scoped Mode B barrier controller on this isolated Redis."""
        from tests.integration.fake_connector_barrier import FakeConnectorBarrier

        barrier_namespace = namespace or f"wp4{uuid.uuid4().hex[:16]}"
        barrier = FakeConnectorBarrier(
            client=self.client,
            namespace=barrier_namespace,
            provider=provider,
            board_identifier=board_identifier,
        )
        self._active_barriers.append(barrier)
        return barrier

    @contextmanager
    def fake_connector_barrier(
        self,
        *,
        provider: str,
        board_identifier: str,
        namespace: Optional[str] = None,
    ) -> Iterator[Any]:
        """Context-managed barrier whose cleanup always releases the worker."""
        barrier = self.create_fake_connector_barrier(
            provider=provider,
            board_identifier=board_identifier,
            namespace=namespace,
        )
        try:
            yield barrier
        finally:
            try:
                barrier.cleanup()
            finally:
                if barrier in self._active_barriers:
                    self._active_barriers.remove(barrier)

    def release_all_fake_connector_barriers(self) -> None:
        """Release every tracked barrier; preserve unacknowledged markers."""
        barriers = list(self._active_barriers)
        self._active_barriers.clear()
        failures: list[str] = []
        for barrier in barriers:
            try:
                barrier.cleanup()
            except Exception as exc:
                failures.append(type(exc).__name__)
        if failures:
            raise RuntimeError(
                "Fake connector barrier cleanup failed: " + ", ".join(failures)
            )

    def _assert_own_queue(self, queue_name: Optional[str]) -> str:
        target = self.queue_name if queue_name is None else queue_name
        if target != self.queue_name:
            _fail(
                "Redis cleanup/query helpers are restricted to the current "
                "test's isolated queue name."
            )
        self.config.assert_isolated_queue_name(target)
        return target

    def queue_keys(self, queue_name: Optional[str] = None) -> list[str]:
        target = self._assert_own_queue(queue_name)
        keys: set[str] = set()
        if self.client.exists(target):
            keys.add(target)
        binding = f"_kombu.binding.{target}"
        if self.client.exists(binding):
            keys.add(binding)
        for key in self.client.scan_iter(match=f"{target}*", count=100):
            text_key = key if isinstance(key, str) else key.decode("utf-8", "replace")
            if text_key == target or text_key.startswith(target + "\x06\x16"):
                keys.add(text_key)
        return sorted(keys)

    def queue_depth(self, queue_name: Optional[str] = None) -> int:
        total = 0
        for key in self.queue_keys(queue_name):
            key_type = self.client.type(key)
            if key_type == "list":
                total += int(self.client.llen(key))
        return total

    def purge_queue(self, queue_name: Optional[str] = None) -> int:
        keys = self.queue_keys(queue_name)
        if not keys:
            return 0
        return int(self.client.delete(*keys))

    def wait_queue_empty(
        self,
        *,
        timeout: float = 10.0,
        interval: float = 0.05,
    ) -> None:
        wait_for_condition(
            lambda: self.queue_depth() == 0,
            timeout=timeout,
            interval=interval,
            description=f"isolated queue {self.queue_name!r} to become empty",
            diagnostics=lambda: {"depth": self.queue_depth(), "keys": self.queue_keys()},
        )


@dataclass
class IntegrationTestState:
    worker_lifecycle: Optional["WorkerLifecycle"] = None


@pytest.fixture(scope="function")
def integration_test_state() -> IntegrationTestState:
    return IntegrationTestState()


@pytest.fixture(scope="session")
def integration_test_config() -> IntegrationTestConfig:
    app_database_url, app_redis_url, app_broker_url, app_queue = (
        _load_app_config_snapshot()
    )
    database_url = _validate_database_url(
        os.getenv("JOBSPRINT_TEST_DATABASE_URL", ""),
        app_database_url,
    )
    redis_url = _validate_redis_url(
        os.getenv("JOBSPRINT_TEST_REDIS_URL", ""),
        (app_redis_url, app_broker_url),
    )
    queue_base = _validate_queue_base(
        os.getenv("CELERY_DISCOVERY_QUEUE", ""),
        app_queue,
    )
    _verify_alembic_revision_read_only(database_url)
    return IntegrationTestConfig(
        database_url=database_url,
        redis_url=redis_url,
        queue_base=queue_base,
        backend_dir=BACKEND_DIR,
    )


@pytest.fixture(scope="function")
def integration_queue_name(integration_test_config: IntegrationTestConfig) -> str:
    return integration_test_config.make_queue_name()


@pytest.fixture(scope="function")
def short_ttl_env() -> dict[str, str]:
    env = dict(ACK_LOSS_SHORT_TTL_ENV)
    budget = float(env["DISCOVERY_DISPATCH_PUBLISH_ATTEMPT_BUDGET_SECONDS"])
    reservation = float(env["DISCOVERY_DISPATCH_RESERVATION_TTL_SECONDS"])
    delivery = float(env["DISCOVERY_DISPATCH_DELIVERY_TTL_SECONDS"])
    if not (0.0 < budget < reservation and delivery > 0.0):
        raise AssertionError("Invalid acknowledgement-loss short TTL invariants.")
    return env


@pytest.fixture(scope="function")
def wait_until() -> Callable[..., Any]:
    return wait_for_condition


@pytest.fixture(scope="function")
def pg_alembic_integration_fixture(
    integration_test_config: IntegrationTestConfig,
    integration_test_state: IntegrationTestState,
) -> Iterator[PgAlembicIntegrationFixture]:
    from sqlalchemy import create_engine
    from sqlalchemy.engine import make_url
    from sqlalchemy.orm import sessionmaker

    parsed = make_url(integration_test_config.database_url)
    drivername = (parsed.drivername or "").strip().lower()
    engine = create_engine(
        parsed,
        pool_pre_ping=True,
        pool_timeout=10,
        connect_args=_connect_args_for_drivername(drivername, 10),
        isolation_level="READ COMMITTED",
    )
    session_factory = sessionmaker(
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        bind=engine,
        future=True,
    )
    handle = PgAlembicIntegrationFixture(
        config=integration_test_config,
        engine=engine,
        session_factory=session_factory,
    )
    try:
        try:
            with engine.connect() as connection:
                from sqlalchemy import text

                db_name = connection.execute(
                    text("SELECT current_database()")
                ).scalar_one()
                if str(db_name).strip() != "jobsprint_test":
                    _fail(
                        "Connected database is not 'jobsprint_test' "
                        f"(got {str(db_name)!r}); refusing cleanup/use."
                    )
                handle.snapshot_preexisting_jobs()
        except Exception as exc:
            _fail(
                "Unable to connect to PostgreSQL jobsprint_test for integration "
                f"fixture: {type(exc).__name__}. Ensure the test service is "
                "running; the harness fails rather than skipping."
            )
        yield handle
    finally:
        cleanup_error: Optional[BaseException] = None
        try:
            lifecycle = integration_test_state.worker_lifecycle
            if lifecycle is not None and not lifecycle.termination_confirmed:
                raise RuntimeError(
                    "Refusing scoped DB cleanup: worker termination was not "
                    "confirmed by the worker lifecycle fixture."
                )
            handle.cleanup_tracked_rows()
        except BaseException as exc:
            cleanup_error = exc
        finally:
            try:
                engine.dispose()
            except Exception:
                pass
        if cleanup_error is not None:
            raise cleanup_error


@pytest.fixture(scope="function")
def integration_redis_fixture(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    integration_test_state: IntegrationTestState,
) -> Iterator[RedisQueueHarness]:
    try:
        import redis
    except Exception as exc:
        _fail(
            "The redis Python package is required for broker integration tests: "
            f"{type(exc).__name__}."
        )

    client = None
    try:
        client = redis.Redis.from_url(
            integration_test_config.redis_url,
            socket_connect_timeout=5,
            socket_timeout=5,
            decode_responses=True,
        )
        client.ping()
    except Exception as exc:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        _fail(
            "Unable to connect to isolated test Redis via "
            f"JOBSPRINT_TEST_REDIS_URL: {type(exc).__name__}. Ensure the test "
            "Redis service is running; the harness fails rather than skipping."
        )

    harness = RedisQueueHarness(
        config=integration_test_config,
        queue_name=integration_queue_name,
        client=client,
    )
    try:
        yield harness
    finally:
        barrier_error: Optional[BaseException] = None
        try:
            try:
                harness.release_all_fake_connector_barriers()
            except BaseException as exc:
                barrier_error = exc
            lifecycle = integration_test_state.worker_lifecycle
            if lifecycle is not None and not lifecycle.termination_confirmed:
                raise RuntimeError(
                    "Refusing Redis queue cleanup: worker termination was not "
                    "confirmed by the worker lifecycle fixture."
                )
            harness.purge_queue()
        finally:
            try:
                client.close()
            except Exception:
                pass
        if barrier_error is not None:
            raise barrier_error


def _run_docker(args: Sequence[str], *, timeout: float = 30.0) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(
            ["docker", *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except FileNotFoundError as exc:
        raise RuntimeError(
            "Docker CLI is required for the worker container integration "
            "harness, but 'docker' was not found on PATH."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f"Docker command timed out after {timeout:.1f}s: docker {args[0] if args else ''}."
        ) from exc


def _posix_process_group_exists(pgid: int) -> bool:
    if os.name != "posix":
        return False
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


class WorkerHandle:
    """Tracked Celery worker container or local process."""

    def __init__(
        self,
        *,
        kind: str,
        name: str,
        grace_seconds: float = 10.0,
        timeout_seconds: float = 30.0,
        container_id: Optional[str] = None,
        process: Optional[subprocess.Popen] = None,
        log_path: Optional[Path] = None,
        log_file: Any = None,
    ) -> None:
        self.kind = kind
        self.name = name
        self.grace_seconds = float(grace_seconds)
        self.timeout_seconds = float(timeout_seconds)
        self.container_id = container_id
        self.process = process
        self.log_path = log_path
        self._log_file = log_file
        self._stopped = False

    @property
    def parent_pid(self) -> Optional[int]:
        if self.kind == "process" and self.process is not None:
            return int(self.process.pid)
        if self.kind == "container":
            state = self._container_state()
            if state is None:
                return None
            pid = state.get("Pid")
            try:
                return int(pid) if pid is not None else None
            except (TypeError, ValueError):
                return None
        return None

    def _container_state(self) -> Optional[dict[str, Any]]:
        if self.kind != "container" or not self.container_id:
            return None
        result = _run_docker(
            ["inspect", "-f", "{{json .State}}", self.container_id],
            timeout=10.0,
        )
        if result.returncode != 0:
            combined = f"{result.stdout}\n{result.stderr}".lower()
            if "no such object" in combined or "no such container" in combined:
                return None
            raise RuntimeError(
                f"Unable to inspect worker container {self.name!r} "
                f"(docker exit {result.returncode})."
            )
        raw = (result.stdout or "").strip()
        if not raw:
            return None
        try:
            import json

            state = json.loads(raw)
        except Exception as exc:
            raise RuntimeError(
                f"Unable to parse worker container state for {self.name!r}: "
                f"{type(exc).__name__}."
            ) from exc
        return state if isinstance(state, dict) else None

    def is_running(self) -> bool:
        if self.kind == "container":
            state = self._container_state()
            return bool(state and state.get("Running"))
        return bool(self.process is not None and self.process.poll() is None)

    def exit_code(self) -> Optional[int]:
        if self.kind == "container":
            state = self._container_state()
            if state is None:
                return None
            try:
                return int(state.get("ExitCode"))
            except (TypeError, ValueError):
                return None
        if self.process is not None:
            return self.process.poll()
        return None

    def logs(self, *, tail: Optional[int] = None) -> str:
        if self.kind == "container":
            if not self.container_id:
                return ""
            args = ["logs"]
            if tail is not None:
                args.extend(["--tail", str(int(tail))])
            args.append(self.container_id)
            result = _run_docker(args, timeout=15.0)
            if result.returncode != 0:
                raise RuntimeError(
                    f"Unable to read logs for worker container {self.name!r} "
                    f"(docker exit {result.returncode})."
                )
            return (result.stdout or "") + (result.stderr or "")
        if self.log_path is not None and self.log_path.exists():
            if self._log_file is not None and not self._log_file.closed:
                try:
                    self._log_file.flush()
                except Exception:
                    pass
            text = self.log_path.read_text(encoding="utf-8", errors="replace")
            if tail is not None:
                lines = text.splitlines(keepends=True)
                return "".join(lines[-int(tail) :])
            return text
        return ""

    def container_child_pids(self) -> list[int]:
        if self.kind != "container" or not self.container_id:
            return []
        state = self._container_state()
        if state is None or not state.get("Running"):
            return []

        # Celery is launched directly as container PID 1; omit this exec probe.
        script = (
            "import os\n"
            "children = {}\n"
            "for entry in os.scandir('/proc'):\n"
            "    if not entry.name.isdigit():\n"
            "        continue\n"
            "    pid = int(entry.name)\n"
            "    if pid == os.getpid():\n"
            "        continue\n"
            "    try:\n"
            "        stat_path = os.path.join(entry.path, 'stat')\n"
            "        with open(stat_path, encoding='ascii') as stream:\n"
            "            stat = stream.read()\n"
            "        fields = stat.rsplit(')', 1)[1].split()\n"
            "        ppid = int(fields[1])\n"
            "    except (OSError, ValueError, IndexError):\n"
            "        continue\n"
            "    children.setdefault(ppid, []).append(pid)\n"
            "found = []\n"
            "stack = list(children.get(1, []))\n"
            "seen = set()\n"
            "while stack:\n"
            "    pid = stack.pop()\n"
            "    if pid in seen:\n"
            "        continue\n"
            "    seen.add(pid)\n"
            "    found.append(pid)\n"
            "    stack.extend(children.get(pid, []))\n"
            "print('\\n'.join(str(pid) for pid in sorted(found)))\n"
        )
        result = _run_docker(
            ["exec", self.container_id, "python", "-c", script],
            timeout=10.0,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"Unable to list child PIDs inside worker container "
                f"{self.name!r} (docker exec exit {result.returncode})."
            )
        pids: list[int] = []
        for line in (result.stdout or "").splitlines():
            token = line.strip()
            if not token:
                continue
            if not token.isdigit() or int(token) <= 1:
                raise RuntimeError(
                    f"Worker container {self.name!r} returned an invalid "
                    "child PID list."
                )
            pids.append(int(token))
        return sorted(set(pids))

    def child_pids(self) -> list[int]:
        if self.kind == "container":
            return self.container_child_pids()
        if self.kind != "process" or self.process is None:
            return []
        if os.name != "posix" or not Path("/proc").is_dir():
            return []
        parent_pid = int(self.process.pid)
        children: dict[int, list[int]] = {}
        try:
            entries = list(Path("/proc").iterdir())
        except Exception:
            return []
        for entry in entries:
            if not entry.name.isdigit():
                continue
            try:
                stat = (entry / "stat").read_text(encoding="utf-8", errors="replace")
                closing = stat.rfind(")")
                if closing < 0:
                    continue
                parts = stat[closing + 2 :].split()
                if len(parts) < 2:
                    continue
                ppid = int(parts[1])
                pid = int(entry.name)
            except Exception:
                continue
            children.setdefault(ppid, []).append(pid)
        found: list[int] = []
        stack = list(children.get(parent_pid, []))
        seen: set[int] = set()
        while stack:
            pid = stack.pop()
            if pid in seen:
                continue
            seen.add(pid)
            found.append(pid)
            stack.extend(children.get(pid, []))
        return sorted(found)

    def force_kill_child(self, pid: int) -> None:
        target = int(pid)
        container_id = self.container_id
        if self.kind == "container":
            if not container_id:
                raise RuntimeError(
                    "Cannot terminate a child without a tracked worker container ID."
                )
            if not self.is_running():
                raise RuntimeError(
                    f"Cannot terminate child PID {target}: worker container "
                    f"{self.name!r} is not running."
                )

        current_children = set(self.child_pids())
        if target not in current_children:
            raise RuntimeError(
                f"Refusing to force-kill PID {target}: it is not a tracked child "
                f"of worker {self.name!r}."
            )
        if self.kind == "container":
            signal_script = (
                "import os, signal, sys; "
                "os.kill(int(sys.argv[1]), signal.SIGKILL)"
            )
            result = _run_docker(
                [
                    "exec",
                    container_id,
                    "python",
                    "-c",
                    signal_script,
                    str(target),
                ],
                timeout=15.0,
            )
            if result.returncode != 0:
                raise RuntimeError(
                    f"Unable to force-kill tracked worker child PID {target} "
                    f"inside container {self.name!r} "
                    f"(docker exec exit {result.returncode})."
                )
            wait_for_condition(
                lambda: target not in self.child_pids(),
                timeout=15.0,
                interval=0.1,
                description=(
                    f"worker child PID {target} to disappear from container "
                    f"{self.name!r}"
                ),
                diagnostics=lambda: {
                    "container_running": self.is_running(),
                    "child_pids": self.child_pids(),
                },
            )
            if not self.is_running():
                raise RuntimeError(
                    f"Worker container {self.name!r} stopped after terminating "
                    f"child PID {target}; the worker parent must remain running."
                )
            return

        if os.name == "posix":
            os.kill(target, signal.SIGKILL)
        else:
            result = subprocess.run(
                ["taskkill", "/PID", str(target), "/F", "/T"],
                capture_output=True,
                text=True,
                timeout=15.0,
                check=False,
            )
            if result.returncode != 0 and self.is_running():
                raise RuntimeError(
                    f"Unable to force-kill worker child PID {target} "
                    f"(taskkill exit {result.returncode})."
                )

    def _remove_container(self) -> None:
        if self.kind != "container" or not self.container_id:
            return
        result = _run_docker(
            ["rm", "-f", self.container_id],
            timeout=20.0,
        )
        if result.returncode != 0 and self._container_state() is not None:
            raise RuntimeError(
                f"Unable to remove worker container {self.name!r} "
                f"(docker exit {result.returncode})."
            )

    def _stop_container(self) -> None:
        state = self._container_state()
        if state is None or not state.get("Running"):
            self._remove_container()
            if self.is_running():
                raise RuntimeError(
                    f"Worker container {self.name!r} is still running after stop."
                )
            return

        try:
            _run_docker(
                [
                    "stop",
                    "-t",
                    str(max(0, int(self.grace_seconds))),
                    self.container_id or self.name,
                ],
                timeout=self.grace_seconds + 15.0,
            )
        except Exception:
            pass

        try:
            wait_for_condition(
                lambda: not self.is_running(),
                timeout=min(self.timeout_seconds, self.grace_seconds + 10.0),
                interval=0.1,
                description=f"worker container {self.name!r} graceful stop",
            )
        except TimeoutError:
            _run_docker(
                ["kill", self.container_id or self.name],
                timeout=15.0,
            )
            try:
                wait_for_condition(
                    lambda: not self.is_running(),
                    timeout=self.timeout_seconds,
                    interval=0.1,
                    description=f"worker container {self.name!r} forced termination",
                )
            except TimeoutError as exc:
                raise RuntimeError(
                    f"Worker container {self.name!r} termination was not confirmed "
                    "after forced kill; refusing cleanup."
                ) from exc

        self._remove_container()
        if self.is_running():
            raise RuntimeError(
                f"Worker container {self.name!r} is still running after cleanup."
            )

    def _stop_process(self) -> None:
        process = self.process
        if process is None:
            return
        pgid = int(process.pid)
        if process.poll() is None:
            try:
                if os.name == "posix":
                    os.killpg(pgid, signal.SIGTERM)
                else:
                    process.terminate()
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=self.grace_seconds)
            except subprocess.TimeoutExpired:
                try:
                    if os.name == "posix":
                        os.killpg(pgid, signal.SIGKILL)
                    else:
                        process.kill()
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=self.timeout_seconds)
                except subprocess.TimeoutExpired as exc:
                    raise RuntimeError(
                        f"Worker process {self.name!r} did not terminate after "
                        "forced kill; refusing cleanup."
                    ) from exc

        if os.name == "posix":
            if _posix_process_group_exists(pgid):
                try:
                    wait_for_condition(
                        lambda: not _posix_process_group_exists(pgid),
                        timeout=min(5.0, self.timeout_seconds),
                        interval=0.05,
                        description=f"worker process group {pgid} termination",
                    )
                except TimeoutError:
                    try:
                        os.killpg(pgid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    try:
                        wait_for_condition(
                            lambda: not _posix_process_group_exists(pgid),
                            timeout=self.timeout_seconds,
                            interval=0.05,
                            description=f"worker process group {pgid} forced termination",
                        )
                    except TimeoutError as exc:
                        raise RuntimeError(
                            f"Worker process group for {self.name!r} termination "
                            "was not confirmed; refusing cleanup."
                        ) from exc

        if process.poll() is None:
            raise RuntimeError(
                f"Worker process {self.name!r} is still running after stop."
            )
        if self._log_file is not None and not self._log_file.closed:
            try:
                self._log_file.flush()
                self._log_file.close()
            except Exception:
                pass

    def stop(self) -> None:
        if self._stopped:
            return
        if self.kind == "container":
            self._stop_container()
        elif self.kind == "process":
            self._stop_process()
        else:
            raise RuntimeError(f"Unknown worker handle kind {self.kind!r}.")
        if self.is_running():
            raise RuntimeError(f"Worker {self.name!r} remains running after stop.")
        self._stopped = True


class WorkerLifecycle:
    """Owns worker handle tracking and strict graceful-then-forced teardown."""

    def __init__(
        self,
        *,
        config: IntegrationTestConfig,
        queue_name: str,
        temp_dir: Path,
    ) -> None:
        config.assert_isolated_queue_name(queue_name)
        self.config = config
        self.queue_name = queue_name
        self.temp_dir = temp_dir
        self._handles: list[WorkerHandle] = []
        self.termination_confirmed = True

    @property
    def handles(self) -> tuple[WorkerHandle, ...]:
        return tuple(self._handles)

    def start_container(
        self,
        *,
        image: str = DEFAULT_WORKER_IMAGE,
        extra_env: Optional[Mapping[str, str]] = None,
        command: Optional[Sequence[str]] = None,
        name: Optional[str] = None,
        network: str = "host",
        grace_seconds: float = 10.0,
        timeout_seconds: float = 30.0,
    ) -> WorkerHandle:
        if not sys.platform.startswith("linux"):
            _fail(
                "Worker container integration requires Linux host networking "
                "(docker run --network host) to reach loopback test service "
                "ports. Use start_process for local solo-pool runs."
            )
        env = self.config.build_worker_env(
            self.queue_name,
            extra=extra_env,
            for_container=True,
        )
        worker_command = list(command or DEFAULT_WORKER_COMMAND)
        container_name = name or f"jobsprint-wp3b-worker-{uuid.uuid4().hex[:12]}"
        docker_args: list[str] = [
            "run",
            "--detach",
            "--name",
            container_name,
            "--network",
            network,
        ]
        for key in sorted(env):
            docker_args.extend(["-e", f"{key}={env[key]}"])
        docker_args.extend([image, *worker_command])
        try:
            result = subprocess.run(
                ["docker", *docker_args],
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
        except FileNotFoundError as exc:
            raise RuntimeError(
                "Docker CLI is required for the worker container integration "
                "harness, but 'docker' was not found on PATH."
            ) from exc
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(
                f"Starting worker container {container_name!r} timed out."
            ) from exc
        if result.returncode != 0:
            raise RuntimeError(
                f"Failed to start worker container {container_name!r} from image "
                f"{image!r} (docker exit {result.returncode}); inspect Docker "
                "availability and the test image."
            )
        lines = [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]
        container_id = lines[-1] if lines else ""
        if not container_id:
            raise RuntimeError(
                f"Docker did not return a container ID for {container_name!r}."
            )
        handle = WorkerHandle(
            kind="container",
            name=container_name,
            grace_seconds=grace_seconds,
            timeout_seconds=timeout_seconds,
            container_id=container_id,
        )
        self._handles.append(handle)
        self.termination_confirmed = False
        try:
            wait_for_condition(
                lambda: handle.is_running(),
                timeout=min(10.0, timeout_seconds),
                interval=0.05,
                description=f"worker container {container_name!r} to be running",
            )
        except TimeoutError as exc:
            state = handle._container_state()
            exit_code = handle.exit_code()
            raise RuntimeError(
                f"Worker container {container_name!r} did not stay running during "
                f"startup (state={state.get('Status') if state else None!r}, "
                f"exit_code={exit_code!r}); call handle.logs() for sanitized logs."
            ) from exc
        return handle

    def start_scheduler_container(
        self,
        *,
        image: str = DEFAULT_WORKER_IMAGE,
        extra_env: Optional[Mapping[str, str]] = None,
        command: Optional[Sequence[str]] = None,
        name: Optional[str] = None,
        network: str = "host",
        grace_seconds: float = 10.0,
        timeout_seconds: float = 30.0,
    ) -> WorkerHandle:
        """Start the dedicated scheduler CLI as a tracked Linux container.

        Reuses the existing container handle, isolated environment, reverse
        registration teardown (scheduler registered before worker is stopped
        after it), and termination-confirmation semantics.
        """
        scheduler_command = list(command or DEFAULT_SCHEDULER_COMMAND)
        return self.start_container(
            image=image,
            extra_env=extra_env,
            command=scheduler_command,
            name=name or f"jobsprint-wp4-u2-scheduler-{uuid.uuid4().hex[:12]}",
            network=network,
            grace_seconds=grace_seconds,
            timeout_seconds=timeout_seconds,
        )

    def start_process(
        self,
        *,
        command: Optional[Sequence[str]] = None,
        extra_env: Optional[Mapping[str, str]] = None,
        cwd: Optional[Path] = None,
        name: Optional[str] = None,
        grace_seconds: float = 10.0,
        timeout_seconds: float = 30.0,
    ) -> WorkerHandle:
        env = self.config.build_worker_env(
            self.queue_name,
            extra=extra_env,
            for_container=False,
        )
        if command:
            worker_command = list(command)
        else:
            worker_command = [
                sys.executable,
                "-m",
                "celery",
                "-A",
                "tests.integration.worker_bootstrap:celery_app",
                "worker",
                "--loglevel=INFO",
            ]
            if sys.platform.startswith("win"):
                worker_command.append("--pool=solo")
        process_name = name or f"jobsprint-wp3b-worker-{uuid.uuid4().hex[:12]}"
        log_path = self.temp_dir / f"{process_name}.log"
        log_file = open(log_path, "w", encoding="utf-8")
        popen_kwargs: dict[str, Any] = {
            "cwd": str(cwd or self.config.backend_dir),
            "env": env,
            "stdout": log_file,
            "stderr": subprocess.STDOUT,
            "text": True,
        }
        if os.name == "posix":
            popen_kwargs["start_new_session"] = True
        try:
            process = subprocess.Popen(worker_command, **popen_kwargs)
        except Exception as exc:
            log_file.close()
            raise RuntimeError(
                f"Failed to start worker process {process_name!r}: "
                f"{type(exc).__name__}."
            ) from exc
        handle = WorkerHandle(
            kind="process",
            name=process_name,
            grace_seconds=grace_seconds,
            timeout_seconds=timeout_seconds,
            process=process,
            log_path=log_path,
            log_file=log_file,
        )
        self._handles.append(handle)
        self.termination_confirmed = False
        return handle

    def run_dispatch_cli(
        self,
        *,
        limit: int = 1,
        extra_env: Optional[Mapping[str, str]] = None,
        timeout: float = 120.0,
    ) -> subprocess.CompletedProcess:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")
        env = self.config.build_cli_env(
            self.queue_name,
            extra=extra_env,
            for_container=False,
        )
        return subprocess.run(
            [
                sys.executable,
                "-m",
                "app.cli.dispatch_sources",
                "--limit",
                str(limit),
            ],
            cwd=str(self.config.backend_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def stop_all(self) -> None:
        errors: list[str] = []
        for handle in reversed(self._handles):
            try:
                handle.stop()
            except BaseException as exc:
                errors.append(f"{handle.name}: {type(exc).__name__}: {exc}")
        for handle in self._handles:
            try:
                if handle.is_running():
                    errors.append(f"{handle.name}: still running after stop_all")
            except BaseException as exc:
                errors.append(
                    f"{handle.name}: termination check failed: {type(exc).__name__}"
                )
        if errors:
            self.termination_confirmed = False
            raise RuntimeError(
                "Worker termination was not confirmed; refusing DB/Redis cleanup: "
                + "; ".join(errors)
            )
        self.termination_confirmed = True

    def cleanup_temp_logs(self) -> None:
        try:
            if self.temp_dir.exists():
                for child in self.temp_dir.iterdir():
                    if child.is_file():
                        try:
                            child.unlink()
                        except Exception:
                            pass
                try:
                    self.temp_dir.rmdir()
                except Exception:
                    pass
        except Exception:
            pass


@pytest.fixture(scope="function")
def worker_lifecycle(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    integration_test_state: IntegrationTestState,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
) -> Iterator[WorkerLifecycle]:
    import tempfile

    del pg_alembic_integration_fixture, integration_redis_fixture
    temp_dir = Path(
        tempfile.mkdtemp(prefix="jobsprint-wp3b-worker-")
    )
    manager = WorkerLifecycle(
        config=integration_test_config,
        queue_name=integration_queue_name,
        temp_dir=temp_dir,
    )
    integration_test_state.worker_lifecycle = manager
    try:
        yield manager
    finally:
        try:
            manager.stop_all()
        finally:
            if manager.termination_confirmed:
                manager.cleanup_temp_logs()


__all__ = [
    "ACK_LOSS_SHORT_TTL_ENV",
    "IntegrationTestConfig",
    "PgAlembicIntegrationFixture",
    "RedisQueueHarness",
    "SourceRowLock",
    "WorkerHandle",
    "WorkerLifecycle",
    "wait_for_condition",
]
