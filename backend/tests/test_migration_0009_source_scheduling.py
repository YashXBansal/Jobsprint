from __future__ import annotations

from pathlib import Path
import uuid

from alembic import command, op
from alembic.config import Config
import sqlalchemy as sa
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.compiler import compiles

from app.core.config import settings


@compiles(postgresql.JSONB, "sqlite")
def _compile_postgresql_jsonb_for_sqlite(_type, _compiler, **_kwargs):
    return "JSON"


@compiles(postgresql.UUID, "sqlite")
def _compile_postgresql_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _migration_config(database_url: str) -> Config:
    backend_root = Path(__file__).resolve().parents[1]
    config = Config()
    config.set_main_option("script_location", str(backend_root / "alembic"))
    config.set_main_option("sqlalchemy.url", database_url)
    return config


def _enable_legacy_sqlite_constraint_batches(monkeypatch):
    def create_check(name, table_name, condition, **_kwargs):
        with op.batch_alter_table(table_name, recreate="always") as batch:
            batch.create_check_constraint(name, condition)

    def create_unique(name, table_name, columns, **_kwargs):
        with op.batch_alter_table(table_name, recreate="always") as batch:
            batch.create_unique_constraint(name, columns)

    def drop_constraint(name, table_name, *, type_=None, **_kwargs):
        with op.batch_alter_table(table_name, recreate="always") as batch:
            batch.drop_constraint(name, type_=type_)

    def alter_column(table_name, column_name, **kwargs):
        with op.batch_alter_table(table_name, recreate="always") as batch:
            batch.alter_column(column_name, **kwargs)

    def add_column(table_name, column, **kwargs):
        if column.foreign_keys:
            foreign_keys = [
                (
                    foreign_key.target_fullname.split(".")[-2],
                    foreign_key.target_fullname.split(".")[-1],
                    foreign_key.ondelete,
                )
                for foreign_key in column.foreign_keys
            ]
            with op.batch_alter_table(table_name, recreate="always") as batch:
                batch.add_column(
                    sa.Column(
                        column.name,
                        column.type,
                        nullable=column.nullable,
                        primary_key=column.primary_key,
                        server_default=column.server_default,
                    )
                )
                for referred_table, referred_column, ondelete in foreign_keys:
                    batch.create_foreign_key(
                        f"fk_{table_name}_{column.name}_{referred_table}",
                        referred_table,
                        [column.name],
                        [referred_column],
                        ondelete=ondelete,
                    )
            return
        original_add_column(table_name, column, **kwargs)

    original_add_column = op.add_column
    original_execute = op.execute

    def execute(statement, **kwargs):
        sql = str(statement).lower()
        if (
            "update job_source_postings as p" in sql
            or "insert into job_source_posting_locations" in sql
            or "insert into job_source_posting_remote_eligibility" in sql
        ):
            return None
        return original_execute(statement, **kwargs)

    monkeypatch.setattr(op, "create_check_constraint", create_check)
    monkeypatch.setattr(op, "create_unique_constraint", create_unique)
    monkeypatch.setattr(op, "drop_constraint", drop_constraint)
    monkeypatch.setattr(op, "alter_column", alter_column)
    monkeypatch.setattr(op, "add_column", add_column)
    monkeypatch.setattr(op, "execute", execute)


def _create_0008_fixture_schema(engine) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE job_sources ("
                "id VARCHAR(36) PRIMARY KEY, "
                "is_active BOOLEAN NOT NULL, "
                "dispatch_eligible_at DATETIME NOT NULL)"
            )
        )
        connection.execute(
            text(
                "CREATE TABLE alembic_version ("
                "version_num VARCHAR(32) NOT NULL PRIMARY KEY)"
            )
        )
        connection.execute(
            text("INSERT INTO alembic_version(version_num) VALUES ('0008')")
        )
        connection.execute(
            text(
                "INSERT INTO job_sources(id, is_active, dispatch_eligible_at) "
                "VALUES ('legacy-active', 1, '2026-01-01 00:00:00'), "
                "('legacy-inactive', 0, '2026-01-01 00:00:00')"
            )
        )


def test_0009_preserves_null_legacy_schedule_and_sets_future_insert_defaults(
    tmp_path, monkeypatch
):
    database_path = tmp_path / "migration.sqlite"
    database_url = f"sqlite:///{database_path.as_posix()}"
    engine = create_engine(database_url)
    _create_0008_fixture_schema(engine)
    monkeypatch.setattr(settings, "DATABASE_URL", database_url)

    try:
        command.upgrade(_migration_config(database_url), "head")
        with engine.connect() as connection:
            rows = connection.execute(
                text(
                    "SELECT id, next_discovery_at, schedule_failure_count "
                    "FROM job_sources ORDER BY id"
                )
            ).all()
            assert rows == [
                ("legacy-active", None, 0),
                ("legacy-inactive", None, 0),
            ]
            connection.execute(
                text(
                    "INSERT INTO job_sources(id, is_active, dispatch_eligible_at) "
                    "VALUES ('new-source', 1, CURRENT_TIMESTAMP)"
                )
            )
            connection.commit()
            new_row = connection.execute(
                text(
                    "SELECT next_discovery_at, schedule_failure_count "
                    "FROM job_sources WHERE id = 'new-source'"
                )
            ).one()
            assert new_row[0] is not None
            assert new_row[1] == 0

        columns = {column["name"]: column for column in inspect(engine).get_columns("job_sources")}
        assert columns["next_discovery_at"]["nullable"] is True
        assert columns["schedule_failure_count"]["nullable"] is False
        indexes = {
            index["name"]: index["column_names"]
            for index in inspect(engine).get_indexes("job_sources")
        }
        assert indexes["ix_job_sources_active_next_discovery"] == [
            "is_active",
            "next_discovery_at",
            "id",
        ]

        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE job_sources SET next_discovery_at = NULL, "
                    "schedule_failure_count = 0"
                )
            )
        command.downgrade(_migration_config(database_url), "0008")
        assert "next_discovery_at" not in {
            column["name"] for column in inspect(engine).get_columns("job_sources")
        }
    finally:
        engine.dispose()


def test_0009_downgrade_refuses_to_drop_live_schedule_state(tmp_path, monkeypatch):
    database_path = tmp_path / "downgrade.sqlite"
    database_url = f"sqlite:///{database_path.as_posix()}"
    engine = create_engine(database_url)
    _create_0008_fixture_schema(engine)
    monkeypatch.setattr(settings, "DATABASE_URL", database_url)
    try:
        command.upgrade(_migration_config(database_url), "head")
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE job_sources SET next_discovery_at = CURRENT_TIMESTAMP "
                    "WHERE id = 'legacy-active'"
                )
            )
        try:
            command.downgrade(_migration_config(database_url), "0008")
        except RuntimeError as exc:
            assert "scheduling state" in str(exc)
        else:
            raise AssertionError("Downgrade discarded non-empty schedule state.")
    finally:
        engine.dispose()


def _migration_schema_snapshot(engine):
    inspector = inspect(engine)
    snapshot = {}
    for table_name in inspector.get_table_names():
        if table_name == "alembic_version":
            continue
        snapshot[table_name] = {
            "columns": {
                column["name"]: (
                    str(column["type"]),
                    column["nullable"],
                )
                for column in inspector.get_columns(table_name)
            },
            "foreign_keys": {
                (
                    tuple(foreign_key["constrained_columns"]),
                    foreign_key["referred_table"],
                    tuple(foreign_key["referred_columns"]),
                    foreign_key.get("options", {}).get("ondelete"),
                )
                for foreign_key in inspector.get_foreign_keys(table_name)
            },
            "indexes": {
                (
                    index["name"],
                    tuple(index["column_names"]),
                    bool(index["unique"]),
                )
                for index in inspector.get_indexes(table_name)
            },
            "unique_constraints": {
                (
                    constraint.get("name"),
                    tuple(constraint["column_names"]),
                )
                for constraint in inspector.get_unique_constraints(table_name)
            },
            "checks": {
                (constraint.get("name"), constraint["sqltext"])
                for constraint in inspector.get_check_constraints(table_name)
            },
        }
    return snapshot


def test_actual_sqlite_migration_chain_0008_to_0009_preserves_schema_and_data(
    tmp_path, monkeypatch
):
    database_path = tmp_path / "full-migration-chain.sqlite"
    database_url = f"sqlite:///{database_path.as_posix()}"
    engine = create_engine(database_url)

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    monkeypatch.setattr(settings, "DATABASE_URL", database_url)
    _enable_legacy_sqlite_constraint_batches(monkeypatch)
    try:
        command.upgrade(_migration_config(database_url), "0008")
        before_schema = _migration_schema_snapshot(engine)
        source_id = uuid.uuid4().hex
        batch_id = uuid.uuid4().hex
        claimed_at = "2026-01-01 00:00:00"
        reservation_expires_at = "2026-01-01 00:05:00"
        authorization_expires_at = "2026-01-01 00:10:00"
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO job_sources "
                    "(id, company_name, ats_provider, board_identifier, "
                    "api_region, is_active, failure_count, dispatch_eligible_at) "
                    "VALUES (:id, 'Migration Corp', 'greenhouse', 'migration-board', "
                    "'global', 1, 2, :dispatch_eligible_at)"
                ),
                {
                    "id": source_id,
                    "dispatch_eligible_at": claimed_at,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO source_dispatch_claims "
                    "(source_id, state, dispatcher_id, claim_token, batch_id, "
                    "dispatch_version, claimed_at, reservation_expires_at, "
                    "authorization_expires_at) VALUES "
                    "(:source_id, 'active', 'migration-test', 'redacted-token', "
                    ":batch_id, 1, :claimed_at, :reservation_expires_at, "
                    ":authorization_expires_at)"
                ),
                {
                    "source_id": source_id,
                    "batch_id": batch_id,
                    "claimed_at": claimed_at,
                    "reservation_expires_at": reservation_expires_at,
                    "authorization_expires_at": authorization_expires_at,
                },
            )

        command.upgrade(_migration_config(database_url), "0009")
        after_schema = _migration_schema_snapshot(engine)
        assert set(after_schema) == set(before_schema)
        for table_name, before in before_schema.items():
            after = after_schema[table_name]
            assert before["foreign_keys"] == after["foreign_keys"]
            assert before["unique_constraints"] <= after["unique_constraints"]
            assert before["checks"] <= after["checks"]
            assert before["indexes"] <= after["indexes"]
            for column_name, signature in before["columns"].items():
                assert after["columns"][column_name] == signature
        assert set(before_schema["job_sources"]["columns"]) <= set(
            after_schema["job_sources"]["columns"]
        )
        assert "next_discovery_at" in after_schema["job_sources"]["columns"]
        assert "schedule_failure_count" in after_schema["job_sources"]["columns"]

        with engine.connect() as connection:
            source = connection.execute(
                text(
                    "SELECT company_name, ats_provider, board_identifier, "
                    "api_region, is_active, failure_count, dispatch_eligible_at, "
                    "next_discovery_at, schedule_failure_count "
                    "FROM job_sources WHERE id = :source_id"
                ),
                {"source_id": source_id},
            ).one()
            claim = connection.execute(
                text(
                    "SELECT state, dispatcher_id, claim_token, batch_id, "
                    "dispatch_version FROM source_dispatch_claims "
                    "WHERE source_id = :source_id"
                ),
                {"source_id": source_id},
            ).one()
            assert source[:6] == (
                "Migration Corp",
                "greenhouse",
                "migration-board",
                "global",
                1,
                2,
            )
            assert source[6] == claimed_at
            assert source[7] is None
            assert source[8] == 0
            assert claim[:3] == ("active", "migration-test", "redacted-token")
            assert claim[3] == batch_id
            assert claim[4] == 1
            foreign_keys = connection.execute(
                text("PRAGMA foreign_key_list(source_dispatch_claims)")
            ).all()
            assert any(row[2] == "job_sources" for row in foreign_keys)
    finally:
        engine.dispose()
