import atexit
import os
import tempfile

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.engine import URL, make_url
from sqlalchemy.orm import sessionmaker

from app.main import app
from app.core.database import get_db, _pg_connect_args
from app.core.config import settings
from app.models import Base


# Keep the SQLite test database outside the repository's Docker
# bind-mounted directory. This avoids host-filesystem I/O issues.
_TEST_DATABASE_DIRECTORY = tempfile.TemporaryDirectory(
    prefix="jobsprint-tests-"
)

SQLALCHEMY_TEST_DATABASE_URL = URL.create(
    drivername="sqlite",
    database=os.path.join(
        _TEST_DATABASE_DIRECTORY.name,
        "test_jobsprint.db",
    ),
)

engine = create_engine(
    SQLALCHEMY_TEST_DATABASE_URL,
    connect_args={"check_same_thread": False},
)

# SQLite does not enforce foreign keys by default.
# Enable foreign-key enforcement for every new connection.
@event.listens_for(engine, "connect")
def enable_sqlite_foreign_keys(dbapi_connection, connection_record):
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute("PRAGMA foreign_keys=ON")
    finally:
        cursor.close()


TestingSessionLocal = sessionmaker(
    autocommit=False,
    autoflush=False,
    bind=engine,
)

def _cleanup_test_database() -> None:
    try:
        engine.dispose()
    finally:
        _TEST_DATABASE_DIRECTORY.cleanup()


atexit.register(_cleanup_test_database)

@pytest.fixture(scope="function")
def db_session():
    Base.metadata.create_all(bind=engine)

    db = TestingSessionLocal()
    try:
        yield db
    finally:
        db.close()
        Base.metadata.drop_all(bind=engine)


@pytest.fixture(scope="function")
def client(db_session, tmp_path):
    settings.LOCAL_STORAGE_PATH = str(tmp_path)

    def override_get_db():
        try:
            yield db_session
        finally:
            pass

    app.dependency_overrides[get_db] = override_get_db

    with TestClient(app) as c:
        yield c

    app.dependency_overrides.clear()


ALLOWED_SYNC_POSTGRES_DRIVERS = {
    "postgresql",
    "postgresql+psycopg",
    "postgresql+psycopg2",
    "postgresql+pg8000",
}


def _normalized_pg_identity(url_obj) -> tuple[str, int, str]:
    host = (url_obj.host or "localhost").strip().lower()
    port = int(url_obj.port or 5432)
    database = (url_obj.database or "").strip()
    return (host, port, database)


@pytest.fixture(scope="function")
def pg_test_session_factory():
    raw_url = os.getenv("JOBSPRINT_TEST_DATABASE_URL", "").strip()
    if not raw_url:
        pytest.skip(
            "PostgreSQL integration testing requires JOBSPRINT_TEST_DATABASE_URL."
        )

    try:
        parsed_test_url = make_url(raw_url)
    except Exception as exc:
        pytest.fail(f"Invalid JOBSPRINT_TEST_DATABASE_URL: {exc}")

    drivername = (parsed_test_url.drivername or "").strip().lower()
    if drivername not in ALLOWED_SYNC_POSTGRES_DRIVERS:
        pytest.fail(
            "JOBSPRINT_TEST_DATABASE_URL must use a synchronous PostgreSQL driver "
            f"({', '.join(sorted(ALLOWED_SYNC_POSTGRES_DRIVERS))}); got {parsed_test_url.drivername!r}."
        )

    test_db_name = (parsed_test_url.database or "").strip()
    if test_db_name != "jobsprint_test":
        pytest.fail(
            "JOBSPRINT_TEST_DATABASE_URL must target the exact database 'jobsprint_test' "
            f"(got {test_db_name!r})."
        )

    app_db_raw = getattr(settings, "DATABASE_URL", None)
    if app_db_raw is not None and str(app_db_raw).strip():
        try:
            parsed_app_url = make_url(str(app_db_raw).strip())
        except Exception as exc:
            pytest.fail(
                f"Failed to parse application settings.DATABASE_URL for safety check: {exc}"
            )

        if (parsed_app_url.drivername or "").lower().startswith("postgresql"):
            if _normalized_pg_identity(parsed_test_url) == _normalized_pg_identity(parsed_app_url):
                pytest.fail(
                    "JOBSPRINT_TEST_DATABASE_URL must not target the same PostgreSQL "
                    "(host, port, database) as settings.DATABASE_URL."
                )

        pg_engine = create_engine(
            parsed_test_url,
            pool_pre_ping=True,
            pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS,
            connect_args=_pg_connect_args(
                parsed_test_url.drivername, settings.DB_CONNECT_TIMEOUT_SECONDS
            ),
            isolation_level="READ COMMITTED",
        )
    try:
        Base.metadata.drop_all(bind=pg_engine)
        Base.metadata.create_all(bind=pg_engine)
    except Exception:
        pg_engine.dispose()
        raise

    pg_session_local = sessionmaker(
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        bind=pg_engine,
        future=True,
    )
    try:
        yield pg_session_local
    finally:
        try:
            Base.metadata.drop_all(bind=pg_engine)
        finally:
            pg_engine.dispose()
