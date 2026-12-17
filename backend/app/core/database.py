from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker, Session
from typing import Generator
from app.core.config import settings


def _pg_connect_args(drivername: str, connect_timeout_seconds: int) -> dict:
    """Driver-specific connect_args. Never imports optional DBAPI modules."""
    drv = (drivername or "").strip().lower()
    if drv == "postgresql+pg8000":
        return {"timeout": connect_timeout_seconds}
    if drv in ("postgresql+psycopg2", "postgresql+psycopg"):
        return {"connect_timeout": connect_timeout_seconds}
    if drv == "postgresql":
        return {"connect_timeout": connect_timeout_seconds}
    return {}


def _build_engine(database_url: str):
    url = make_url(database_url)
    drivername = (url.drivername or "").strip().lower()
    if drivername.startswith("sqlite"):
        # Preserve pool_pre_ping on the SQLite application-engine path.
        return create_engine(database_url, pool_pre_ping=True)
    connect_args = _pg_connect_args(drivername, settings.DB_CONNECT_TIMEOUT_SECONDS)
    return create_engine(
        database_url,
        pool_pre_ping=True,
        pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS,
        connect_args=connect_args,
        isolation_level="READ COMMITTED",
    )


engine = _build_engine(settings.DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def get_db() -> Generator[Session, None, None]:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
