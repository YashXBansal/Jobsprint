"""PostgreSQL session-level advisory lock for the discovery scheduler singleton.

The lock key is a fixed signed 64-bit integer derived deterministically from the
stable name ``jobsprint:discovery-scheduler:advisory-lock:v1`` (SHA-256 first
eight bytes, big-endian). It never uses Python's randomized ``hash()``.

The lock-owning physical connection is created on a private ``NullPool``
engine so SQLAlchemy never returns it to the application pool while the lock is
held. After ownership is lost, the manager never reconnects or re-acquires the
lock on the same instance; a fresh process must establish ownership.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import hashlib
import logging
import threading
from typing import Optional

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

logger = logging.getLogger(__name__)

SCHEDULER_ADVISORY_LOCK_NAME = "jobsprint:discovery-scheduler:advisory-lock:v1"
SCHEDULER_ADVISORY_LOCK_KEY = int.from_bytes(
    hashlib.sha256(SCHEDULER_ADVISORY_LOCK_NAME.encode("utf-8")).digest()[:8],
    "big",
    signed=True,
)

# Dedicated advisory-lock connection bounds (libpq/psycopg2).
#
# - connect_timeout bounds only initial connection establishment (default 10s).
# - keepalives enabled with idle=5s, interval=2s, count=3: an idle peer failure
#   is probed after 5s and declared dead after at most 5 + 3*2 = 11s.
# - tcp_user_timeout=5000ms asks the OS TCP stack (where supported, e.g. Linux)
#   to close the connection after 5s of unacknowledged transmitted data. A
#   health-check query sent into a blackholed connection is therefore bounded
#   to roughly the next health-check tick (default 5s) plus 5s.
# - statement_timeout=5000ms and lock_timeout=2000ms bound server-side
#   execution of health-check statements when the server is reachable.
#
# libpq documents keepalives_count and tcp_user_timeout as unsupported/ignored
# on some platforms (notably Windows). On those platforms these parameters are
# applied where supported but do not provide a strict bound for unacknowledged
# data; this is a driver/OS limitation, not a silent guarantee.
SCHEDULER_LOCK_KEEPALIVES = 1
SCHEDULER_LOCK_KEEPALIVES_IDLE_SECONDS = 5
SCHEDULER_LOCK_KEEPALIVES_INTERVAL_SECONDS = 2
SCHEDULER_LOCK_KEEPALIVES_COUNT = 3
SCHEDULER_LOCK_TCP_USER_TIMEOUT_MS = 5_000
SCHEDULER_LOCK_STATEMENT_TIMEOUT_MS = 5_000
SCHEDULER_LOCK_LOCK_TIMEOUT_MS = 2_000
SCHEDULER_LOCK_HEALTH_QUERY_TIMEOUT_OPTIONS = (
    f"-c statement_timeout={SCHEDULER_LOCK_STATEMENT_TIMEOUT_MS}"
    f" -c lock_timeout={SCHEDULER_LOCK_LOCK_TIMEOUT_MS}"
)


class SchedulerLockError(Exception):
    """Sanitized lock infrastructure/configuration failure."""


class SchedulerLockState(str, Enum):
    NOT_HELD = "not_held"
    HELD = "held"
    LOST = "lost"
    RELEASED = "released"
    ABANDONED = "abandoned"


def _pg_connect_args(drivername: str, connect_timeout_seconds: int) -> dict:
    drv = (drivername or "").strip().lower()
    if drv == "postgresql+pg8000":
        # pg8000 uses its own ``timeout`` keyword; libpq keepalive/timeout
        # parameters do not apply to that driver.
        return {"timeout": connect_timeout_seconds}
    if drv in ("postgresql+psycopg2", "postgresql+psycopg", "postgresql"):
        return {
            "connect_timeout": connect_timeout_seconds,
            "keepalives": SCHEDULER_LOCK_KEEPALIVES,
            "keepalives_idle": SCHEDULER_LOCK_KEEPALIVES_IDLE_SECONDS,
            "keepalives_interval": SCHEDULER_LOCK_KEEPALIVES_INTERVAL_SECONDS,
            "keepalives_count": SCHEDULER_LOCK_KEEPALIVES_COUNT,
            "tcp_user_timeout": SCHEDULER_LOCK_TCP_USER_TIMEOUT_MS,
            "options": SCHEDULER_LOCK_HEALTH_QUERY_TIMEOUT_OPTIONS,
        }
    return {}


@dataclass
class SchedulerAdvisoryLock:
    """Owns at most one dedicated PostgreSQL session advisory lock."""

    database_url: str
    key: int = SCHEDULER_ADVISORY_LOCK_KEY
    connect_timeout_seconds: int = 10
    state: SchedulerLockState = SchedulerLockState.NOT_HELD
    _io_lock: threading.RLock = field(
        default_factory=threading.RLock, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if not isinstance(self.database_url, str) or not self.database_url.strip():
            raise SchedulerLockError("Invalid scheduler database configuration.")
        try:
            url = make_url(self.database_url)
        except Exception as exc:  # pragma: no cover - defensive
            raise SchedulerLockError("Invalid scheduler database URL.") from exc
        if not (url.drivername or "").strip().lower().startswith("postgresql"):
            raise SchedulerLockError(
                "Scheduler advisory locking requires PostgreSQL."
            )
        if type(self.key) is not int:
            raise SchedulerLockError("Scheduler advisory lock key must be an integer.")
        if (
            isinstance(self.connect_timeout_seconds, bool)
            or type(self.connect_timeout_seconds) is not int
            or self.connect_timeout_seconds <= 0
        ):
            raise SchedulerLockError(
                "Scheduler lock connect timeout must be a positive integer."
            )
        self._url = url
        self._engine = None
        self._connection = None
        self._backend_pid: Optional[int] = None

    @property
    def is_held(self) -> bool:
        return self.state is SchedulerLockState.HELD and self._connection is not None

    @property
    def backend_pid(self) -> Optional[int]:
        return self._backend_pid if self.state is SchedulerLockState.HELD else None

    def _create_engine(self):
        drivername = (self._url.drivername or "").strip().lower()
        return create_engine(
            self._url,
            poolclass=NullPool,
            isolation_level="AUTOCOMMIT",
            pool_pre_ping=False,
            connect_args=_pg_connect_args(
                drivername, self.connect_timeout_seconds
            ),
        )

    def _close_transport(self) -> None:
        connection, engine = self._connection, self._engine
        self._connection = None
        self._engine = None
        self._backend_pid = None
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        if engine is not None:
            try:
                engine.dispose()
            except Exception:
                pass

    def _mark_lost(self) -> None:
        self.state = SchedulerLockState.LOST
        self._close_transport()

    def acquire(self) -> bool:
        """Attempt to acquire the singleton lock once on a dedicated connection.

        Returns ``True`` only when this instance now owns the session lock.
        Returns ``False`` when another session already owns it. Any connection
        or configuration failure raises a sanitized ``SchedulerLockError``.
        """
        with self._io_lock:
            if self.state is not SchedulerLockState.NOT_HELD:
                raise SchedulerLockError(
                    "Scheduler lock manager cannot acquire more than once."
                )
            engine = None
            connection = None
            try:
                engine = self._create_engine()
                connection = engine.connect()
                acquired = connection.execute(
                    text("SELECT pg_try_advisory_lock(:key)"),
                    {"key": self.key},
                ).scalar_one()
                if not bool(acquired):
                    try:
                        connection.close()
                    finally:
                        engine.dispose()
                    return False
                pid = connection.execute(
                    text("SELECT pg_backend_pid()")
                ).scalar_one()
                if type(pid) is not int or pid <= 0:
                    raise SchedulerLockError(
                        "Scheduler lock connection did not report a backend PID."
                    )
                self._engine = engine
                self._connection = connection
                self._backend_pid = pid
                self.state = SchedulerLockState.HELD
                return True
            except SchedulerLockError:
                if connection is not None:
                    try:
                        connection.close()
                    except Exception:
                        pass
                if engine is not None:
                    try:
                        engine.dispose()
                    except Exception:
                        pass
                raise
            except Exception as exc:
                if connection is not None:
                    try:
                        connection.close()
                    except Exception:
                        pass
                if engine is not None:
                    try:
                        engine.dispose()
                    except Exception:
                        pass
                raise SchedulerLockError(
                    "Scheduler lock acquisition failed."
                ) from exc

    def verify_alive(self) -> bool:
        """Verify the lock-owning physical connection still responds.

        A failed check transitions this instance permanently to ``LOST``.
        It never reconnects or re-acquires the lock.
        """
        with self._io_lock:
            if self.state is not SchedulerLockState.HELD or self._connection is None:
                return False
            try:
                pid = self._connection.execute(
                    text("SELECT pg_backend_pid()")
                ).scalar_one()
                self._connection.execute(text("SELECT 1"))
                if type(pid) is not int or pid != self._backend_pid:
                    self._mark_lost()
                    return False
                return True
            except Exception:
                self._mark_lost()
                return False

    def release(self) -> bool:
        """Release the lock through the owning session and close it.

        Returns ``True`` only when PostgreSQL confirms this session released the
        advisory lock. If ownership was already lost, this returns ``False``
        and never reconnects.
        """
        with self._io_lock:
            if self.state is SchedulerLockState.NOT_HELD:
                return False
            if self.state is SchedulerLockState.LOST:
                self._close_transport()
                return False
            if self.state is SchedulerLockState.RELEASED:
                return False
            if self.state is SchedulerLockState.ABANDONED:
                return False
            if self.state is not SchedulerLockState.HELD or self._connection is None:
                return False
            try:
                released = self._connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": self.key},
                ).scalar_one()
                if not bool(released):
                    self._mark_lost()
                    return False
                self._close_transport()
                self.state = SchedulerLockState.RELEASED
                return True
            except Exception:
                self._mark_lost()
                return False

    def abandon(self) -> None:
        """Fail closed: stop using the lock without explicitly unlocking it.

        Used when shutdown cannot safely complete. The dedicated connection is
        deliberately left un-unlocked; process termination closes the socket
        and PostgreSQL then releases the session lock. No reconnect occurs.
        """
        with self._io_lock:
            if self.state is SchedulerLockState.HELD:
                self.state = SchedulerLockState.ABANDONED

    def force_close(self) -> None:
        """Test/operator cleanup helper; does not issue an unlock statement."""
        with self._io_lock:
            if self.state is SchedulerLockState.HELD:
                self.state = SchedulerLockState.ABANDONED
            self._close_transport()

    def mark_lost(self) -> None:
        """Explicitly record ownership loss and close the dead transport."""
        with self._io_lock:
            if self.state is SchedulerLockState.HELD:
                self._mark_lost()


__all__ = [
    "SCHEDULER_ADVISORY_LOCK_KEY",
    "SCHEDULER_ADVISORY_LOCK_NAME",
    "SchedulerAdvisoryLock",
    "SchedulerLockError",
    "SchedulerLockState",
]
