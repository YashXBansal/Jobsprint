"""Phase 2.5.4 — distributed source-execution leases and fencing."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
import os
import secrets
import socket
from typing import Callable, Literal, Optional
import uuid

from sqlalchemy import DateTime, func, select, text, type_coerce, update
from sqlalchemy.exc import IntegrityError, OperationalError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.job import (
    DiscoveryRun,
    JobSource,
    SourceDispatchClaim,
    SourceExecutionLease,
)

MAX_WORKER_ID_LEN = 128


class SourceLeaseLostError(Exception):
    """Confirmed ownership/token/fencing/expiry mismatch."""

    def __init__(self, message: str = "Source lease lost.") -> None:
        super().__init__(message)


class SourceLeaseValidationError(Exception):
    """Ownership could not be confirmed (timeout or validation infra error)."""

    def __init__(self, message: str = "Source lease validation failed.") -> None:
        super().__init__(message)


class TerminalFailureReason(str, Enum):
    LEASE_LOST = "LeaseLost"
    HEARTBEAT_FAILED = "HeartbeatFailed"
    SOURCE_INACTIVE = "SourceInactive"
    SOURCE_CONFIGURATION_CHANGED = "SourceConfigurationChanged"
    VALIDATION_FAILED = "ValidationFailed"


@dataclass(frozen=True)
class LeaseGrant:
    source_id: uuid.UUID
    worker_id: str
    lease_token: str = field(repr=False)
    fencing_version: int
    lease_expires_at: datetime
    ats_provider: str
    api_region: str
    board_identifier: str
    company_name: str

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, LeaseGrant):
            return NotImplemented
        return (
            self.source_id == other.source_id
            and self.worker_id == other.worker_id
            and self.lease_token == other.lease_token
            and self.fencing_version == other.fencing_version
            and self.lease_expires_at == other.lease_expires_at
            and self.ats_provider == other.ats_provider
            and self.api_region == other.api_region
            and self.board_identifier == other.board_identifier
            and self.company_name == other.company_name
        )

    def __hash__(self) -> int:
        return hash((self.source_id, self.worker_id, self.fencing_version))


@dataclass(frozen=True)
class AcquireLeaseOutcome:
    status: Literal[
        "acquired", "already_leased", "source_inactive",
        "source_not_found", "acquisition_timeout", "acquisition_failed",
    ]
    grant: Optional[LeaseGrant] = None


@dataclass(frozen=True)
class RenewOutcome:
    status: Literal["renewed", "lease_lost"]
    grant: Optional[LeaseGrant] = None


@dataclass(frozen=True)
class ReleaseOutcome:
    status: Literal["released", "lease_lost", "release_failed"]
    error: Optional[str] = None


def _generate_worker_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"[:MAX_WORKER_ID_LEN]


def _validate_worker_id(worker_id: str) -> str:
    if not isinstance(worker_id, str):
        raise ValueError("worker_id must be a string.")
    cleaned = worker_id.strip()
    if not cleaned:
        raise ValueError("worker_id must be non-empty.")
    if len(cleaned) > MAX_WORKER_ID_LEN:
        raise ValueError(f"worker_id exceeds {MAX_WORKER_ID_LEN} characters.")
    return cleaned


def _pg_sqlstate(exc: BaseException) -> Optional[str]:
    orig = getattr(exc, "orig", None)
    for attr in ("pgcode", "sqlstate"):
        code = getattr(orig, attr, None)
        if isinstance(code, str):
            return code
    return None


def _is_timeout_error(exc: BaseException) -> bool:
    state = _pg_sqlstate(exc)
    msg = str(getattr(exc, "orig", exc)).lower()
    if state == "55P03":
        return True
    if state == "57014" and (
        "statement timeout" in msg or "canceling statement due to statement timeout" in msg
    ):
        return True
    if "lock timeout" in msg or "canceling statement due to lock timeout" in msg:
        return True
    return False


def _db_now_expr(session: Session):
    if session.bind.dialect.name == "postgresql":
        return func.clock_timestamp()
    return func.current_timestamp()


def _db_now_plus_ttl_expr(session: Session, ttl_seconds: int):
    if session.bind.dialect.name == "postgresql":
        # PostgreSQL make_interval(years, months, weeks, days, hours, minutes, seconds)
        # SQLAlchemy's generic func does not accept keyword arguments for the
        # unregistered make_interval function; use the seven positional args.
        return func.clock_timestamp() + func.make_interval(
            0, 0, 0, 0, 0, 0, float(ttl_seconds)
        )
    return type_coerce(func.datetime("now", f"+{int(ttl_seconds)} seconds"), DateTime)


def _identity_from_source(source: JobSource) -> tuple[str, str, str, str]:
    provider = (source.ats_provider or "").strip().lower()
    region = (source.api_region or "global").strip().lower()
    board = (source.board_identifier or "").strip()
    company = (source.company_name or "").strip()
    return provider, region, board, company


class SourceExecutionLeaseService:
    def __init__(
        self,
        session_factory: Callable[[], Session],
        *,
        worker_id: Optional[str] = None,
        lease_ttl_seconds: int = 300,
        renewal_statement_timeout_ms: int = 5000,
        renewal_lock_timeout_ms: int = 2000,
    ) -> None:
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be positive.")
        if renewal_statement_timeout_ms <= 0:
            raise ValueError("renewal_statement_timeout_ms must be positive.")
        if renewal_lock_timeout_ms <= 0:
            raise ValueError("renewal_lock_timeout_ms must be positive.")
        self._session_factory = session_factory
        self._worker_id = (
            _validate_worker_id(worker_id) if worker_id is not None else _generate_worker_id()
        )
        self._lease_ttl_seconds = lease_ttl_seconds
        self._renewal_statement_timeout_ms = renewal_statement_timeout_ms
        self._renewal_lock_timeout_ms = renewal_lock_timeout_ms

    @property
    def worker_id(self) -> str:
        return self._worker_id

    @property
    def lease_ttl_seconds(self) -> int:
        return self._lease_ttl_seconds

    @property
    def max_renewal_operation_seconds(self) -> float:
        return (
            float(settings.DB_POOL_TIMEOUT_SECONDS)
            + float(settings.DB_CONNECT_TIMEOUT_SECONDS)
            + (self._renewal_statement_timeout_ms / 1000.0)
        )

    @staticmethod
    def _apply_lease_timeouts(session: Session, statement_ms: int, lock_ms: int) -> None:
        if session.bind.dialect.name != "postgresql":
            return
        session.execute(text(f"SET LOCAL statement_timeout = '{int(statement_ms)}ms'"))
        session.execute(text(f"SET LOCAL lock_timeout = '{int(lock_ms)}ms'"))

    def _new_token(self) -> str:
        return secrets.token_urlsafe(32)

    # --- acquisition -----------------------------------------------------

    def acquire(self, source_id: uuid.UUID) -> AcquireLeaseOutcome:
        return self._acquire(source_id, manual=False)

    def acquire_manual(self, source_id: uuid.UUID) -> AcquireLeaseOutcome:
        """Atomically admit a manual run without racing dispatch or execution."""
        return self._acquire(source_id, manual=True)

    def _acquire(
        self, source_id: uuid.UUID, *, manual: bool
    ) -> AcquireLeaseOutcome:
        session = self._session_factory()
        try:
            with session.begin():
                try:
                    with session.begin_nested():
                        self._apply_lease_timeouts(
                            session,
                            self._renewal_statement_timeout_ms,
                            self._renewal_lock_timeout_ms,
                        )
                        source = session.execute(
                            select(JobSource)
                            .where(JobSource.id == source_id)
                            .with_for_update()
                        ).scalar_one_or_none()
                except OperationalError as exc:
                    if _is_timeout_error(exc):
                        return AcquireLeaseOutcome(status="acquisition_timeout")
                    return AcquireLeaseOutcome(status="acquisition_failed")
                if source is None:
                    return AcquireLeaseOutcome(status="source_not_found")
                if not source.is_active:
                    return AcquireLeaseOutcome(status="source_inactive")

                now_expr = _db_now_expr(session)
                db_now = session.execute(select(now_expr)).scalar_one()
                if manual:
                    try:
                        with session.begin_nested():
                            claim = session.execute(
                                select(SourceDispatchClaim)
                                .where(SourceDispatchClaim.source_id == source_id)
                                .with_for_update()
                            ).scalar_one_or_none()
                    except OperationalError as exc:
                        if _is_timeout_error(exc):
                            return AcquireLeaseOutcome(status="acquisition_timeout")
                        return AcquireLeaseOutcome(status="acquisition_failed")
                    if (
                        claim is not None
                        and claim.state == "active"
                        and claim.authorization_expires_at > db_now
                    ):
                        return AcquireLeaseOutcome(status="already_leased")

                try:
                    with session.begin_nested():
                        lease = session.execute(
                            select(SourceExecutionLease)
                            .where(SourceExecutionLease.source_id == source_id)
                            .with_for_update()
                        ).scalar_one_or_none()
                except OperationalError as exc:
                    if _is_timeout_error(exc):
                        return AcquireLeaseOutcome(status="acquisition_timeout")
                    return AcquireLeaseOutcome(status="acquisition_failed")

                if manual:
                    try:
                        with session.begin_nested():
                            running_run = session.execute(
                                select(DiscoveryRun.id)
                                .where(
                                    DiscoveryRun.source_id == source_id,
                                    DiscoveryRun.status == "running",
                                )
                                .with_for_update()
                            ).first()
                    except OperationalError as exc:
                        if _is_timeout_error(exc):
                            return AcquireLeaseOutcome(status="acquisition_timeout")
                        return AcquireLeaseOutcome(status="acquisition_failed")
                    if running_run is not None:
                        return AcquireLeaseOutcome(status="already_leased")

                provider, region, board, company = _identity_from_source(source)
                token = self._new_token()
                expiry_expr = _db_now_plus_ttl_expr(session, self._lease_ttl_seconds)

                if lease is None:
                    try:
                        with session.begin_nested():
                            new_lease = SourceExecutionLease(
                                source_id=source_id,
                                worker_id=self._worker_id,
                                lease_token=token,
                                lease_expires_at=expiry_expr,
                                heartbeat_at=now_expr,
                                fencing_version=1,
                            )
                            session.add(new_lease)
                            session.flush()
                    except OperationalError as exc:
                        if _is_timeout_error(exc):
                            return AcquireLeaseOutcome(status="acquisition_timeout")
                        return AcquireLeaseOutcome(status="acquisition_failed")
                    except IntegrityError:
                        return AcquireLeaseOutcome(status="acquisition_failed")
                    return AcquireLeaseOutcome(
                        status="acquired",
                        grant=LeaseGrant(
                            source_id=source_id,
                            worker_id=self._worker_id,
                            lease_token=token,
                            fencing_version=1,
                            lease_expires_at=new_lease.lease_expires_at,
                            ats_provider=provider,
                            api_region=region,
                            board_identifier=board,
                            company_name=company,
                        ),
                    )

                db_now = session.execute(select(now_expr)).scalar_one()
                expired = lease.lease_expires_at is None or lease.lease_expires_at <= db_now
                if lease.worker_id is None or expired:
                    new_fv = int(lease.fencing_version or 0) + 1
                    try:
                        with session.begin_nested():
                            stmt = (
                                update(SourceExecutionLease)
                                .where(SourceExecutionLease.source_id == source_id)
                                .values(
                                    worker_id=self._worker_id,
                                    lease_token=token,
                                    lease_expires_at=expiry_expr,
                                    heartbeat_at=now_expr,
                                    fencing_version=new_fv,
                                )
                                .returning(SourceExecutionLease.lease_expires_at)
                            )
                            row = session.execute(stmt).first()
                    except OperationalError as exc:
                        if _is_timeout_error(exc):
                            return AcquireLeaseOutcome(status="acquisition_timeout")
                        return AcquireLeaseOutcome(status="acquisition_failed")
                    if row is None:
                        return AcquireLeaseOutcome(status="acquisition_failed")
                    return AcquireLeaseOutcome(
                        status="acquired",
                        grant=LeaseGrant(
                            source_id=source_id,
                            worker_id=self._worker_id,
                            lease_token=token,
                            fencing_version=new_fv,
                            lease_expires_at=row[0],
                            ats_provider=provider,
                            api_region=region,
                            board_identifier=board,
                            company_name=company,
                        ),
                    )
                return AcquireLeaseOutcome(status="already_leased")
        except OperationalError as exc:
            if _is_timeout_error(exc):
                return AcquireLeaseOutcome(status="acquisition_timeout")
            return AcquireLeaseOutcome(status="acquisition_failed")
        except SQLAlchemyError:
            return AcquireLeaseOutcome(status="acquisition_failed")
        finally:
            session.close()

    # --- renewal (atomic) ------------------------------------------------

    def renew(self, grant: LeaseGrant) -> RenewOutcome:
        session = self._session_factory()
        try:
            with session.begin():
                self._apply_lease_timeouts(
                    session,
                    self._renewal_statement_timeout_ms,
                    self._renewal_lock_timeout_ms,
                )
                now_expr = _db_now_expr(session)
                expiry_expr = _db_now_plus_ttl_expr(session, self._lease_ttl_seconds)
                stmt = (
                    update(SourceExecutionLease)
                    .where(
                        SourceExecutionLease.source_id == grant.source_id,
                        SourceExecutionLease.worker_id == grant.worker_id,
                        SourceExecutionLease.lease_token == grant.lease_token,
                        SourceExecutionLease.fencing_version == grant.fencing_version,
                        SourceExecutionLease.lease_expires_at > now_expr,
                    )
                    .values(heartbeat_at=now_expr, lease_expires_at=expiry_expr)
                    .returning(SourceExecutionLease.lease_expires_at)
                )
                row = session.execute(stmt).first()
                if row is None:
                    return RenewOutcome(status="lease_lost")
                return RenewOutcome(
                    status="renewed",
                    grant=LeaseGrant(
                        source_id=grant.source_id,
                        worker_id=grant.worker_id,
                        lease_token=grant.lease_token,
                        fencing_version=grant.fencing_version,
                        lease_expires_at=row[0],
                        ats_provider=grant.ats_provider,
                        api_region=grant.api_region,
                        board_identifier=grant.board_identifier,
                        company_name=grant.company_name,
                    ),
                )
        finally:
            session.close()

    # --- release ---------------------------------------------------------

    def release(self, grant: LeaseGrant) -> ReleaseOutcome:
        session = self._session_factory()
        try:
            with session.begin():
                try:
                    with session.begin_nested():
                        self._apply_lease_timeouts(
                            session,
                            self._renewal_statement_timeout_ms,
                            self._renewal_lock_timeout_ms,
                        )
                        source = session.execute(
                            select(JobSource)
                            .where(JobSource.id == grant.source_id)
                            .with_for_update()
                        ).scalar_one_or_none()
                except OperationalError as exc:
                    if _is_timeout_error(exc):
                        return ReleaseOutcome(status="release_failed", error="ReleaseTimeout")
                    return ReleaseOutcome(status="release_failed", error="ReleaseFailed")
                if source is None:
                    return ReleaseOutcome(status="release_failed", error="SourceGone")
                stmt = (
                    update(SourceExecutionLease)
                    .where(
                        SourceExecutionLease.source_id == grant.source_id,
                        SourceExecutionLease.worker_id == grant.worker_id,
                        SourceExecutionLease.lease_token == grant.lease_token,
                        SourceExecutionLease.fencing_version == grant.fencing_version,
                    )
                    .values(
                        worker_id=None,
                        lease_token=None,
                        lease_expires_at=None,
                        heartbeat_at=None,
                    )
                    .returning(SourceExecutionLease.source_id)
                )
                row = session.execute(stmt).first()
                if row is None:
                    return ReleaseOutcome(status="lease_lost")
                return ReleaseOutcome(status="released")
        except OperationalError as exc:
            if _is_timeout_error(exc):
                return ReleaseOutcome(status="release_failed", error="ReleaseTimeout")
            return ReleaseOutcome(status="release_failed", error="ReleaseFailed")
        except SQLAlchemyError:
            return ReleaseOutcome(status="release_failed", error="ReleaseFailed")
        finally:
            session.close()

    # --- validation (two-savepoint protocol) -----------------------------

    def validate_grant(self, session: Session, grant: LeaseGrant) -> JobSource:
        """Validate lease ownership and return the locked, refreshed source row.

        This method validates lease ownership only: worker, token, fencing
        version, and expiry. Source activation and immutable source identity
        are business-domain checks performed by JobIngestionService.
        """
        if session.new or session.dirty or session.deleted:
            raise SourceLeaseValidationError(
                "Session has pending changes; refusing to autoflush during validation."
            )

        dialect = session.bind.dialect.name

        outer = None
        prior_stmt = None
        prior_lock = None
        try:
            outer = session.begin_nested()
        except Exception:
            raise SourceLeaseValidationError()
        try:
            if dialect == "postgresql":
                try:
                    prior_stmt = session.execute(
                        text("SELECT current_setting('statement_timeout')")
                    ).scalar_one()
                    prior_lock = session.execute(
                        text("SELECT current_setting('lock_timeout')")
                    ).scalar_one()
                    self._apply_lease_timeouts(
                        session,
                        self._renewal_statement_timeout_ms,
                        self._renewal_lock_timeout_ms,
                    )
                except SQLAlchemyError:
                    raise SourceLeaseValidationError()
            try:
                source = session.execute(
                    select(JobSource)
                    .where(JobSource.id == grant.source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
            except SQLAlchemyError:
                raise SourceLeaseValidationError()
            if source is None:
                raise SourceLeaseLostError()
            if dialect == "postgresql":
                try:
                    session.execute(text(f"SET LOCAL statement_timeout = '{prior_stmt}'"))
                    session.execute(text(f"SET LOCAL lock_timeout = '{prior_lock}'"))
                except SQLAlchemyError:
                    raise SourceLeaseValidationError()
            outer.commit()
        except (SourceLeaseLostError, SourceLeaseValidationError):
            try:
                outer.rollback()
            except Exception:
                pass
            raise
        except Exception:
            try:
                outer.rollback()
            except Exception:
                pass
            raise SourceLeaseValidationError()

        inner = None
        try:
            inner = session.begin_nested()
        except Exception:
            raise SourceLeaseValidationError()
        try:
            if dialect == "postgresql":
                try:
                    self._apply_lease_timeouts(
                        session,
                        self._renewal_statement_timeout_ms,
                        self._renewal_lock_timeout_ms,
                    )
                except SQLAlchemyError:
                    raise SourceLeaseValidationError()
            try:
                lease_row = session.execute(
                    select(
                        SourceExecutionLease.worker_id,
                        SourceExecutionLease.lease_token,
                        SourceExecutionLease.fencing_version,
                        SourceExecutionLease.lease_expires_at,
                    ).where(SourceExecutionLease.source_id == grant.source_id)
                ).first()
                db_now = session.execute(select(_db_now_expr(session))).scalar_one()
            except SQLAlchemyError:
                raise SourceLeaseValidationError()

            if lease_row is None:
                raise SourceLeaseLostError()
            worker_id, lease_token, fencing_version, lease_expires_at = lease_row
            if not (
                worker_id == grant.worker_id
                and lease_token == grant.lease_token
                and fencing_version == grant.fencing_version
            ):
                raise SourceLeaseLostError()

            if lease_expires_at is None or lease_expires_at <= db_now:
                try:
                    refreshed = session.execute(
                        select(
                            SourceExecutionLease.worker_id,
                            SourceExecutionLease.lease_token,
                            SourceExecutionLease.fencing_version,
                            SourceExecutionLease.lease_expires_at,
                        )
                        .where(SourceExecutionLease.source_id == grant.source_id)
                        .with_for_update()
                    ).first()
                    db_now = session.execute(select(_db_now_expr(session))).scalar_one()
                except SQLAlchemyError:
                    raise SourceLeaseValidationError()
                if refreshed is None:
                    raise SourceLeaseLostError()
                w2, t2, f2, exp2 = refreshed
                if not (
                    w2 == grant.worker_id
                    and t2 == grant.lease_token
                    and f2 == grant.fencing_version
                    and exp2 is not None
                    and exp2 > db_now
                ):
                    raise SourceLeaseLostError()
            inner.rollback()
        except (SourceLeaseLostError, SourceLeaseValidationError):
            try:
                inner.rollback()
            except Exception:
                pass
            raise
        except Exception:
            try:
                inner.rollback()
            except Exception:
                pass
            raise SourceLeaseValidationError()

        try:
            return session.execute(
                select(JobSource)
                .where(JobSource.id == grant.source_id)
                .execution_options(populate_existing=True)
            ).scalar_one()
        except SQLAlchemyError:
            raise SourceLeaseValidationError()
