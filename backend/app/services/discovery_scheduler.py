"""Dedicated discovery scheduler runtime and provider-level dispatch admission.

The scheduler is a separate process that coordinates two existing bounded
operations:

1. Provider-scoped due-source dispatch through the existing
   ``SourceDispatchService`` claim/publish protocol.
2. Bounded stale ``DiscoveryRun`` reconciliation through the existing
   ``DiscoveryRunReconciliationService``.

Singleton ownership is provided by ``SchedulerAdvisoryLock`` on a dedicated
PostgreSQL session. Automated dispatch admission is paced per provider using a
process-local monotonic clock with a deliberate cold start after restart.
PostgreSQL remains the source of truth for outstanding work and due
eligibility.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
import logging
import math
from pathlib import Path
import threading
import time
from typing import Any, Callable, Mapping, Optional, Sequence

from sqlalchemy import and_, func, select, text
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import settings
from app.models.job import (
    DiscoveryRun,
    JobSource,
    SourceDispatchClaim,
    SourceExecutionLease,
)
from app.services.scheduler_lock import (
    SchedulerAdvisoryLock,
    SchedulerLockError,
    SchedulerLockState,
)
from app.services.source_eligibility import (
    normalize_provider_filter,
    sql_provider_predicate,
    sql_trimmed_whitespace_expression,
)


logger = logging.getLogger(__name__)

SUPPORTED_PROVIDERS: tuple[str, ...] = ("greenhouse", "lever", "ashby")
DEVELOPMENT_DEFAULT_PROVIDER_ADMISSION_INTERVALS: dict[str, float] = {
    "greenhouse": 60.0,
    "lever": 60.0,
    "ashby": 60.0,
}
SCHEDULER_PROVIDER_DISPATCH_LIMIT = 1
_MAX_RECONCILIATION_BATCH_LIMIT = 500


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _validate_positive_seconds(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a positive finite number.")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0:
        raise ValueError(f"{name} must be a positive finite number.")
    return numeric


def _validate_batch_limit(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("reconciliation_batch_limit must be a positive integer.")
    if not 1 <= value <= _MAX_RECONCILIATION_BATCH_LIMIT:
        raise ValueError(
            "reconciliation_batch_limit must be between 1 and "
            f"{_MAX_RECONCILIATION_BATCH_LIMIT}."
        )
    return int(value)


@dataclass(frozen=True)
class SchedulerConfig:
    tick_interval_seconds: float
    reconciliation_interval_seconds: float
    reconciliation_batch_limit: int
    reconciliation_stale_seconds: float
    lock_health_check_interval_seconds: float
    shutdown_timeout_seconds: float
    provider_admission_intervals: Mapping[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "tick_interval_seconds",
            _validate_positive_seconds(
                "tick_interval_seconds", self.tick_interval_seconds
            ),
        )
        object.__setattr__(
            self,
            "reconciliation_interval_seconds",
            _validate_positive_seconds(
                "reconciliation_interval_seconds",
                self.reconciliation_interval_seconds,
            ),
        )
        object.__setattr__(
            self,
            "reconciliation_batch_limit",
            _validate_batch_limit(self.reconciliation_batch_limit),
        )
        object.__setattr__(
            self,
            "reconciliation_stale_seconds",
            _validate_positive_seconds(
                "reconciliation_stale_seconds",
                self.reconciliation_stale_seconds,
            ),
        )
        object.__setattr__(
            self,
            "lock_health_check_interval_seconds",
            _validate_positive_seconds(
                "lock_health_check_interval_seconds",
                self.lock_health_check_interval_seconds,
            ),
        )
        object.__setattr__(
            self,
            "shutdown_timeout_seconds",
            _validate_positive_seconds(
                "shutdown_timeout_seconds", self.shutdown_timeout_seconds
            ),
        )
        intervals = self.provider_admission_intervals
        if not isinstance(intervals, Mapping):
            raise ValueError("provider_admission_intervals must be a mapping.")
        normalized: dict[str, float] = {}
        for provider, interval in intervals.items():
            if not isinstance(provider, str):
                raise ValueError("Provider admission interval keys must be strings.")
            key = provider.strip().lower()
            if key not in SUPPORTED_PROVIDERS:
                raise ValueError(
                    f"Unsupported provider admission interval key: {key!r}."
                )
            if key in normalized:
                raise ValueError("Duplicate provider admission interval key.")
            normalized[key] = _validate_positive_seconds(
                f"provider admission interval for {key}", interval
            )
        if tuple(sorted(normalized)) != tuple(sorted(SUPPORTED_PROVIDERS)):
            missing = sorted(set(SUPPORTED_PROVIDERS) - set(normalized))
            raise ValueError(
                "Provider admission intervals are required for every supported "
                f"provider; missing: {', '.join(missing)}."
            )
        object.__setattr__(self, "provider_admission_intervals", normalized)

    @classmethod
    def from_settings(cls) -> "SchedulerConfig":
        configured_provider_intervals: dict[str, Optional[float]] = {
            "greenhouse": settings.DISCOVERY_SCHEDULER_GREENHOUSE_ADMISSION_INTERVAL_SECONDS,
            "lever": settings.DISCOVERY_SCHEDULER_LEVER_ADMISSION_INTERVAL_SECONDS,
            "ashby": settings.DISCOVERY_SCHEDULER_ASHBY_ADMISSION_INTERVAL_SECONDS,
        }
        is_production = str(settings.APP_ENV or "").strip().lower() == "production"
        resolved_provider_intervals: dict[str, float] = {}
        for provider in SUPPORTED_PROVIDERS:
            raw = configured_provider_intervals.get(provider)
            if raw is None:
                if is_production:
                    raise ValueError(
                        "Production scheduler configuration requires explicit "
                        "provider admission intervals for greenhouse, lever, and ashby."
                    )
                raw = DEVELOPMENT_DEFAULT_PROVIDER_ADMISSION_INTERVALS[provider]
            resolved_provider_intervals[provider] = raw
        return cls(
            tick_interval_seconds=settings.DISCOVERY_SCHEDULER_TICK_INTERVAL_SECONDS,
            reconciliation_interval_seconds=(
                settings.DISCOVERY_SCHEDULER_RECONCILIATION_INTERVAL_SECONDS
            ),
            reconciliation_batch_limit=(
                settings.DISCOVERY_SCHEDULER_RECONCILIATION_BATCH_LIMIT
            ),
            reconciliation_stale_seconds=(
                settings.DISCOVERY_SCHEDULER_RECONCILIATION_STALE_SECONDS
            ),
            lock_health_check_interval_seconds=(
                settings.DISCOVERY_SCHEDULER_LOCK_HEALTH_CHECK_INTERVAL_SECONDS
            ),
            shutdown_timeout_seconds=(
                settings.DISCOVERY_SCHEDULER_SHUTDOWN_TIMEOUT_SECONDS
            ),
            provider_admission_intervals=resolved_provider_intervals,
        )


# ---------------------------------------------------------------------------
# Startup checks
# ---------------------------------------------------------------------------


class SchedulerStartupError(Exception):
    """Sanitized startup failure carrying only a fixed reason token."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _script_directory():
    from alembic.script import ScriptDirectory

    location = Path("alembic")
    if not location.is_dir():
        location = Path(__file__).resolve().parents[2] / "alembic"
    return ScriptDirectory(str(location))


def check_celery_broker() -> None:
    """Establish broker availability using the worker's Celery configuration."""
    from app.worker.celery_app import celery_app

    connection = celery_app.connection_for_write()
    try:
        connection.ensure_connection(
            max_retries=1,
            interval_start=0,
            interval_step=0.1,
            interval_max=0.1,
            timeout=5,
        )
    finally:
        try:
            connection.close()
        except Exception:
            pass


class SchedulerStartupChecker:
    """Validates database connectivity, schema revision, and broker health."""

    def __init__(
        self,
        session_factory: Callable[[], Any],
        *,
        broker_checker: Optional[Callable[[], None]] = None,
    ) -> None:
        self._session_factory = session_factory
        self._broker_checker = broker_checker or check_celery_broker

    def verify_database_connectivity(self) -> None:
        session = None
        try:
            session = self._session_factory()
            session.execute(text("SELECT 1"))
        except Exception as exc:
            raise SchedulerStartupError("database_connectivity_failed") from exc
        finally:
            if session is not None:
                try:
                    session.close()
                except Exception:
                    pass

    def verify_schema(self) -> str:
        from alembic.runtime.migration import MigrationContext
        from app.cli.check_worker_readiness import classify_revision

        session = None
        try:
            session = self._session_factory()
            connection = session.connection()
            context = MigrationContext.configure(connection)
            heads = tuple(context.get_current_heads())
            if len(heads) != 1 or not str(heads[0]).strip():
                raise SchedulerStartupError("schema_revision_unsupported")
            revision = str(heads[0]).strip()
            status = classify_revision(_script_directory(), revision)
            if status != "success":
                raise SchedulerStartupError("schema_revision_unsupported")
            return revision
        except SchedulerStartupError:
            raise
        except Exception as exc:
            raise SchedulerStartupError("schema_revision_unsupported") from exc
        finally:
            if session is not None:
                try:
                    session.close()
                except Exception:
                    pass

    def verify_broker(self) -> None:
        try:
            self._broker_checker()
        except Exception as exc:
            raise SchedulerStartupError("broker_unavailable") from exc

    def verify(self) -> str:
        self.verify_database_connectivity()
        revision = self.verify_schema()
        self.verify_broker()
        return revision


# ---------------------------------------------------------------------------
# Provider outstanding-work checks (PostgreSQL authoritative)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProviderOutstandingWork:
    has_active_claim: bool = False
    has_running_run: bool = False
    has_live_lease: bool = False

    @property
    def has_outstanding(self) -> bool:
        return self.has_active_claim or self.has_running_run or self.has_live_lease

    @property
    def reason_code(self) -> str:
        reasons: list[str] = []
        if self.has_active_claim:
            reasons.append("outstanding_active_claim")
        if self.has_running_run:
            reasons.append("outstanding_running_run")
        if self.has_live_lease:
            reasons.append("outstanding_live_lease")
        return ",".join(reasons) if reasons else "none"


class ProviderOutstandingWorkChecker:
    """Database-backed outstanding automated/fenced work check for a provider."""

    def __init__(self, session_factory: Callable[[], Any]) -> None:
        self._session_factory = session_factory

    def check(self, provider: str) -> ProviderOutstandingWork:
        normalized = normalize_provider_filter(provider)
        session = None
        try:
            session = self._session_factory()
            with session.begin():
                dialect = session.bind.dialect.name
                if dialect == "postgresql":
                    now_expr = func.clock_timestamp()
                else:
                    now_expr = func.current_timestamp()
                provider_match = sql_provider_predicate(
                    dialect=dialect, provider=normalized
                )
                has_active_claim = (
                    session.execute(
                        select(SourceDispatchClaim.source_id)
                        .join(
                            JobSource,
                            JobSource.id == SourceDispatchClaim.source_id,
                        )
                        .where(
                            provider_match,
                            SourceDispatchClaim.state == "active",
                            SourceDispatchClaim.authorization_expires_at
                            > now_expr,
                        )
                        .limit(1)
                    ).first()
                    is not None
                )
                has_running_run = (
                    session.execute(
                        select(DiscoveryRun.id)
                        .join(JobSource, JobSource.id == DiscoveryRun.source_id)
                        .where(
                            provider_match,
                            DiscoveryRun.status == "running",
                        )
                        .limit(1)
                    ).first()
                    is not None
                )
                has_live_lease = (
                    session.execute(
                        select(SourceExecutionLease.source_id)
                        .join(
                            JobSource,
                            JobSource.id == SourceExecutionLease.source_id,
                        )
                        .where(
                            provider_match,
                            and_(
                                SourceExecutionLease.worker_id.is_not(None),
                                func.length(
                                    sql_trimmed_whitespace_expression(
                                        SourceExecutionLease.worker_id,
                                        dialect=dialect,
                                    )
                                )
                                > 0,
                                SourceExecutionLease.lease_token.is_not(None),
                                func.length(SourceExecutionLease.lease_token) > 0,
                                SourceExecutionLease.heartbeat_at.is_not(None),
                                SourceExecutionLease.lease_expires_at.is_not(None),
                                SourceExecutionLease.fencing_version >= 0,
                                SourceExecutionLease.lease_expires_at > now_expr,
                            ),
                        )
                        .limit(1)
                    ).first()
                    is not None
                )
                return ProviderOutstandingWork(
                    has_active_claim=has_active_claim,
                    has_running_run=has_running_run,
                    has_live_lease=has_live_lease,
                )
        finally:
            if session is not None:
                try:
                    session.close()
                except Exception:
                    pass


# ---------------------------------------------------------------------------
# Provider admission controller (process-local pacing + outstanding checks)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProviderAdmissionOutcome:
    provider: str
    admitted: bool
    skip_reason: Optional[str] = None
    summary: Any = None
    error: Optional[str] = None


class ProviderAdmissionController:
    """Applies cold-start provider pacing and one-outstanding admission policy."""

    def __init__(
        self,
        *,
        config: SchedulerConfig,
        outstanding_checker: Any,
        dispatch_service: Any,
        publisher: Any,
        monotonic: Callable[[], float] = time.monotonic,
        dispatch_guard: Optional[Callable[[], Any]] = None,
    ) -> None:
        self._config = config
        self._intervals = dict(config.provider_admission_intervals)
        self._outstanding_checker = outstanding_checker
        self._dispatch_service = dispatch_service
        self._publisher = publisher
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._dispatch_guard = dispatch_guard
        self._next_admission_at: Optional[dict[str, float]] = None
        self._in_progress: set[str] = set()

    def set_dispatch_guard(
        self, dispatch_guard: Optional[Callable[[], Any]]
    ) -> None:
        """Install the cooperative pre-dispatch ownership guard."""
        with self._lock:
            self._dispatch_guard = dispatch_guard

    def cold_start(self, now: Optional[float] = None) -> None:
        """Initialize pacing so each provider waits one full interval."""
        current = self._monotonic() if now is None else float(now)
        with self._lock:
            self._next_admission_at = {
                provider: current + self._intervals[provider]
                for provider in SUPPORTED_PROVIDERS
            }
            self._in_progress.clear()

    def next_admission_at(self, provider: str) -> Optional[float]:
        key = normalize_provider_filter(provider)
        with self._lock:
            if self._next_admission_at is None:
                return None
            return self._next_admission_at.get(key)

    def is_due(self, provider: str, now: Optional[float] = None) -> bool:
        key = normalize_provider_filter(provider)
        current = self._monotonic() if now is None else float(now)
        with self._lock:
            if self._next_admission_at is None:
                return False
            return current >= self._next_admission_at[key]

    def admit(self, provider: str) -> ProviderAdmissionOutcome:
        key = normalize_provider_filter(provider)
        if key not in SUPPORTED_PROVIDERS:
            return ProviderAdmissionOutcome(
                provider=key, admitted=False, skip_reason="provider_unsupported"
            )
        now = float(self._monotonic())
        with self._lock:
            if self._next_admission_at is None:
                logger.info(
                    "Scheduler provider admission skipped provider=%s reason=pacing_not_initialized",
                    key,
                )
                return ProviderAdmissionOutcome(
                    provider=key,
                    admitted=False,
                    skip_reason="pacing_not_initialized",
                )
            if now < self._next_admission_at[key]:
                logger.info(
                    "Scheduler provider admission skipped provider=%s reason=pacing",
                    key,
                )
                return ProviderAdmissionOutcome(
                    provider=key, admitted=False, skip_reason="pacing"
                )
            if key in self._in_progress:
                logger.info(
                    "Scheduler provider admission skipped provider=%s reason=admission_in_progress",
                    key,
                )
                return ProviderAdmissionOutcome(
                    provider=key,
                    admitted=False,
                    skip_reason="admission_in_progress",
                )
            self._in_progress.add(key)

        try:
            try:
                outstanding = self._outstanding_checker.check(key)
            except SQLAlchemyError:
                logger.warning(
                    "Scheduler provider admission skipped provider=%s reason=outstanding_check_database_error",
                    key,
                )
                return ProviderAdmissionOutcome(
                    provider=key,
                    admitted=False,
                    skip_reason="outstanding_check_database_error",
                )
            except Exception:
                logger.warning(
                    "Scheduler provider admission skipped provider=%s reason=outstanding_check_failed",
                    key,
                )
                return ProviderAdmissionOutcome(
                    provider=key,
                    admitted=False,
                    skip_reason="outstanding_check_failed",
                )

            if getattr(outstanding, "has_outstanding", True):
                reason = getattr(outstanding, "reason_code", "outstanding_work")
                logger.info(
                    "Scheduler provider admission skipped provider=%s reason=%s",
                    key,
                    reason,
                )
                return ProviderAdmissionOutcome(
                    provider=key, admitted=False, skip_reason=reason
                )

            # Re-check shutdown and singleton ownership immediately before any
            # new dispatch is admitted. The runtime supplies a guard that
            # combines its monotonic stop flag, the advisory-lock health check,
            # and the shutdown event, so a signal received while this operation
            # is already executing cooperatively prevents further admissions.
            guard = self._dispatch_guard
            if guard is not None:
                try:
                    guard_result = guard()
                except Exception:
                    guard_result = False
                if guard_result is None:
                    allowed = True
                    rejection_reason = None
                elif isinstance(guard_result, str):
                    allowed = False
                    rejection_reason = (
                        guard_result
                        if guard_result
                        in {"shutdown_requested", "ownership_lost"}
                        else "admission_guard_rejected"
                    )
                else:
                    allowed = bool(guard_result)
                    rejection_reason = "ownership_lost"
                if not allowed:
                    logger.warning(
                        "Scheduler provider admission skipped provider=%s reason=%s",
                        key,
                        rejection_reason,
                    )
                    return ProviderAdmissionOutcome(
                        provider=key,
                        admitted=False,
                        skip_reason=rejection_reason,
                    )

            # Admission is paced from the current monotonic instant: missed ticks
            # are never caught up and each admission waits one full interval.
            admitted_at = float(self._monotonic())
            with self._lock:
                self._next_admission_at[key] = admitted_at + self._intervals[key]
            logger.info(
                "Scheduler provider admission started provider=%s interval_seconds=%s",
                key,
                self._intervals[key],
            )
            try:
                summary = self._dispatch_service.dispatch_batch(
                    SCHEDULER_PROVIDER_DISPATCH_LIMIT,
                    self._publisher,
                    provider=key,
                )
            except Exception as exc:
                logger.warning(
                    "Scheduler provider dispatch failed provider=%s error=%s",
                    key,
                    type(exc).__name__,
                )
                return ProviderAdmissionOutcome(
                    provider=key,
                    admitted=True,
                    summary=None,
                    error="DispatchCycleFailed",
                )
            claimed = getattr(summary, "claimed_count", None)
            stopped = getattr(summary, "stopped_reason", None)
            logger.info(
                "Scheduler provider admission completed provider=%s claimed=%s stopped_reason=%s",
                key,
                claimed,
                stopped or "none",
            )
            return ProviderAdmissionOutcome(
                provider=key, admitted=True, summary=summary
            )
        finally:
            with self._lock:
                self._in_progress.discard(key)


# ---------------------------------------------------------------------------
# Runtime loop and lifecycle
# ---------------------------------------------------------------------------


class SchedulerStopReason(str, Enum):
    SHUTDOWN = "shutdown"
    STARTUP_FAILED = "startup_failed"
    LOCK_UNAVAILABLE = "lock_unavailable"
    LOCK_LOST = "lock_lost"
    SHUTDOWN_TIMEOUT = "shutdown_timeout"
    LOCK_RELEASE_FAILED = "lock_release_failed"


@dataclass(frozen=True)
class SchedulerRunResult:
    reason: SchedulerStopReason
    exit_code: int
    safe_to_dispose: bool = True
    detail: Optional[str] = None

    @property
    def clean_shutdown(self) -> bool:
        return self.reason is SchedulerStopReason.SHUTDOWN and self.exit_code == 0


class _LockLost(Exception):
    pass


@dataclass
class _OperationOutcome:
    lock_lost: bool = False
    shutdown_timeout: bool = False
    error: bool = False


class DiscoverySchedulerRuntime:
    """Bounded scheduler loop coordinating dispatch and reconciliation."""

    def __init__(
        self,
        *,
        config: SchedulerConfig,
        session_factory: Callable[[], Any],
        dispatch_service: Any,
        publisher: Any,
        reconciliation_service: Any,
        lock: SchedulerAdvisoryLock,
        admission_controller: Optional[ProviderAdmissionController] = None,
        startup_checker: Optional[SchedulerStartupChecker] = None,
        monotonic: Callable[[], float] = time.monotonic,
        shutdown_event: Optional[threading.Event] = None,
    ) -> None:
        self._config = config
        self._session_factory = session_factory
        self._dispatch_service = dispatch_service
        self._publisher = publisher
        self._reconciliation_service = reconciliation_service
        self._lock = lock
        self._monotonic = monotonic
        self._shutdown_event = shutdown_event or threading.Event()
        self._admission = admission_controller or ProviderAdmissionController(
            config=config,
            outstanding_checker=ProviderOutstandingWorkChecker(session_factory),
            dispatch_service=dispatch_service,
            publisher=publisher,
            monotonic=monotonic,
        )
        self._startup_checker = startup_checker or SchedulerStartupChecker(
            session_factory
        )
        self._dispatch_guard = threading.Lock()
        self._reconcile_guard = threading.Lock()
        self._ownership_lost = threading.Event()
        self._reconcile_cursor: Any = None
        self._reconcile_cutoff: Optional[datetime] = None
        setter = getattr(self._admission, "set_dispatch_guard", None)
        if callable(setter):
            setter(self._admission_guard)

    @property
    def shutdown_event(self) -> threading.Event:
        return self._shutdown_event

    def request_shutdown(self) -> None:
        self._shutdown_event.set()

    def _startup(self) -> Optional[SchedulerRunResult]:
        try:
            revision = self._startup_checker.verify()
        except SchedulerStartupError as exc:
            logger.error(
                "Discovery scheduler startup failed reason=%s", exc.reason
            )
            return SchedulerRunResult(
                reason=SchedulerStopReason.STARTUP_FAILED,
                exit_code=1,
                detail=exc.reason,
            )
        except Exception:
            logger.error("Discovery scheduler startup failed reason=startup_error")
            return SchedulerRunResult(
                reason=SchedulerStopReason.STARTUP_FAILED,
                exit_code=1,
                detail="startup_error",
            )
        try:
            acquired = self._lock.acquire()
        except SchedulerLockError:
            logger.error(
                "Discovery scheduler failed to establish singleton lock reason=lock_error"
            )
            return SchedulerRunResult(
                reason=SchedulerStopReason.LOCK_UNAVAILABLE,
                exit_code=1,
                detail="lock_error",
            )
        if not acquired:
            logger.error(
                "Discovery scheduler singleton lock not acquired reason=lock_held_elsewhere"
            )
            return SchedulerRunResult(
                reason=SchedulerStopReason.LOCK_UNAVAILABLE,
                exit_code=1,
                detail="lock_held_elsewhere",
            )
        if not self._lock.verify_alive():
            self._ownership_lost.set()
            logger.error(
                "Discovery scheduler lock ownership verification failed after acquisition"
            )
            self._lock.mark_lost()
            return SchedulerRunResult(
                reason=SchedulerStopReason.LOCK_LOST,
                exit_code=1,
                detail="lock_verification_failed",
            )
        self._admission.cold_start(self._monotonic())
        logger.info(
            "Discovery scheduler started schema_revision=%s providers=%s",
            revision,
            ",".join(SUPPORTED_PROVIDERS),
        )
        logger.info(
            "Discovery scheduler singleton lock acquired key=%s",
            getattr(self._lock, "key", "unknown"),
        )
        return None

    def _ensure_lock_alive(self) -> bool:
        if self._ownership_lost.is_set():
            return False
        if not self._lock.verify_alive():
            self._ownership_lost.set()
            logger.error(
                "Discovery scheduler singleton lock lost; stopping without scheduling"
            )
            return False
        return True

    def _admission_guard(self) -> Optional[str]:
        """Cooperative fail-closed check run immediately before dispatch.

        Returns ``None`` when admission may proceed, or a fixed rejection
        reason token (``ownership_lost`` or ``shutdown_requested``).
        """
        if not self._ensure_lock_alive():
            return "ownership_lost"
        if self._shutdown_event.is_set():
            return "shutdown_requested"
        return None

    def _database_now(self) -> datetime:
        session = None
        try:
            session = self._session_factory()
            with session.begin():
                dialect = session.bind.dialect.name
                expr = (
                    func.clock_timestamp()
                    if dialect == "postgresql"
                    else func.current_timestamp()
                )
                value = session.execute(select(expr)).scalar_one()
            if value.tzinfo is None:
                return value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc)
        finally:
            if session is not None:
                try:
                    session.close()
                except Exception:
                    pass

    def _dispatch_cycle(self) -> None:
        logger.info("Discovery scheduler dispatch cycle started")
        try:
            for provider in SUPPORTED_PROVIDERS:
                if self._shutdown_event.is_set():
                    break
                if not self._ensure_lock_alive():
                    raise _LockLost()
                self._admission.admit(provider)
        finally:
            logger.info("Discovery scheduler dispatch cycle finished")

    def _reconciliation_cycle(self) -> None:
        if not self._ensure_lock_alive():
            raise _LockLost()
        logger.info("Discovery scheduler reconciliation cycle started")
        if self._reconcile_cursor is None:
            db_now = self._database_now()
            stale_before = db_now - timedelta(
                seconds=self._config.reconciliation_stale_seconds
            )
        else:
            # Retain the cutoff chosen at the start of this bounded sweep so
            # keyset pagination and staleness decisions stay consistent.
            stale_before = self._reconcile_cutoff
            if stale_before is None:  # pragma: no cover - defensive invariant
                self._reconcile_cursor = None
                raise RuntimeError("Reconciliation cursor has no cutoff.")
        page_limit = self._config.reconciliation_batch_limit
        reconcile_kwargs: dict[str, Any] = {
            "stale_before": stale_before,
            "limit": page_limit,
        }
        if self._reconcile_cursor is not None:
            reconcile_kwargs["cursor"] = self._reconcile_cursor
        try:
            summary = self._reconciliation_service.reconcile_stale_runs(
                **reconcile_kwargs
            )
        except Exception:
            # Leave cursor/cutoff untouched so the same page is retried on a
            # later tick instead of skipping or silently restarting the sweep.
            logger.warning(
                "Discovery scheduler reconciliation page failed; pagination state preserved"
            )
            raise
        candidate_count = int(getattr(summary, "candidate_count", 0) or 0)
        next_cursor = getattr(summary, "next_cursor", None)
        if candidate_count < page_limit or next_cursor is None:
            # Short page (or terminal full page followed by empty page) ends
            # this sweep. The next sweep obtains a fresh database-time cutoff.
            self._reconcile_cursor = None
            self._reconcile_cutoff = None
        else:
            # Full page: preserve the service-provided keyset cursor and the
            # sweep cutoff. At most one page runs per scheduled invocation.
            self._reconcile_cursor = next_cursor
            self._reconcile_cutoff = stale_before
        logger.info(
            "Discovery scheduler reconciliation cycle finished candidates=%s reconciled=%s deferred=%s skipped=%s failed=%s cursor_pending=%s",
            candidate_count,
            getattr(summary, "reconciled_count", 0),
            getattr(summary, "deferred_count", 0),
            getattr(summary, "skipped_count", 0),
            getattr(summary, "failed_count", 0),
            self._reconcile_cursor is not None,
        )

    def _run_operation(
        self, name: str, guard: threading.Lock, operation: Callable[[], None]
    ) -> _OperationOutcome:
        if not guard.acquire(blocking=False):
            logger.warning(
                "Discovery scheduler %s cycle skipped reason=overlap_prevented",
                name,
            )
            return _OperationOutcome()
        result: dict[str, Any] = {}
        finished = threading.Event()

        def target() -> None:
            try:
                operation()
            except _LockLost:
                result["lock_lost"] = True
            except Exception as exc:
                result["error"] = type(exc).__name__
            finally:
                finished.set()

        thread = threading.Thread(
            target=target,
            name=f"discovery-scheduler-{name}",
            daemon=True,
        )
        thread.start()
        next_lock_check = (
            self._monotonic() + self._config.lock_health_check_interval_seconds
        )
        shutdown_deadline: Optional[float] = None
        try:
            while not finished.is_set():
                now = self._monotonic()
                if self._shutdown_event.is_set() and shutdown_deadline is None:
                    shutdown_deadline = now + self._config.shutdown_timeout_seconds
                if shutdown_deadline is not None and now >= shutdown_deadline:
                    logger.error(
                        "Discovery scheduler %s cycle exceeded shutdown timeout; failing closed",
                        name,
                    )
                    return _OperationOutcome(shutdown_timeout=True)
                if now >= next_lock_check:
                    if not self._ensure_lock_alive():
                        return _OperationOutcome(lock_lost=True)
                    next_lock_check = (
                        now + self._config.lock_health_check_interval_seconds
                    )
                wait = 0.05
                if shutdown_deadline is not None:
                    wait = min(wait, max(0.0, shutdown_deadline - now))
                finished.wait(wait)
            thread.join(timeout=0)
        finally:
            if finished.is_set() or not thread.is_alive():
                thread.join(timeout=0)
                try:
                    guard.release()
                except RuntimeError:
                    pass
        if result.get("lock_lost"):
            return _OperationOutcome(lock_lost=True)
        if "error" in result:
            logger.warning(
                "Discovery scheduler %s cycle failed error=%s",
                name,
                result["error"],
            )
            return _OperationOutcome(error=True)
        return _OperationOutcome()

    def _loop(self) -> SchedulerStopReason:
        now = self._monotonic()
        next_dispatch = now
        next_reconcile = now
        next_lock_check = (
            now + self._config.lock_health_check_interval_seconds
        )
        while not self._shutdown_event.is_set():
            current = self._monotonic()
            if current >= next_lock_check:
                if not self._ensure_lock_alive():
                    return SchedulerStopReason.LOCK_LOST
                next_lock_check = (
                    current + self._config.lock_health_check_interval_seconds
                )
            if current >= next_dispatch:
                outcome = self._run_operation(
                    "dispatch", self._dispatch_guard, self._dispatch_cycle
                )
                next_dispatch = self._monotonic() + self._config.tick_interval_seconds
                if outcome.lock_lost:
                    return SchedulerStopReason.LOCK_LOST
                if outcome.shutdown_timeout:
                    return SchedulerStopReason.SHUTDOWN_TIMEOUT
                if self._shutdown_event.is_set():
                    break
            current = self._monotonic()
            if current >= next_reconcile:
                outcome = self._run_operation(
                    "reconciliation",
                    self._reconcile_guard,
                    self._reconciliation_cycle,
                )
                next_reconcile = (
                    self._monotonic()
                    + self._config.reconciliation_interval_seconds
                )
                if outcome.lock_lost:
                    return SchedulerStopReason.LOCK_LOST
                if outcome.shutdown_timeout:
                    return SchedulerStopReason.SHUTDOWN_TIMEOUT
                if self._shutdown_event.is_set():
                    break
            current = self._monotonic()
            next_due = min(next_dispatch, next_reconcile, next_lock_check)
            timeout = next_due - current
            if timeout <= 0:
                continue
            self._shutdown_event.wait(timeout)
        return SchedulerStopReason.SHUTDOWN

    def run(self) -> SchedulerRunResult:
        failure = self._startup()
        if failure is not None:
            return failure
        reason = SchedulerStopReason.SHUTDOWN
        try:
            reason = self._loop()
        except Exception as exc:
            logger.error(
                "Discovery scheduler loop stopped unexpectedly error=%s",
                type(exc).__name__,
            )
            reason = SchedulerStopReason.LOCK_LOST
        if reason is SchedulerStopReason.SHUTDOWN_TIMEOUT:
            self._lock.abandon()
            logger.error(
                "Discovery scheduler shutdown could not complete safely; singleton lock abandoned"
            )
            return SchedulerRunResult(
                reason=reason, exit_code=1, safe_to_dispose=False
            )
        if reason is SchedulerStopReason.LOCK_LOST:
            self._lock.mark_lost()
            logger.error(
                "Discovery scheduler stopped after singleton lock ownership loss"
            )
            return SchedulerRunResult(
                reason=reason, exit_code=1, safe_to_dispose=False
            )
        released = self._lock.release()
        if not released:
            logger.error(
                "Discovery scheduler shutdown lock release failed; failing closed"
            )
            return SchedulerRunResult(
                reason=SchedulerStopReason.LOCK_RELEASE_FAILED,
                exit_code=1,
            )
        logger.info("Discovery scheduler stopped cleanly singleton lock released")
        return SchedulerRunResult(reason=SchedulerStopReason.SHUTDOWN, exit_code=0)


__all__ = [
    "DEVELOPMENT_DEFAULT_PROVIDER_ADMISSION_INTERVALS",
    "DiscoverySchedulerRuntime",
    "ProviderAdmissionController",
    "ProviderAdmissionOutcome",
    "ProviderOutstandingWork",
    "ProviderOutstandingWorkChecker",
    "SCHEDULER_PROVIDER_DISPATCH_LIMIT",
    "SUPPORTED_PROVIDERS",
    "SchedulerConfig",
    "SchedulerRunResult",
    "SchedulerStartupChecker",
    "SchedulerStartupError",
    "SchedulerStopReason",
    "check_celery_broker",
]
