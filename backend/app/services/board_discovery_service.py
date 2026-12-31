"""In-process board discovery for registered ATS sources.

Phase 2.5.4. Discovers postings from active, registered JobSource rows under a
distributed per-source execution lease:

    acquire -> create run -> start heartbeat -> fetch -> persist postings
    -> stop/join heartbeat -> fenced finalization (or run-only fallback)
    -> release lease

Boundaries honored here:
- No scheduler, worker, API, or production composition root.
- Never creates, reactivates, or mutates source health per posting.
- Never clears closed_at on existing postings.
- Never holds a DB session open while performing network requests.
- One DiscoveryRun per acquired source, committed before the connector fetch
  and finalized (with source-health update) in one transaction afterwards.
- Fenced finalization calls validate_grant() as the first DB operation in the
  transaction, then uses the locked JobSource row returned by validation for
  both identity checks and source-health updates.
- Schedule-aware fallback with a grant revalidates the exact live lease
  generation and updates the run and retry schedule atomically. A stale grant
  cannot mutate the run or source schedule. The no-grant fallback is restricted
  to guarded DiscoveryRun terminalization and does not change JobSource.
- Lock ordering: JobSource -> SourceExecutionLease wherever both are touched.
  Renewal touches only the lease row; release locks JobSource first and then
  conditionally updates the lease.
- Read-only preview performs SELECT-only inspection of registered JobSource,
  dispatch-claim, lease, and running-run state. It does not acquire locks or
  ownership, create runs, fetch, update health, or otherwise write.
- Once a LeaseGrant is returned, the entire post-grant lifecycle is wrapped in
  a BaseException-safe cleanup boundary. The original exception is preserved
  and re-raised only after posting admission is closed, the heartbeat is
  stopped and boundedly joined, a still-running DiscoveryRun is guarded into
  run-only terminalization, and the exact grant is released only when
  heartbeat termination is confirmed. Cleanup side effects are idempotent per
  lifecycle and cleanup failures are recorded as safe tokens without replacing
  the original exception.
- Every BaseException that escapes a discovery call also publishes a
  machine-readable ``DiscoveryCleanupDisposition`` describing whether it is
  safe for a caller that owns the shared SQLAlchemy engine to dispose it. The
  disposition is attached to the propagating exception as
  ``discovery_cleanup_disposition`` and retained on the service as
  ``last_cleanup_disposition``. Callers must never infer this state from
  exception text or notes.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional
import logging
import threading
import uuid

from sqlalchemy import func, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.models.job import DiscoveryRun, JobSource, SourceExecutionLease
from app.services.discovery_schedule_policy import DiscoverySchedulePolicy
from app.services.connectors.base import (
    ConnectorRateLimitError,
    ConnectorSourceConfig,
    RawJobPosting,
)
from app.services.job_ingestion_service import (
    JobIngestionService,
    PersistenceDisposition,
    PostingIdentityConflictError,
    PostingNormalizationError,
    IngestionPersistenceError,
    SourceInactiveError,
    SourceConfigurationChangedError,
    _clean_optional_str,
    _normalize_api_region,
)
from app.services.source_execution_lease_service import (
    LeaseGrant,
    SourceExecutionLeaseService,
    SourceLeaseLostError,
    SourceLeaseValidationError,
    TerminalFailureReason,
)
from app.services.source_dispatch_service import (
    DISPATCH_CONSUME_OUTCOME_UNKNOWN,
    ConsumeClaimOutcome,
    SourceDispatchService,
)
from app.services.source_eligibility import (
    normalized_preview_fields,
    preview_eligibility_reason,
    snapshot_from_source_row as shared_snapshot_from_source_row,
)
from app.services.source_lease_heartbeat import SourceLeaseHeartbeat


logger = logging.getLogger(__name__)

DEFAULT_HEARTBEAT_CLEANUP_MARGIN_SECONDS = 5.0

_ACQUIRE_SKIPPED_ERRORS = {
    "already_leased": "AlreadyLeased",
    "source_inactive": TerminalFailureReason.SOURCE_INACTIVE.value,
    "source_not_found": "SourceNotFound",
}
_ACQUIRE_FAILED_ERRORS = {
    "acquisition_timeout": "AcquisitionTimeout",
    "acquisition_failed": "AcquisitionFailed",
}
_TERMINAL_PRECEDENCE = {
    TerminalFailureReason.LEASE_LOST: 5,
    TerminalFailureReason.VALIDATION_FAILED: 4,
    TerminalFailureReason.SOURCE_INACTIVE: 3,
    TerminalFailureReason.SOURCE_CONFIGURATION_CHANGED: 3,
    TerminalFailureReason.HEARTBEAT_FAILED: 2,
}
_CLEANUP_FALLBACK_UPDATE_FAILED = "RunOnlyFallbackFailed"
_CLEANUP_FALLBACK_UPDATE_SKIPPED = "RunOnlyFallbackSkipped"
_CLEANUP_FINALIZATION_OUTCOME_UNKNOWN = "FinalizationOutcomeUnknown"
_CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE = "HeartbeatThreadAlive"
_CLEANUP_RELEASE_LEASE_LOST = "LeaseReleaseLost"
_CLEANUP_RELEASE_FAILED = "LeaseReleaseFailed"
_CLEANUP_INTERRUPTED = "Interrupted"

# Machine-readable BaseException cleanup disposition. Only
# ``CLEANUP_STATE_SAFE_TO_DISPOSE`` permits a caller that owns the shared
# SQLAlchemy engine to dispose it; the other two states must fail closed.
CLEANUP_STATE_SAFE_TO_DISPOSE = "safe_to_dispose"
CLEANUP_STATE_DISPOSAL_BLOCKED = "disposal_blocked"
CLEANUP_STATE_UNKNOWN = "unknown"
CLEANUP_DISPOSITION_ATTRIBUTE = "discovery_cleanup_disposition"

# Sanitized cleanup issue tokens. They are fixed text, never derived from
# exception messages or notes.
CLEANUP_ISSUE_ACQUISITION_OUTCOME_UNKNOWN = "LeaseAcquisitionOutcomeUnknown"
CLEANUP_ISSUE_RUN_CREATION_OUTCOME_UNKNOWN = "DiscoveryRunCreationOutcomeUnknown"


class DiscoverySourceNotFoundError(Exception):
    """Raised when no JobSource exists for the requested source id."""


class SourceNotDiscoverableError(Exception):
    """Raised when a JobSource lacks required board discovery configuration."""


_MAX_UTC_DATETIME = datetime.max.replace(tzinfo=timezone.utc)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _merge_cleanup_error(existing: Optional[str], new: Optional[str]) -> Optional[str]:
    if not new:
        return existing
    if not existing:
        return new
    if new in existing.split("; "):
        return existing
    return f"{existing}; {new}"


def _stronger_terminal(
    left: Optional[TerminalFailureReason],
    right: Optional[TerminalFailureReason],
) -> Optional[TerminalFailureReason]:
    if left is None:
        return right
    if right is None:
        return left
    left_rank = _TERMINAL_PRECEDENCE.get(left, 0)
    right_rank = _TERMINAL_PRECEDENCE.get(right, 0)
    return left if left_rank >= right_rank else right


@dataclass(frozen=True)
class _SourceSnapshot:
    source_id: uuid.UUID
    ats_provider: str
    api_region: str
    board_identifier: str
    company_name: str


@dataclass(frozen=True)
class _DispatchContext:
    dispatch_service: SourceDispatchService
    claim_token: str = field(repr=False)
    dispatch_version: int


@dataclass(frozen=True)
class DiscoveryCleanupDisposition:
    """Machine-readable outcome of the BaseException cleanup boundary.

    ``state`` is the only field that governs resource disposal:

    - ``safe_to_dispose``: every heartbeat owned by this service is confirmed
      stopped (or none was ever started), so a caller may dispose the shared
      engine.
    - ``disposal_blocked``: a heartbeat may still be running, so the engine
      must not be disposed.
    - ``unknown``: cleanup could not establish heartbeat safety; callers must
      fail closed and must not dispose the engine.

    ``issues`` carries only fixed cleanup tokens, never exception text or
    exception notes. ``service_heartbeats_alive`` is ``None`` when liveness
    could not be established at all.
    """

    state: str
    heartbeat_started: bool
    heartbeat_alive: Optional[bool]
    service_heartbeats_alive: Optional[bool]
    release_attempted: bool
    release_completed: bool
    issues: tuple[str, ...] = ()
    source_id: Optional[uuid.UUID] = None
    run_id: Optional[uuid.UUID] = None

    @property
    def safe_to_dispose(self) -> bool:
        """True only when no heartbeat owned by the service may still run."""
        return self.state == CLEANUP_STATE_SAFE_TO_DISPOSE

    @property
    def disposal_blocked(self) -> bool:
        """True only when a heartbeat is known to be alive or unconfirmed."""
        return self.state == CLEANUP_STATE_DISPOSAL_BLOCKED

    @property
    def clean_shutdown(self) -> bool:
        """True only when disposal is safe and no cleanup issue was reported."""
        return self.safe_to_dispose and not self.issues


class _DiscoveryLifecycleState:
    """Per-source cleanup state for one acquired lease grant.

    The state is local to a single ``_discover_one_source`` call. Every
    cleanup side effect that must not repeat through nested handlers is
    guarded here.
    """

    def __init__(self, snapshot: _SourceSnapshot, grant: LeaseGrant) -> None:
        self.snapshot = snapshot
        self.grant = grant
        self.run_id: Optional[uuid.UUID] = None
        # True only while _create_running_run may have committed a running row
        # without its id having reached lifecycle.run_id. If interrupted in
        # that window, cleanup records an unknown-outcome token, never invents
        # a run id, and leaves the row for future reconciliation.
        self.run_creation_in_progress = False
        # True when dispatch claim consumption may have committed without its
        # acknowledgement reaching the caller. Cleanup must keep the exact
        # execution lease for TTL expiry/reconciliation, never release it.
        self.dispatch_consume_outcome_unknown = False
        self.finalization_outcome_unknown = False
        self.heartbeat: Optional[SourceLeaseHeartbeat] = None
        self.heartbeat_stop_join_attempted = False
        self.heartbeat_stop_join_alive: Optional[bool] = None
        self.release_attempted = False
        self.release_completed = False
        self.release_cleanup_error: Optional[str] = None
        self.base_cleanup_entered = False
        self.cleanup_disposition: Optional[DiscoveryCleanupDisposition] = None
        # Best-known discovery progress for BaseException cleanup. While a
        # fetch or persistence call is in progress its outcome may be unknown
        # (including an unobserved transaction commit), so the snapshot is
        # explicitly marked incomplete rather than presenting exact counts.
        self.fetched_count = 0
        self.inserted_count = 0
        self.updated_count = 0
        self.skipped_count = 0
        self.failed_count = 0
        self.unattempted_count = 0
        self.fetch_in_progress = False
        self.persistence_in_progress = False
        self.counts_complete = True
        # True only after the connector returned a valid list, so interrupted
        # cleanup does not misreport a successful provider fetch.
        self.connector_succeeded = False


@dataclass(frozen=True)
class DiscoverySourceResult:
    source_id: uuid.UUID
    ats_provider: str
    api_region: str
    board_identifier: str
    run_id: Optional[uuid.UUID]
    status: str  # completed | partial | failed | skipped
    fetched: int
    inserted: int
    updated: int
    skipped: int
    failed: int
    error: Optional[str]
    cleanup_error: Optional[str] = None


@dataclass(frozen=True)
class BoardDiscoverySummary:
    batch_id: uuid.UUID
    started_at: datetime
    finished_at: datetime
    sources_processed: int
    sources_succeeded: int
    sources_failed: int
    results: tuple[DiscoverySourceResult, ...]
    sources_skipped: int = 0


@dataclass(frozen=True)
class SourceDiscoveryPreview:
    source_id: uuid.UUID
    ats_provider: Optional[str]
    api_region: Optional[str]
    board_identifier: Optional[str]
    company_name: Optional[str]
    is_active: bool
    eligible: bool
    reason: Optional[str]


@dataclass(frozen=True)
class DiscoveryPreviewSummary:
    sources_considered: int
    sources_eligible: int
    sources_ineligible: int
    results: tuple[SourceDiscoveryPreview, ...]

    def __post_init__(self) -> None:
        if self.sources_considered != self.sources_eligible + self.sources_ineligible:
            raise ValueError(
                "sources_considered must equal "
                "sources_eligible + sources_ineligible."
            )


def _snapshot_from_source_row(row: JobSource) -> Optional[_SourceSnapshot]:
    shared = shared_snapshot_from_source_row(row)
    if shared is None:
        return None
    return _SourceSnapshot(
        source_id=shared.source_id,
        ats_provider=shared.ats_provider,
        api_region=shared.api_region,
        board_identifier=shared.board_identifier,
        company_name=shared.company_name,
    )


def _preview_from_source_row(row: JobSource) -> SourceDiscoveryPreview:
    """Build a static preview using the shared eligibility predicate."""
    snapshot = _snapshot_from_source_row(row)
    (
        ats_provider,
        api_region,
        board_identifier,
        company_name,
    ) = normalized_preview_fields(row)
    eligible, reason = preview_eligibility_reason(row, snapshot=snapshot)
    return SourceDiscoveryPreview(
        source_id=row.id,
        ats_provider=ats_provider,
        api_region=api_region,
        board_identifier=board_identifier,
        company_name=company_name,
        is_active=bool(row.is_active),
        eligible=eligible,
        reason=reason,
    )


class BoardDiscoveryService:
    """Orchestrates leased board discovery over registered active sources."""

    def __init__(
        self,
        session_factory: Callable[[], Session],
        ingestion_service: JobIngestionService,
        *,
        lease_service: SourceExecutionLeaseService,
        clock: Callable[[], datetime] = _utc_now,
        heartbeat_interval_seconds: Optional[float] = None,
        cleanup_margin_seconds: float = DEFAULT_HEARTBEAT_CLEANUP_MARGIN_SECONDS,
        dispatch_service: Optional[SourceDispatchService] = None,
        schedule_policy: Optional[DiscoverySchedulePolicy] = None,
    ) -> None:
        if lease_service is None:
            raise ValueError("lease_service is required.")
        if ingestion_service.lease_service is not lease_service:
            raise ValueError(
                "BoardDiscoveryService and JobIngestionService must share the "
                "exact same lease_service instance."
            )

        lease_ttl = float(lease_service.lease_ttl_seconds)
        if heartbeat_interval_seconds is None:
            heartbeat_interval_seconds = 60.0
        interval = float(heartbeat_interval_seconds)
        margin = float(cleanup_margin_seconds)
        if interval <= 0:
            raise ValueError("heartbeat_interval_seconds must be positive.")
        if margin <= 0:
            raise ValueError("cleanup_margin_seconds must be positive.")

        max_renewal_operation_seconds = float(
            lease_service.max_renewal_operation_seconds
        )
        minimum_ttl = (
            2.0 * max_renewal_operation_seconds + interval + margin
        )
        if lease_ttl <= minimum_ttl:
            raise ValueError(
                "lease_ttl_seconds must be greater than "
                "2 * max_renewal_operation_seconds + heartbeat_interval_seconds "
                "+ cleanup_margin_seconds "
                f"(got ttl={lease_ttl}, required>{minimum_ttl})."
            )

        self._session_factory = session_factory
        self._ingestion = ingestion_service
        self._lease_service = lease_service
        self._dispatch_service = dispatch_service
        self._schedule_policy = (
            schedule_policy or DiscoverySchedulePolicy.from_settings()
        )
        self._clock = clock
        self._heartbeat_interval_seconds = interval
        self._cleanup_margin_seconds = margin
        self._heartbeat_join_timeout_seconds = max_renewal_operation_seconds + margin
        # Heartbeats created by this service. The registry exists so BaseException
        # cleanup can answer "is any heartbeat owned by this service still
        # running?" across sources, including between batch iterations, without
        # inferring anything from exception text.
        self._heartbeat_lock = threading.Lock()
        self._live_heartbeats: set[SourceLeaseHeartbeat] = set()
        self._last_cleanup_disposition: Optional[DiscoveryCleanupDisposition] = None

    @staticmethod
    def _database_now(session: Session) -> datetime:
        now_expr = (
            func.clock_timestamp()
            if session.bind.dialect.name == "postgresql"
            else func.current_timestamp()
        )
        return session.execute(select(now_expr)).scalar_one()

    def _lock_and_validate_lease(
        self, session: Session, grant: LeaseGrant
    ) -> datetime:
        lease = session.execute(
            select(SourceExecutionLease)
            .where(SourceExecutionLease.source_id == grant.source_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        ).scalar_one_or_none()
        db_now = self._database_now(session)
        if lease is None or not (
            lease.worker_id == grant.worker_id
            and lease.lease_token == grant.lease_token
            and lease.fencing_version == grant.fencing_version
            and lease.lease_expires_at is not None
            and lease.lease_expires_at > db_now
        ):
            raise SourceLeaseLostError()
        return db_now

    def _apply_schedule(
        self,
        source: JobSource,
        db_now: datetime,
        *,
        succeeded: bool,
        retry_after_seconds: Optional[float] = None,
        retry_after_at: Optional[datetime] = None,
    ) -> None:
        db_now = (
            db_now.replace(tzinfo=timezone.utc)
            if db_now.tzinfo is None
            else db_now.astimezone(timezone.utc)
        )
        if succeeded:
            source.schedule_failure_count = 0
            delay_seconds = self._schedule_policy.success_interval(
                source.ats_provider
            )
        else:
            outcome = self._schedule_policy.failure_outcome(
                int(source.schedule_failure_count or 0),
                retry_after_seconds=(
                    None if retry_after_at is not None else retry_after_seconds
                ),
            )
            source.schedule_failure_count = outcome.failure_count
            delay_seconds = outcome.delay_seconds
        try:
            next_discovery_at = db_now + timedelta(seconds=delay_seconds)
        except OverflowError:
            next_discovery_at = _MAX_UTC_DATETIME
        if retry_after_at is not None:
            if (
                not isinstance(retry_after_at, datetime)
                or retry_after_at.tzinfo is None
                or retry_after_at.utcoffset() is None
            ):
                raise ValueError("Retry-After deadline must be timezone-aware.")
            next_discovery_at = max(
                next_discovery_at,
                retry_after_at.astimezone(timezone.utc),
            )
        source.next_discovery_at = next_discovery_at

    # -- public entry points -----------------------------------------------

    @property
    def last_cleanup_disposition(self) -> Optional[DiscoveryCleanupDisposition]:
        """Most recent BaseException cleanup disposition, or ``None``."""
        return self._last_cleanup_disposition

    def has_live_heartbeats(self) -> bool:
        """Return True if a heartbeat owned by this service may still run.

        Read-only and fail-closed for operational liveness errors: if liveness
        cannot be established the answer is ``True`` so callers never dispose
        shared resources under a live heartbeat. A propagating shutdown signal
        (``GracefulShutdown`` / ``KeyboardInterrupt``) is never converted into
        an ordinary ``True`` liveness result; it is re-raised unchanged.
        """
        try:
            with self._heartbeat_lock:
                return any(
                    heartbeat.is_alive()
                    for heartbeat in self._live_heartbeats
                )
        except Exception:
            return True

    def discover_source(self, source_id: uuid.UUID) -> DiscoverySourceResult:
        if not isinstance(source_id, uuid.UUID):
            raise TypeError("source_id must be a uuid.UUID.")
        snapshot = self._load_source_snapshot(source_id)
        batch_id = uuid.uuid4()
        return self._safe_discover_one(snapshot, batch_id)

    def discover_claimed_source(
        self,
        source_id: uuid.UUID,
        claim_token: str,
        dispatch_version: int,
        dispatch_service: Optional[SourceDispatchService] = None,
    ) -> DiscoverySourceResult:
        """Run one claim-authorized discovery attempt.

        The caller must pass the explicit matching ``dispatch_version``. The
        dispatch claim is consumed atomically with the ``DiscoveryRun``
        insert in the same transaction (using the claim's ``batch_id`` and the
        lease grant fencing version). ``published_at`` is never consulted.
        The claim token is hidden from repr/logs/run metadata and is only
        passed to the dispatch service.
        """
        if not isinstance(source_id, uuid.UUID):
            raise TypeError("source_id must be a uuid.UUID.")
        if not isinstance(claim_token, str) or not claim_token.strip():
            raise ValueError("claim_token must be a non-empty string.")
        if (
            isinstance(dispatch_version, bool)
            or not isinstance(dispatch_version, int)
            or dispatch_version < 1
        ):
            raise ValueError("dispatch_version must be a positive integer.")
        if dispatch_service is None:
            dispatch_service = self._dispatch_service
        if dispatch_service is None:
            raise ValueError("dispatch_service is required for claimed discovery.")
        context = _DispatchContext(
            dispatch_service=dispatch_service,
            claim_token=claim_token,
            dispatch_version=dispatch_version,
        )
        try:
            snapshot = self._load_source_snapshot(source_id)
        except DiscoverySourceNotFoundError:
            self._release_claim_safely(context, source_id)
            return self._make_dispatch_skip_result(
                source_id, "SourceNotFound", provider="", region="", board="", company=""
            )
        except SourceNotDiscoverableError:
            self._release_claim_safely(context, source_id)
            return self._make_dispatch_skip_result(
                source_id,
                "SourceNotDiscoverable",
                provider="",
                region="",
                board="",
                company="",
            )
        batch_id = uuid.uuid4()
        return self._safe_discover_one(
            snapshot, batch_id, dispatch_context=context
        )

    def _release_claim_safely(
        self,
        context: _DispatchContext,
        source_id: uuid.UUID,
    ) -> None:
        """Best-effort conditional claim release for deterministic skips."""
        try:
            context.dispatch_service.release_claim(
                source_id,
                context.claim_token,
                context.dispatch_version,
            )
        except Exception:
            logger.warning(
                "Conditional dispatch claim release failed for source %s",
                source_id,
            )

    @staticmethod
    def _make_dispatch_skip_result(
        source_id: uuid.UUID,
        error_token: str,
        *,
        provider: str,
        region: str,
        board: str,
        company: str,
    ) -> DiscoverySourceResult:
        return DiscoverySourceResult(
            source_id=source_id,
            ats_provider=provider,
            api_region=region,
            board_identifier=board,
            company_name=company,
            run_id=None,
            status="skipped",
            fetched=0,
            inserted=0,
            updated=0,
            skipped=0,
            failed=0,
            error=error_token,
        )

    def discover_active_sources(self) -> BoardDiscoverySummary:
        batch_id = uuid.uuid4()
        started_at = self._clock()

        snapshots = self._select_active_board_sources()

        results: list[DiscoverySourceResult] = []
        for snapshot in snapshots:
            results.append(self._safe_discover_one(snapshot, batch_id))

        finished_at = self._clock()
        succeeded = sum(
            1 for r in results if r.status in ("completed", "partial")
        )
        failed = sum(1 for r in results if r.status == "failed")
        skipped = sum(1 for r in results if r.status == "skipped")
        return BoardDiscoverySummary(
            batch_id=batch_id,
            started_at=started_at,
            finished_at=finished_at,
            sources_processed=len(results),
            sources_succeeded=succeeded,
            sources_failed=failed,
            sources_skipped=skipped,
            results=tuple(results),
        )

    def preview_discovery(
        self, source_id: Optional[uuid.UUID] = None
    ) -> DiscoveryPreviewSummary:
        """Return a read-only, point-in-time discovery eligibility preview.

        When ``source_id`` is None, this performs a read-only SELECT inspection
        of all registered JobSource rows (including inactive and misconfigured
        rows), ordered consistently with batch source selection with the source
        UUID as a stable tie-breaker. For a specific ``source_id``, only that
        source is inspected; a missing row raises DiscoverySourceNotFoundError.

        This method never acquires, renews, releases, or validates leases; it
        never inspects lease state, creates a DiscoveryRun, starts a heartbeat,
        constructs or invokes a connector, calls the injected clock, updates
        source health, or performs any database write. ``eligible=True`` only
        means the row is currently active and has complete board configuration;
        it does not imply lease availability or discovery success.
        """
        if source_id is not None and not isinstance(source_id, uuid.UUID):
            raise TypeError("source_id must be a uuid.UUID or None.")

        session = self._session_factory()
        try:
            if source_id is None:
                stmt = select(JobSource).order_by(
                    JobSource.ats_provider.asc(),
                    JobSource.api_region.asc(),
                    JobSource.board_identifier.asc(),
                    JobSource.id.asc(),
                )
                rows = list(session.execute(stmt).scalars().all())
            else:
                row = session.get(JobSource, source_id)
                if row is None:
                    raise DiscoverySourceNotFoundError(
                        f"JobSource {source_id} was not found."
                    )
                rows = [row]
            previews = tuple(_preview_from_source_row(row) for row in rows)
        finally:
            session.close()

        sources_eligible = sum(1 for item in previews if item.eligible)
        return DiscoveryPreviewSummary(
            sources_considered=len(previews),
            sources_eligible=sources_eligible,
            sources_ineligible=len(previews) - sources_eligible,
            results=previews,
        )

    # -- source selection --------------------------------------------------

    def _select_active_board_sources(self) -> list[_SourceSnapshot]:
        session = self._session_factory()
        try:
            stmt = (
                select(JobSource)
                .where(JobSource.is_active.is_(True))
                .where(JobSource.board_identifier.is_not(None))
                .order_by(
                    JobSource.ats_provider.asc(),
                    JobSource.api_region.asc(),
                    JobSource.board_identifier.asc(),
                )
            )
            rows = list(session.execute(stmt).scalars().all())
            snapshots: list[_SourceSnapshot] = []
            for row in rows:
                snapshot = _snapshot_from_source_row(row)
                if snapshot is not None:
                    snapshots.append(snapshot)
            return snapshots
        finally:
            session.close()

    def _load_source_snapshot(self, source_id: uuid.UUID) -> _SourceSnapshot:
        session = self._session_factory()
        try:
            row = session.get(JobSource, source_id)
            if row is None:
                raise DiscoverySourceNotFoundError(
                    f"JobSource {source_id} was not found."
                )
            snapshot = _snapshot_from_source_row(row)
            if snapshot is None:
                raise SourceNotDiscoverableError(
                    f"JobSource {source_id} is missing required board configuration."
                )
            return snapshot
        finally:
            session.close()

    # -- result construction ----------------------------------------------

    @staticmethod
    def _make_result(
        snapshot: _SourceSnapshot,
        *,
        run_id: Optional[uuid.UUID],
        status: str,
        fetched: int = 0,
        inserted: int = 0,
        updated: int = 0,
        skipped: int = 0,
        failed: int = 0,
        error: Optional[str] = None,
        cleanup_error: Optional[str] = None,
    ) -> DiscoverySourceResult:
        return DiscoverySourceResult(
            source_id=snapshot.source_id,
            ats_provider=snapshot.ats_provider,
            api_region=snapshot.api_region,
            board_identifier=snapshot.board_identifier,
            run_id=run_id,
            status=status,
            fetched=fetched,
            inserted=inserted,
            updated=updated,
            skipped=skipped,
            failed=failed,
            error=error,
            cleanup_error=cleanup_error,
        )

    @staticmethod
    def _build_metadata(
        snapshot: _SourceSnapshot,
        *,
        connector_succeeded: bool,
        fencing_version: int,
        unattempted_count: int,
        terminal_failure: Optional[TerminalFailureReason] = None,
        cleanup_failed: bool = False,
        cleanup_error: Optional[str] = None,
        finalization_failed: bool = False,
        interrupted: bool = False,
        counts_complete: Optional[bool] = None,
    ) -> dict[str, object]:
        metadata: dict[str, object] = {
            "provider": snapshot.ats_provider,
            "api_region": snapshot.api_region,
            "board_identifier": snapshot.board_identifier,
            "connector_succeeded": connector_succeeded,
            "fencing_version": int(fencing_version),
            "unattempted_count": int(unattempted_count),
            "lease_lost": terminal_failure is TerminalFailureReason.LEASE_LOST,
            "heartbeat_failed": terminal_failure is TerminalFailureReason.HEARTBEAT_FAILED,
            "source_inactive": terminal_failure is TerminalFailureReason.SOURCE_INACTIVE,
            "source_configuration_changed": (
                terminal_failure is TerminalFailureReason.SOURCE_CONFIGURATION_CHANGED
            ),
            "validation_failed": terminal_failure is TerminalFailureReason.VALIDATION_FAILED,
            "cleanup_failed": bool(cleanup_failed),
        }
        if terminal_failure is not None:
            metadata["terminal_failure"] = terminal_failure.value
        if cleanup_error is not None:
            metadata["cleanup_error"] = cleanup_error
        if finalization_failed:
            metadata["finalization_failed"] = True
        if interrupted:
            metadata["interrupted"] = True
        if counts_complete is not None:
            metadata["counts_complete"] = bool(counts_complete)
        return metadata

    # -- per-source execution ---------------------------------------------

    def _safe_discover_one(
        self,
        snapshot: _SourceSnapshot,
        batch_id: uuid.UUID,
        *,
        dispatch_context: Optional[_DispatchContext] = None,
    ) -> DiscoverySourceResult:
        try:
            if dispatch_context is None:
                return self._discover_one_source(snapshot, batch_id)
            return self._discover_one_source(
                snapshot,
                batch_id,
                dispatch_context=dispatch_context,
            )
        except Exception as exc:
            logger.warning(
                "Unexpected board discovery failure for source %s: %s",
                snapshot.source_id,
                type(exc).__name__,
            )
            return self._make_result(
                snapshot,
                run_id=None,
                status="failed",
                error=type(exc).__name__,
            )

    @staticmethod
    def _grant_matches_snapshot(
        grant: LeaseGrant, snapshot: _SourceSnapshot
    ) -> bool:
        grant_provider = (grant.ats_provider or "").strip().lower()
        grant_region = _normalize_api_region(grant.api_region)
        grant_board = (grant.board_identifier or "").strip()
        grant_company = _clean_optional_str(grant.company_name) or ""
        return (
            grant_provider == snapshot.ats_provider
            and grant_region == snapshot.api_region
            and grant_board == snapshot.board_identifier
            and grant_company == snapshot.company_name
        )

    def _make_heartbeat(self, grant: LeaseGrant) -> SourceLeaseHeartbeat:
        heartbeat = SourceLeaseHeartbeat(
            self._lease_service,
            grant,
            interval_seconds=self._heartbeat_interval_seconds,
            join_timeout_seconds=self._heartbeat_join_timeout_seconds,
            thread_name=f"jobsprint-lease-heartbeat-{grant.source_id}",
        )
        # Registration must succeed before the heartbeat can be started. Any
        # operational failure or shutdown signal propagates so an unregistered
        # heartbeat can never be started silently.
        with self._heartbeat_lock:
            self._live_heartbeats.add(heartbeat)
        return heartbeat

    def _forget_heartbeat(self, heartbeat: SourceLeaseHeartbeat) -> None:
        """Drop a heartbeat whose termination has been confirmed."""
        try:
            with self._heartbeat_lock:
                self._live_heartbeats.discard(heartbeat)
        except Exception:
            # Operational registry cleanup failure is not silent. The
            # heartbeat was already confirmed stopped, so has_live_heartbeats
            # still observes it as not alive; a shutdown signal (BaseException)
            # is not caught here and propagates unchanged.
            logger.warning(
                "Could not remove a stopped discovery lease heartbeat from the "
                "service registry."
            )

    def _discover_one_source(
        self,
        snapshot: _SourceSnapshot,
        batch_id: uuid.UUID,
        *,
        dispatch_context: Optional[_DispatchContext] = None,
    ) -> DiscoverySourceResult:
        # The BaseException boundary starts before acquisition so there is no
        # gap after a returned outcome is assigned. If acquire itself raises a
        # BaseException after committing ownership but before returning a
        # grant, ``outcome`` is still None: no grant is in hand, so cleanup
        # cannot identify or release it and recovery relies on lease TTL
        # expiry plus later reconciliation. No grant or run id is invented.
        outcome = None
        lifecycle: Optional[_DiscoveryLifecycleState] = None
        acquisition_attempted = False
        try:
            try:
                acquisition_attempted = True
                if dispatch_context is None:
                    outcome = self._lease_service.acquire_manual(
                        snapshot.source_id
                    )
                else:
                    outcome = self._lease_service.acquire(snapshot.source_id)
            except Exception:
                return self._make_result(
                    snapshot,
                    run_id=None,
                    status="failed",
                    error="AcquisitionFailed",
                )

            if outcome.status in _ACQUIRE_SKIPPED_ERRORS:
                if dispatch_context is not None and outcome.status in (
                    "source_inactive",
                    "source_not_found",
                ):
                    # Deterministic skip: release the claim conditionally.
                    # AlreadyLeased and transient failures leave the claim for
                    # the legitimate delivery or expiry handling.
                    self._release_claim_safely(
                        dispatch_context, snapshot.source_id
                    )
                return self._make_result(
                    snapshot,
                    run_id=None,
                    status="skipped",
                    error=_ACQUIRE_SKIPPED_ERRORS[outcome.status],
                )

            if outcome.status != "acquired" or outcome.grant is None:
                error_token = _ACQUIRE_FAILED_ERRORS.get(
                    outcome.status, "AcquisitionFailed"
                )
                return self._make_result(
                    snapshot,
                    run_id=None,
                    status="failed",
                    error=error_token,
                )

            grant = outcome.grant
            if grant.source_id != snapshot.source_id:
                # Defensive: never release or persist with a foreign-source grant.
                return self._make_result(
                    snapshot,
                    run_id=None,
                    status="failed",
                    error="AcquisitionFailed",
                )

            lifecycle = _DiscoveryLifecycleState(snapshot, grant)
            return self._run_leased_lifecycle(
                lifecycle,
                batch_id,
                dispatch_context=dispatch_context,
            )
        except BaseException as exc:
            try:
                if lifecycle is not None:
                    self._cleanup_after_base_exception(lifecycle, exc)
                elif (
                    outcome is not None
                    and outcome.status == "acquired"
                    and outcome.grant is not None
                    and outcome.grant.source_id == snapshot.source_id
                ):
                    # BaseException arrived after acquire returned a valid grant
                    # but before the lifecycle state was created. No heartbeat
                    # or run exists yet, so cleanup is exact-grant release only.
                    pre_lifecycle = _DiscoveryLifecycleState(
                        snapshot, outcome.grant
                    )
                    self._cleanup_after_base_exception(pre_lifecycle, exc)
                else:
                    # No grant is in hand. If acquisition was interrupted
                    # before it returned, ownership may have been committed
                    # without the grant becoming visible: record the sanitized
                    # unknown-outcome token (state stays safe_to_dispose when
                    # no heartbeat is alive) and never invent a grant or run.
                    acquisition_issues: tuple[str, ...] = ()
                    if acquisition_attempted and outcome is None:
                        acquisition_issues = (
                            CLEANUP_ISSUE_ACQUISITION_OUTCOME_UNKNOWN,
                        )
                    self._publish_unstarted_cleanup_disposition(
                        snapshot, exc, issues=acquisition_issues
                    )
            except BaseException:
                # Cleanup must never replace the original exception, and the
                # caller must never receive an optimistic disposition.
                logger.warning(
                    "Board discovery BaseException cleanup handler failed for source %s",
                    snapshot.source_id,
                )
                self._publish_unknown_cleanup_disposition(
                    snapshot.source_id, exc
                )
            raise

    def _run_leased_lifecycle(
        self,
        lifecycle: _DiscoveryLifecycleState,
        batch_id: uuid.UUID,
        *,
        dispatch_context: Optional[_DispatchContext] = None,
    ) -> DiscoverySourceResult:
        snapshot = lifecycle.snapshot
        grant = lifecycle.grant
        heartbeat: Optional[SourceLeaseHeartbeat] = None
        run_id: Optional[uuid.UUID] = None
        try:
            if not self._grant_matches_snapshot(grant, snapshot):
                # The original selection snapshot is authoritative. Do not
                # fetch with a mismatched identity; finalize as a failed
                # SourceConfigurationChanged run without health updates.
                lifecycle.run_creation_in_progress = True
                if dispatch_context is not None:
                    run_id, consume_failure = self._begin_dispatch_run(
                        snapshot,
                        lifecycle,
                        dispatch_context,
                        fencing_version=grant.fencing_version,
                    )
                    if consume_failure is not None:
                        return consume_failure
                else:
                    run_id = self._create_running_run(
                        snapshot.source_id,
                        batch_id,
                        fencing_version=grant.fencing_version,
                    )
                    lifecycle.run_id = run_id
                    lifecycle.run_creation_in_progress = False
                    if run_id is None:
                        return self._apply_release(
                            grant,
                            False,
                            self._make_result(
                                snapshot,
                                run_id=None,
                                status="failed",
                                error="RunCreationFailed",
                            ),
                            lifecycle=lifecycle,
                        )
                result = self._finalize_terminal_fallback(
                    snapshot=snapshot,
                    run_id=run_id,
                    grant=grant,
                    reason=TerminalFailureReason.SOURCE_CONFIGURATION_CHANGED,
                    error_message=(
                        TerminalFailureReason.SOURCE_CONFIGURATION_CHANGED.value
                    ),
                    fetched=0,
                    inserted=0,
                    updated=0,
                    skipped=0,
                    failed=0,
                    unattempted_count=0,
                    connector_succeeded=False,
                    lifecycle=lifecycle,
                )
                return self._apply_release(
                    grant, False, result, lifecycle=lifecycle
                )

            # If a BaseException escapes _create_running_run after its commit
            # but before the run id reaches lifecycle.run_id (including before
            # _create_running_run returns), lifecycle.run_id remains None and
            # run_creation_in_progress stays True. Cleanup records the
            # unknown-outcome token, never invents a run id, releases the exact
            # grant only after heartbeat safety is confirmed, and leaves the
            # committed run row ``running`` for future reconciliation.
            lifecycle.run_creation_in_progress = True
            if dispatch_context is not None:
                run_id, consume_failure = self._begin_dispatch_run(
                    snapshot,
                    lifecycle,
                    dispatch_context,
                    fencing_version=grant.fencing_version,
                )
                if consume_failure is not None:
                    return consume_failure
            else:
                run_id = self._create_running_run(
                    snapshot.source_id,
                    batch_id,
                    fencing_version=grant.fencing_version,
                )
                lifecycle.run_id = run_id
                lifecycle.run_creation_in_progress = False
                if run_id is None:
                    return self._apply_release(
                        grant,
                        False,
                        self._make_result(
                            snapshot,
                            run_id=None,
                            status="failed",
                            error="RunCreationFailed",
                        ),
                        lifecycle=lifecycle,
                    )

            heartbeat = self._make_heartbeat(grant)
            lifecycle.heartbeat = heartbeat
            if not heartbeat.start():
                alive = self._stop_and_join_heartbeat(lifecycle, heartbeat)
                result = self._finalize_terminal_fallback(
                    snapshot=snapshot,
                    run_id=run_id,
                    grant=grant,
                    reason=TerminalFailureReason.HEARTBEAT_FAILED,
                    error_message=TerminalFailureReason.HEARTBEAT_FAILED.value,
                    fetched=0,
                    inserted=0,
                    updated=0,
                    skipped=0,
                    failed=0,
                    unattempted_count=0,
                    connector_succeeded=False,
                    cleanup_failed=alive,
                    cleanup_error=(
                        _CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE if alive else None
                    ),
                    lifecycle=lifecycle,
                )
                return self._apply_release(
                    grant, alive, result, lifecycle=lifecycle
                )

            result, heartbeat_alive = self._run_leased_source(
                snapshot, run_id, grant, heartbeat, lifecycle
            )
            return self._apply_release(
                grant, heartbeat_alive, result, lifecycle=lifecycle
            )
        except Exception as exc:
            heartbeat_alive = False
            if heartbeat is not None:
                try:
                    heartbeat_alive = self._stop_and_join_heartbeat(
                        lifecycle, heartbeat
                    )
                except Exception:
                    heartbeat_alive = (
                        lifecycle.heartbeat_stop_join_alive
                        if lifecycle.heartbeat_stop_join_alive is not None
                        else heartbeat.is_alive()
                    )
            reason = (
                heartbeat.terminal_reason if heartbeat is not None else None
            )
            error_token = (
                reason.value if reason is not None else type(exc).__name__
            )
            if run_id is not None:
                try:
                    result = self._finalize_terminal_fallback(
                        snapshot=snapshot,
                        run_id=run_id,
                        grant=grant,
                        reason=reason,
                        error_message=error_token,
                        fetched=0,
                        inserted=0,
                        updated=0,
                        skipped=0,
                        failed=0,
                        unattempted_count=0,
                        connector_succeeded=False,
                        cleanup_failed=heartbeat_alive,
                        cleanup_error=(
                            _CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE
                            if heartbeat_alive else None
                        ),
                        lifecycle=lifecycle,
                    )
                except Exception:
                    result = self._make_result(
                        snapshot,
                        run_id=run_id,
                        status="failed",
                        error=error_token,
                    )
            else:
                result = self._make_result(
                    snapshot,
                    run_id=None,
                    status="failed",
                    error=error_token,
                )
            return self._apply_release(
                grant, heartbeat_alive, result, lifecycle=lifecycle
            )

    def _run_leased_source(
        self,
        snapshot: _SourceSnapshot,
        run_id: uuid.UUID,
        grant: LeaseGrant,
        heartbeat: SourceLeaseHeartbeat,
        lifecycle: _DiscoveryLifecycleState,
    ) -> tuple[DiscoverySourceResult, bool]:
        config = ConnectorSourceConfig(
            ats_provider=snapshot.ats_provider,
            company_name=snapshot.company_name,
            board_identifier=snapshot.board_identifier,
            api_region=snapshot.api_region,
        )

        # Fetch outside any DB session. Progress tracking distinguishes a
        # known between-postings snapshot from a fetch or persistence call
        # whose result (or commit) may still be unknown.
        lifecycle.fetch_in_progress = True
        lifecycle.counts_complete = False
        try:
            connector = self._ingestion.build_connector(
                snapshot.ats_provider, snapshot.api_region
            )
            raw_postings = connector.fetch_postings(config)
            if isinstance(raw_postings, list):
                lifecycle.connector_succeeded = True
                lifecycle.fetched_count = len(raw_postings)
                lifecycle.unattempted_count = len(raw_postings)
            fetch_completed_at = self._clock()
        except Exception as exc:
            lifecycle.fetch_in_progress = False
            lifecycle.fetched_count = 0
            lifecycle.unattempted_count = 0
            lifecycle.counts_complete = True
            retry_after_seconds = (
                exc.retry_after
                if isinstance(exc, ConnectorRateLimitError)
                else None
            )
            retry_after_at = (
                exc.retry_after_at
                if isinstance(exc, ConnectorRateLimitError)
                else None
            )
            alive = self._stop_and_join_heartbeat(lifecycle, heartbeat)
            reason = heartbeat.terminal_reason
            if reason is not None or alive:
                primary_error = reason.value if reason is not None else type(exc).__name__
                cleanup_error = (
                    _CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE if alive else None
                )
                result = self._finalize_terminal_fallback(
                    snapshot=snapshot,
                    run_id=run_id,
                    grant=grant,
                    reason=reason,
                    error_message=primary_error,
                    fetched=0,
                    inserted=0,
                    updated=0,
                    skipped=0,
                    failed=0,
                    unattempted_count=0,
                    connector_succeeded=False,
                    cleanup_failed=alive,
                    cleanup_error=cleanup_error,
                    retry_after_seconds=retry_after_seconds,
                    retry_after_at=retry_after_at,
                    lifecycle=lifecycle,
                )
            else:
                result = self._finalize_fenced(
                    snapshot=snapshot,
                    run_id=run_id,
                    grant=grant,
                    status="failed",
                    fetched=0,
                    inserted=0,
                    updated=0,
                    skipped=0,
                    failed=0,
                    error_class=type(exc).__name__,
                    connector_succeeded=False,
                    fetch_completed_at=None,
                    unattempted_count=0,
                    retry_after_seconds=retry_after_seconds,
                    retry_after_at=retry_after_at,
                    lifecycle=lifecycle,
                )
            return result, alive

        lifecycle.fetch_in_progress = False
        lifecycle.counts_complete = True

        if not isinstance(raw_postings, list):
            alive = self._stop_and_join_heartbeat(lifecycle, heartbeat)
            reason = heartbeat.terminal_reason
            if reason is not None or alive:
                primary_error = (
                    reason.value if reason is not None else "ConnectorValidationError"
                )
                cleanup_error = (
                    _CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE if alive else None
                )
                result = self._finalize_terminal_fallback(
                    snapshot=snapshot,
                    run_id=run_id,
                    grant=grant,
                    reason=reason,
                    error_message=primary_error,
                    fetched=0,
                    inserted=0,
                    updated=0,
                    skipped=0,
                    failed=0,
                    unattempted_count=0,
                    connector_succeeded=False,
                    cleanup_failed=alive,
                    cleanup_error=cleanup_error,
                    lifecycle=lifecycle,
                )
            else:
                result = self._finalize_fenced(
                    snapshot=snapshot,
                    run_id=run_id,
                    grant=grant,
                    status="failed",
                    fetched=0,
                    inserted=0,
                    updated=0,
                    skipped=0,
                    failed=0,
                    error_class="ConnectorValidationError",
                    connector_succeeded=False,
                    fetch_completed_at=None,
                    unattempted_count=0,
                    lifecycle=lifecycle,
                )
            return result, alive

        fetched = len(raw_postings)
        lifecycle.fetched_count = fetched
        lifecycle.inserted_count = 0
        lifecycle.updated_count = 0
        lifecycle.skipped_count = 0
        lifecycle.failed_count = 0
        lifecycle.unattempted_count = fetched
        terminal_reason: Optional[TerminalFailureReason] = None

        for index, raw in enumerate(raw_postings):
            lifecycle.unattempted_count = fetched - index
            if not heartbeat.try_admit_posting():
                terminal_reason = (
                    heartbeat.terminal_reason
                    or TerminalFailureReason.HEARTBEAT_FAILED
                )
                lifecycle.unattempted_count = fetched - index
                break
            lifecycle.persistence_in_progress = True
            lifecycle.counts_complete = False
            lifecycle.unattempted_count = fetched - index - 1
            try:
                result = self._ingestion.persist_discovered_posting(
                    raw,
                    config,
                    source_id=snapshot.source_id,
                    lease_grant=grant,
                    discovered_at=fetch_completed_at,
                )
            except SourceLeaseLostError:
                lifecycle.failed_count += 1
                terminal_reason = TerminalFailureReason.LEASE_LOST
                lifecycle.unattempted_count = fetched - index - 1
                lifecycle.persistence_in_progress = False
                lifecycle.counts_complete = True
                break
            except SourceLeaseValidationError:
                lifecycle.failed_count += 1
                terminal_reason = TerminalFailureReason.VALIDATION_FAILED
                lifecycle.unattempted_count = fetched - index - 1
                lifecycle.persistence_in_progress = False
                lifecycle.counts_complete = True
                break
            except SourceInactiveError:
                lifecycle.failed_count += 1
                terminal_reason = TerminalFailureReason.SOURCE_INACTIVE
                lifecycle.unattempted_count = fetched - index - 1
                lifecycle.persistence_in_progress = False
                lifecycle.counts_complete = True
                break
            except SourceConfigurationChangedError:
                lifecycle.failed_count += 1
                terminal_reason = (
                    TerminalFailureReason.SOURCE_CONFIGURATION_CHANGED
                )
                lifecycle.unattempted_count = fetched - index - 1
                lifecycle.persistence_in_progress = False
                lifecycle.counts_complete = True
                break
            except (
                PostingNormalizationError,
                PostingIdentityConflictError,
                IngestionPersistenceError,
            ):
                lifecycle.failed_count += 1
                lifecycle.unattempted_count = fetched - index - 1
                lifecycle.persistence_in_progress = False
                lifecycle.counts_complete = True
                continue
            except Exception:
                lifecycle.failed_count += 1
                lifecycle.unattempted_count = fetched - index - 1
                lifecycle.persistence_in_progress = False
                lifecycle.counts_complete = True
                continue

            # Progress bookkeeping while persistence_in_progress remains True
            # and counts_complete remains False. If a BaseException interrupts
            # any step below, cleanup keeps the snapshot marked incomplete.
            if result.disposition is PersistenceDisposition.INSERTED:
                lifecycle.inserted_count += 1
            elif result.disposition is PersistenceDisposition.UPDATED:
                lifecycle.updated_count += 1
            elif result.disposition is PersistenceDisposition.SKIPPED:
                lifecycle.skipped_count += 1
            lifecycle.unattempted_count = fetched - index - 1
            lifecycle.persistence_in_progress = False
            lifecycle.counts_complete = True

        alive = self._stop_and_join_heartbeat(lifecycle, heartbeat)
        terminal_reason = _stronger_terminal(
            terminal_reason, heartbeat.terminal_reason
        )
        inserted = lifecycle.inserted_count
        updated = lifecycle.updated_count
        skipped = lifecycle.skipped_count
        failed = lifecycle.failed_count
        unattempted_count = lifecycle.unattempted_count

        if failed == 0:
            status = "completed"
        elif (inserted + updated + skipped) > 0:
            status = "partial"
        else:
            status = "failed"

        error_class: Optional[str] = None
        if status != "completed":
            error_class = (
                "PostingProcessingError" if status == "partial" else "AllPostingsFailed"
            )

        if terminal_reason is not None or alive:
            primary_error = (
                terminal_reason.value
                if terminal_reason is not None
                else (error_class or "CleanupFailed")
            )
            cleanup_error = (
                _CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE if alive else None
            )
            result = self._finalize_terminal_fallback(
                snapshot=snapshot,
                run_id=run_id,
                grant=grant,
                reason=terminal_reason,
                error_message=primary_error,
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                unattempted_count=unattempted_count,
                connector_succeeded=True,
                cleanup_failed=alive,
                cleanup_error=cleanup_error,
                lifecycle=lifecycle,
            )
            return result, alive

        result = self._finalize_fenced(
            snapshot=snapshot,
            run_id=run_id,
            grant=grant,
            status=status,
            fetched=fetched,
            inserted=inserted,
            updated=updated,
            skipped=skipped,
            failed=failed,
            error_class=error_class,
            connector_succeeded=True,
            fetch_completed_at=fetch_completed_at,
            unattempted_count=0,
            lifecycle=lifecycle,
        )
        return result, alive

    # -- release -----------------------------------------------------------

    def _apply_release(
        self,
        grant: LeaseGrant,
        heartbeat_alive: bool,
        result: DiscoverySourceResult,
        *,
        lifecycle: Optional[_DiscoveryLifecycleState] = None,
    ) -> DiscoverySourceResult:
        """Release the lease without ever overwriting the committed result."""
        if heartbeat_alive:
            return replace(
                result,
                cleanup_error=_merge_cleanup_error(
                    result.cleanup_error,
                    _CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE,
                ),
            )
        if lifecycle is not None and lifecycle.finalization_outcome_unknown:
            return replace(
                result,
                cleanup_error=_merge_cleanup_error(
                    result.cleanup_error,
                    _CLEANUP_FINALIZATION_OUTCOME_UNKNOWN,
                ),
            )
        if lifecycle is not None and lifecycle.release_attempted:
            if lifecycle.release_completed:
                return result
            cleanup_token = (
                lifecycle.release_cleanup_error or _CLEANUP_RELEASE_FAILED
            )
            return replace(
                result,
                cleanup_error=_merge_cleanup_error(
                    result.cleanup_error, cleanup_token
                ),
            )
        if lifecycle is not None:
            lifecycle.release_attempted = True
        try:
            outcome = self._lease_service.release(grant)
        except Exception:
            if lifecycle is not None:
                lifecycle.release_cleanup_error = _CLEANUP_RELEASE_FAILED
            return replace(
                result,
                cleanup_error=_merge_cleanup_error(
                    result.cleanup_error, _CLEANUP_RELEASE_FAILED
                ),
            )
        except BaseException:
            if lifecycle is not None:
                lifecycle.release_cleanup_error = _CLEANUP_RELEASE_FAILED
            raise

        status = getattr(outcome, "status", None)
        if status == "released":
            if lifecycle is not None:
                lifecycle.release_completed = True
                lifecycle.release_cleanup_error = None
            return result
        if status == "lease_lost":
            cleanup_token = _CLEANUP_RELEASE_LEASE_LOST
        elif status == "release_failed":
            cleanup_token = _CLEANUP_RELEASE_FAILED
        else:
            cleanup_token = _CLEANUP_RELEASE_FAILED
        if lifecycle is not None:
            lifecycle.release_cleanup_error = cleanup_token
        return replace(
            result,
            cleanup_error=_merge_cleanup_error(
                result.cleanup_error, cleanup_token
            ),
        )

    # -- BaseException lifecycle cleanup ----------------------------------

    def _probe_heartbeat_alive(
        self,
        lifecycle: _DiscoveryLifecycleState,
        heartbeat: SourceLeaseHeartbeat,
    ) -> bool:
        if lifecycle.heartbeat_stop_join_alive is not None:
            return lifecycle.heartbeat_stop_join_alive
        try:
            alive = bool(heartbeat.is_alive())
        except Exception:
            # Fail closed on operational liveness failures: if liveness cannot
            # be established, never release. A shutdown signal propagates.
            alive = True
        lifecycle.heartbeat_stop_join_alive = alive
        return alive

    def _stop_and_join_heartbeat(
        self,
        lifecycle: _DiscoveryLifecycleState,
        heartbeat: SourceLeaseHeartbeat,
    ) -> bool:
        """Invoke stop_and_join at most once for this lifecycle.

        ``SourceLeaseHeartbeat.stop`` is itself idempotent. If
        ``stop_and_join`` raises before returning (including but not limited to
        a BaseException), admission is still closed via ``stop()`` and the
        exception is re-raised; any later cleanup re-entry observes the stored
        liveness instead of issuing a second stop/join.
        """
        if lifecycle.heartbeat_stop_join_attempted:
            return self._probe_heartbeat_alive(lifecycle, heartbeat)
        lifecycle.heartbeat_stop_join_attempted = True
        try:
            alive = bool(heartbeat.stop_and_join())
        except BaseException:
            try:
                heartbeat.stop()
            except BaseException:
                pass
            try:
                lifecycle.heartbeat_stop_join_alive = bool(heartbeat.is_alive())
            except BaseException:
                lifecycle.heartbeat_stop_join_alive = None
            if lifecycle.heartbeat_stop_join_alive is False:
                self._forget_heartbeat(heartbeat)
            raise
        lifecycle.heartbeat_stop_join_alive = alive
        if not alive:
            self._forget_heartbeat(heartbeat)
        return alive

    def _finalize_interrupted_run(
        self,
        lifecycle: _DiscoveryLifecycleState,
        *,
        cleanup_failed: bool = False,
        cleanup_error: Optional[str] = None,
    ) -> tuple[bool, Optional[str]]:
        """Guard-run-only terminalization with a safe interruption token."""
        run_id = lifecycle.run_id
        if run_id is None:
            return False, _CLEANUP_FALLBACK_UPDATE_SKIPPED
        snapshot = lifecycle.snapshot
        counts_complete = bool(
            lifecycle.counts_complete
            and not lifecycle.fetch_in_progress
            and not lifecycle.persistence_in_progress
        )
        metadata = self._build_metadata(
            snapshot,
            connector_succeeded=lifecycle.connector_succeeded,
            fencing_version=lifecycle.grant.fencing_version,
            unattempted_count=lifecycle.unattempted_count,
            terminal_failure=None,
            cleanup_failed=cleanup_failed,
            cleanup_error=cleanup_error,
            interrupted=True,
            counts_complete=counts_complete,
        )
        return self._finalize_run_only(
            snapshot=snapshot,
            run_id=run_id,
            grant=lifecycle.grant,
            finished_at=self._clock(),
            fetched=lifecycle.fetched_count,
            inserted=lifecycle.inserted_count,
            updated=lifecycle.updated_count,
            skipped=lifecycle.skipped_count,
            failed=lifecycle.failed_count,
            error_message=_CLEANUP_INTERRUPTED,
            execution_metadata=metadata,
            lifecycle=lifecycle,
        )

    def _cleanup_after_base_exception(
        self,
        lifecycle: _DiscoveryLifecycleState,
        exc: BaseException,
    ) -> None:
        """Idempotent cleanup for a propagating BaseException.

        Never raises and never overwrites the original exception. The
        heartbeat is stopped/joined before any release; run-only
        terminalization never touches JobSource health and is guarded by
        ``id + status == 'running'``, so an already-terminal run is preserved.
        """
        if lifecycle.base_cleanup_entered:
            # Cleanup already ran (or is still running) for this lifecycle.
            # Re-attach a completed disposition to the newly propagating
            # exception without repeating any cleanup side effect; an
            # in-flight cleanup has none yet and therefore stays fail-closed.
            existing = lifecycle.cleanup_disposition
            if existing is not None:
                self._attach_cleanup_disposition(exc, existing)
            return
        lifecycle.base_cleanup_entered = True
        issues: list[str] = []

        heartbeat = lifecycle.heartbeat
        heartbeat_alive = False
        if heartbeat is not None:
            try:
                heartbeat_alive = self._stop_and_join_heartbeat(
                    lifecycle, heartbeat
                )
            except BaseException:
                heartbeat_alive = self._probe_heartbeat_alive(
                    lifecycle, heartbeat
                )

        if lifecycle.run_id is not None:
            try:
                ok, run_cleanup_token = self._finalize_interrupted_run(
                    lifecycle,
                    cleanup_failed=heartbeat_alive,
                    cleanup_error=(
                        _CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE
                        if heartbeat_alive
                        else None
                    ),
                )
            except BaseException:
                ok = False
                run_cleanup_token = _CLEANUP_FALLBACK_UPDATE_FAILED
            if not ok and run_cleanup_token != _CLEANUP_FALLBACK_UPDATE_SKIPPED:
                issues.append(
                    run_cleanup_token or _CLEANUP_FALLBACK_UPDATE_FAILED
                )
        elif lifecycle.run_creation_in_progress:
            # Run creation was interrupted before any id returned. A running
            # row may already be committed; leave it for reconciliation and
            # never present this shutdown as clean.
            issues.append(CLEANUP_ISSUE_RUN_CREATION_OUTCOME_UNKNOWN)
        if lifecycle.dispatch_consume_outcome_unknown:
            # Dispatch claim consumption may have committed. Always record the
            # dispatch-specific unknown disposition, never only a generic run
            # creation unknown token.
            issues.append(DISPATCH_CONSUME_OUTCOME_UNKNOWN)
        if lifecycle.finalization_outcome_unknown:
            issues.append(_CLEANUP_FINALIZATION_OUTCOME_UNKNOWN)

        if heartbeat_alive:
            issues.append(_CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE)
        elif (
            lifecycle.dispatch_consume_outcome_unknown
            or lifecycle.finalization_outcome_unknown
        ):
            # A commit may have succeeded without its acknowledgement reaching
            # this process. Keep the exact grant for reconciliation/expiry.
            pass
        elif lifecycle.release_attempted:
            if lifecycle.release_cleanup_error is not None:
                issues.append(lifecycle.release_cleanup_error)
            elif not lifecycle.release_completed:
                issues.append(_CLEANUP_RELEASE_FAILED)
        else:
            lifecycle.release_attempted = True
            try:
                outcome = self._lease_service.release(lifecycle.grant)
                status = getattr(outcome, "status", None)
            except BaseException:
                lifecycle.release_cleanup_error = _CLEANUP_RELEASE_FAILED
                issues.append(_CLEANUP_RELEASE_FAILED)
            else:
                if status == "released":
                    lifecycle.release_completed = True
                    lifecycle.release_cleanup_error = None
                elif status == "lease_lost":
                    lifecycle.release_cleanup_error = (
                        _CLEANUP_RELEASE_LEASE_LOST
                    )
                    issues.append(_CLEANUP_RELEASE_LEASE_LOST)
                else:
                    lifecycle.release_cleanup_error = _CLEANUP_RELEASE_FAILED
                    issues.append(_CLEANUP_RELEASE_FAILED)

        if issues:
            self._record_base_exception_cleanup(lifecycle, exc, issues)

        disposition = self._build_cleanup_disposition(
            lifecycle,
            heartbeat_alive=heartbeat_alive,
            issues=issues,
        )
        lifecycle.cleanup_disposition = disposition
        self._last_cleanup_disposition = disposition
        self._attach_cleanup_disposition(exc, disposition)

    def _build_cleanup_disposition(
        self,
        lifecycle: _DiscoveryLifecycleState,
        *,
        heartbeat_alive: bool,
        issues: list[str],
    ) -> DiscoveryCleanupDisposition:
        """Translate cleanup state into a machine-readable disposition.

        The service-wide heartbeat registry is authoritative: a heartbeat that
        is confirmed stopped is removed from it, and any registry inspection
        failure reports a live heartbeat. ``state`` therefore never claims
        ``safe_to_dispose`` while a heartbeat owned by this service may run.
        """
        heartbeat = lifecycle.heartbeat
        service_alive = self.has_live_heartbeats()
        if service_alive:
            state = CLEANUP_STATE_DISPOSAL_BLOCKED
        elif heartbeat is None or heartbeat_alive is False:
            state = CLEANUP_STATE_SAFE_TO_DISPOSE
        else:
            state = CLEANUP_STATE_UNKNOWN
        ordered_issues = tuple(
            dict.fromkeys(issue for issue in issues if issue)
        )
        return DiscoveryCleanupDisposition(
            state=state,
            heartbeat_started=heartbeat is not None,
            heartbeat_alive=(
                bool(heartbeat_alive) if heartbeat is not None else False
            ),
            service_heartbeats_alive=service_alive,
            release_attempted=lifecycle.release_attempted,
            release_completed=lifecycle.release_completed,
            issues=ordered_issues,
            source_id=lifecycle.snapshot.source_id,
            run_id=lifecycle.run_id,
        )

    def _attach_cleanup_disposition(
        self,
        exc: BaseException,
        disposition: DiscoveryCleanupDisposition,
    ) -> None:
        """Attach the disposition to a propagating exception, never replacing it."""
        try:
            setattr(exc, CLEANUP_DISPOSITION_ATTRIBUTE, disposition)
        except BaseException:
            logger.warning(
                "Could not attach discovery cleanup disposition for source %s",
                disposition.source_id,
            )

    def _publish_unstarted_cleanup_disposition(
        self,
        snapshot: _SourceSnapshot,
        exc: BaseException,
        *,
        issues: tuple[str, ...] = (),
    ) -> None:
        """Publish a disposition when no lease grant was ever in hand.

        No heartbeat, run, or grant was created for this source, so the only
        remaining hazard is a heartbeat owned by this service from an earlier
        batch source. Fixed issue tokens may still record ambiguous acquisition
        or other cleanup outcomes without changing disposal state.
        """
        service_alive = self.has_live_heartbeats()
        ordered_issues = tuple(
            dict.fromkeys(issue for issue in issues if issue)
        )
        disposition = DiscoveryCleanupDisposition(
            state=(
                CLEANUP_STATE_DISPOSAL_BLOCKED
                if service_alive
                else CLEANUP_STATE_SAFE_TO_DISPOSE
            ),
            heartbeat_started=False,
            heartbeat_alive=False,
            service_heartbeats_alive=service_alive,
            release_attempted=False,
            release_completed=False,
            issues=ordered_issues,
            source_id=snapshot.source_id,
        )
        self._last_cleanup_disposition = disposition
        self._attach_cleanup_disposition(exc, disposition)

    def _publish_unknown_cleanup_disposition(
        self,
        source_id: uuid.UUID,
        exc: BaseException,
    ) -> None:
        """Fail closed when cleanup itself could not complete."""
        try:
            disposition = DiscoveryCleanupDisposition(
                state=CLEANUP_STATE_UNKNOWN,
                heartbeat_started=False,
                heartbeat_alive=None,
                service_heartbeats_alive=None,
                release_attempted=False,
                release_completed=False,
                source_id=source_id,
            )
            self._last_cleanup_disposition = disposition
            self._attach_cleanup_disposition(exc, disposition)
        except BaseException:
            logger.warning(
                "Could not publish an unknown discovery cleanup disposition "
                "for source %s",
                source_id,
            )

    def _record_base_exception_cleanup(
        self,
        lifecycle: _DiscoveryLifecycleState,
        exc: BaseException,
        issues: list[str],
    ) -> None:
        ordered_issues: list[str] = []
        for issue in issues:
            if issue and issue not in ordered_issues:
                ordered_issues.append(issue)
        if not ordered_issues:
            return
        cleanup_error = "; ".join(ordered_issues)
        run_suffix = (
            f" run {lifecycle.run_id}" if lifecycle.run_id is not None else ""
        )
        logger.warning(
            "Board discovery BaseException cleanup incomplete for source %s%s: %s",
            lifecycle.snapshot.source_id,
            run_suffix,
            cleanup_error,
        )
        run_id_part = (
            f", run_id={lifecycle.run_id}"
            if lifecycle.run_id is not None
            else ""
        )
        try:
            add_note = getattr(exc, "add_note", None)
            if callable(add_note):
                add_note(
                    "Board discovery BaseException cleanup incomplete "
                    f"(source_id={lifecycle.snapshot.source_id}{run_id_part}): "
                    f"cleanup_error={cleanup_error}"
                )
        except BaseException:
            pass

    # -- run lifecycle -----------------------------------------------------

    _DISPATCH_CONSUME_SKIP_TOKENS = {
        "expired": "DispatchClaimExpired",
        "superseded": "DispatchClaimSuperseded",
        "already_consumed": "DispatchConsumed",
        "released": "DispatchClaimLost",
        "not_found": "DispatchClaimLost",
    }

    def _begin_dispatch_run(
        self,
        snapshot: _SourceSnapshot,
        lifecycle: _DiscoveryLifecycleState,
        dispatch_context: _DispatchContext,
        *,
        fencing_version: int,
    ) -> tuple[Optional[uuid.UUID], Optional[DiscoverySourceResult]]:
        """Start the dispatch run, preserving lease on an unknown outcome."""
        try:
            run_id, skip_token, failure_token = self._create_dispatch_running_run(
                snapshot,
                dispatch_context,
                fencing_version=fencing_version,
            )
        except BaseException:
            # A BaseException escaping dispatch consumption may follow a
            # committed claim consume and running run insert. Fail closed:
            # mark the dispatch-specific unknown disposition so BaseException
            # cleanup never releases the execution lease.
            lifecycle.run_creation_in_progress = True
            lifecycle.dispatch_consume_outcome_unknown = True
            raise
        if failure_token == DISPATCH_CONSUME_OUTCOME_UNKNOWN:
            # The consume transaction may have committed. Keep
            # run_creation_in_progress and retain the exact execution lease;
            # never release it without a commit acknowledgement.
            lifecycle.dispatch_consume_outcome_unknown = True
            return None, self._make_result(
                snapshot,
                run_id=None,
                status="failed",
                error=DISPATCH_CONSUME_OUTCOME_UNKNOWN,
            )
        lifecycle.run_id = run_id
        lifecycle.run_creation_in_progress = False
        if run_id is None:
            return None, self._apply_release(
                lifecycle.grant,
                False,
                self._make_dispatch_run_rejection_result(
                    snapshot,
                    skip_token=skip_token,
                    failure_token=failure_token,
                ),
                lifecycle=lifecycle,
            )
        return run_id, None

    def _create_dispatch_running_run(
        self,
        snapshot: _SourceSnapshot,
        dispatch_context: _DispatchContext,
        *,
        fencing_version: int,
    ) -> tuple[Optional[uuid.UUID], Optional[str], Optional[str]]:
        """Atomically consume the claim and insert the running run.

        Returns ``(run_id, skip_token, failure_token)``. On rejection or a
        definite pre-commit failure no run is inserted and the caller releases
        the exact lease grant. On an unknown commit outcome the failure token
        is ``DispatchConsumeOutcomeUnknown`` and the caller retains the lease.
        An unclassified exception from ``consume_claim_for_run`` is treated as
        an unknown outcome, because the consume transaction may have committed
        before the exception escaped. The token is passed only as an argument
        to the dispatch service and never stored in run metadata or result
        fields.
        """
        try:
            outcome: ConsumeClaimOutcome = (
                dispatch_context.dispatch_service.consume_claim_for_run(
                    snapshot.source_id,
                    dispatch_context.claim_token,
                    dispatch_context.dispatch_version,
                    fencing_version=fencing_version,
                    started_at=self._clock(),
                )
            )
        except Exception:
            # The consume transaction may have committed before this
            # unclassified exception escaped. Never map it to a definite
            # failure that would release the protective execution lease, and
            # never log or return raw exception text or the claim token.
            return None, None, DISPATCH_CONSUME_OUTCOME_UNKNOWN
        if outcome.status == "consumed" and outcome.run_id is not None:
            return outcome.run_id, None, None
        if outcome.status == "consumed":
            # A consumed claim without a run id is ambiguous: a committed run
            # may exist, so fail closed and keep the lease.
            return None, None, DISPATCH_CONSUME_OUTCOME_UNKNOWN
        if outcome.status == "outcome_unknown":
            return None, None, DISPATCH_CONSUME_OUTCOME_UNKNOWN
        skip_token = self._DISPATCH_CONSUME_SKIP_TOKENS.get(outcome.status)
        if skip_token is not None:
            return None, skip_token, None
        if outcome.status == "timeout":
            return None, None, "DispatchConsumeTimeout"
        return None, None, "DispatchConsumeFailed"

    def _make_dispatch_run_rejection_result(
        self,
        snapshot: _SourceSnapshot,
        *,
        skip_token: Optional[str],
        failure_token: Optional[str],
    ) -> DiscoverySourceResult:
        if skip_token is not None:
            return self._make_result(
                snapshot,
                run_id=None,
                status="skipped",
                error=skip_token,
            )
        return self._make_result(
            snapshot,
            run_id=None,
            status="failed",
            error=failure_token or "DispatchConsumeFailed",
        )

    def _create_running_run(
        self,
        source_id: uuid.UUID,
        batch_id: uuid.UUID,
        *,
        fencing_version: int,
    ) -> Optional[uuid.UUID]:
        # Session acquisition is inside the try block so a session-factory
        # failure cannot escape the failure-handling contract.
        session: Optional[Session] = None
        try:
            session = self._session_factory()
            with session.begin():
                run = DiscoveryRun(
                    batch_id=batch_id,
                    source_id=source_id,
                    status="running",
                    started_at=self._clock(),
                    # Persist the lease generation in the same transaction as
                    # the running row. If the commit succeeds but the run id
                    # never reaches the caller, reconciliation can still
                    # distinguish this execution from a later successor.
                    # Lease tokens are deliberately never persisted.
                    execution_metadata={"fencing_version": int(fencing_version)},
                )
                session.add(run)
                session.flush()
                run_id = run.id
            return run_id
        except SQLAlchemyError:
            if session is not None and session.in_transaction():
                session.rollback()
            return None
        except Exception:
            # Session acquisition failures or unexpected errors must not
            # escape; treat as run-creation failure (run_id=None).
            if session is not None and session.in_transaction():
                session.rollback()
            return None
        finally:
            if session is not None:
                session.close()

    def _finalize_run_only(
        self,
        *,
        snapshot: _SourceSnapshot,
        run_id: uuid.UUID,
        grant: Optional[LeaseGrant] = None,
        finished_at: datetime,
        fetched: int,
        inserted: int,
        updated: int,
        skipped: int,
        failed: int,
        error_message: str,
        execution_metadata: dict[str, object],
        lifecycle: Optional[_DiscoveryLifecycleState] = None,
        retry_after_seconds: Optional[float] = None,
        retry_after_at: Optional[datetime] = None,
    ) -> tuple[bool, Optional[str]]:
        """Finalize a run, scheduling it only under an exact live lease."""
        stmt = (
            update(DiscoveryRun)
            .where(
                DiscoveryRun.id == run_id,
                DiscoveryRun.status == "running",
            )
            .values(
                status="failed",
                finished_at=finished_at,
                fetched_count=fetched,
                inserted_count=inserted,
                updated_count=updated,
                skipped_count=skipped,
                failed_count=failed,
                error_message=error_message,
                execution_metadata=execution_metadata,
            )
        )
        session: Optional[Session] = None
        commit_started = False
        try:
            session = self._session_factory()
            session.begin()
            source = None
            db_now = None
            if grant is not None:
                source = self._lease_service.validate_grant(session, grant)
                db_now = self._lock_and_validate_lease(session, grant)
                run = session.execute(
                    select(DiscoveryRun)
                    .where(
                        DiscoveryRun.id == run_id,
                        DiscoveryRun.status == "running",
                    )
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if run is None:
                    session.rollback()
                    return False, _CLEANUP_FALLBACK_UPDATE_SKIPPED
                run.status = "failed"
                run.finished_at = finished_at
                run.fetched_count = fetched
                run.inserted_count = inserted
                run.updated_count = updated
                run.skipped_count = skipped
                run.failed_count = failed
                run.error_message = error_message
                run.execution_metadata = execution_metadata
                self._apply_schedule(
                    source,
                    db_now,
                    succeeded=False,
                    retry_after_seconds=retry_after_seconds,
                    retry_after_at=retry_after_at,
                )
            else:
                result = session.execute(stmt)
                if result.rowcount != 1:
                    session.rollback()
                    return False, _CLEANUP_FALLBACK_UPDATE_SKIPPED
            commit_started = True
            session.commit()
            return True, None
        except SourceLeaseLostError:
            if session is not None and session.in_transaction():
                session.rollback()
            return False, _CLEANUP_FALLBACK_UPDATE_SKIPPED
        except SourceLeaseValidationError:
            if session is not None and session.in_transaction():
                session.rollback()
            return False, _CLEANUP_FALLBACK_UPDATE_SKIPPED
        except SQLAlchemyError:
            if commit_started:
                if lifecycle is not None:
                    lifecycle.finalization_outcome_unknown = True
                return False, _CLEANUP_FINALIZATION_OUTCOME_UNKNOWN
            if session is not None and session.in_transaction():
                session.rollback()
            logger.warning(
                "Run-only fallback failed for run %s", run_id, exc_info=True
            )
            return False, _CLEANUP_FALLBACK_UPDATE_FAILED
        except Exception:
            if commit_started:
                if lifecycle is not None:
                    lifecycle.finalization_outcome_unknown = True
                return False, _CLEANUP_FINALIZATION_OUTCOME_UNKNOWN
            if session is not None and session.in_transaction():
                session.rollback()
            logger.warning(
                "Run-only fallback failed for run %s", run_id, exc_info=True
            )
            return False, _CLEANUP_FALLBACK_UPDATE_FAILED
        except BaseException:
            if commit_started and lifecycle is not None:
                lifecycle.finalization_outcome_unknown = True
            elif session is not None and session.in_transaction():
                session.rollback()
            raise
        finally:
            if session is not None:
                session.close()

    def _finalize_terminal_fallback(
        self,
        *,
        snapshot: _SourceSnapshot,
        run_id: uuid.UUID,
        grant: LeaseGrant,
        reason: Optional[TerminalFailureReason],
        error_message: str,
        fetched: int,
        inserted: int,
        updated: int,
        skipped: int,
        failed: int,
        unattempted_count: int,
        connector_succeeded: bool,
        finished_at: Optional[datetime] = None,
        cleanup_failed: bool = False,
        cleanup_error: Optional[str] = None,
        finalization_failed: bool = False,
        retry_after_seconds: Optional[float] = None,
        retry_after_at: Optional[datetime] = None,
        lifecycle: Optional[_DiscoveryLifecycleState] = None,
    ) -> DiscoverySourceResult:
        if finished_at is None:
            finished_at = self._clock()
        metadata = self._build_metadata(
            snapshot,
            connector_succeeded=connector_succeeded,
            fencing_version=grant.fencing_version,
            unattempted_count=unattempted_count,
            terminal_failure=reason,
            cleanup_failed=cleanup_failed,
            cleanup_error=cleanup_error,
            finalization_failed=finalization_failed,
        )
        _ok, fallback_cleanup_error = self._finalize_run_only(
            snapshot=snapshot,
            run_id=run_id,
            grant=grant,
            finished_at=finished_at,
            fetched=fetched,
            inserted=inserted,
            updated=updated,
            skipped=skipped,
            failed=failed,
            error_message=error_message,
            execution_metadata=metadata,
            lifecycle=lifecycle,
            retry_after_seconds=retry_after_seconds,
            retry_after_at=retry_after_at,
        )
        return self._make_result(
            snapshot,
            run_id=run_id,
            status="failed",
            fetched=fetched,
            inserted=inserted,
            updated=updated,
            skipped=skipped,
            failed=failed,
            error=error_message,
            cleanup_error=_merge_cleanup_error(cleanup_error, fallback_cleanup_error),
        )

    def _apply_finalization(
        self,
        session: Session,
        source: JobSource,
        *,
        snapshot: _SourceSnapshot,
        run_id: uuid.UUID,
        finished_at: datetime,
        status: str,
        fetched: int,
        inserted: int,
        updated: int,
        skipped: int,
        failed: int,
        error_class: Optional[str],
        connector_succeeded: bool,
        fetch_completed_at: Optional[datetime],
        schedule_db_now: datetime,
        retry_after_seconds: Optional[float],
        retry_after_at: Optional[datetime],
        safe_metadata: dict[str, object],
    ) -> Optional[DiscoverySourceResult]:
        """Apply finalization DB changes inside an open transaction.

        ``source`` must be the locked, refreshed JobSource row returned by
        validate_grant() in this same transaction. Returns a
        DiscoverySourceResult for the inactive/identity-changed early-exit
        cases; returns None to signal normal completion. Raises if the run row
        is missing or on any DB error.
        """
        run = session.execute(
            select(DiscoveryRun)
            .where(DiscoveryRun.id == run_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        ).scalar_one_or_none()
        if run is None:
            raise RuntimeError("DiscoveryRun row missing during finalization")

        source_provider = (source.ats_provider or "").strip().lower()
        source_region = _normalize_api_region(source.api_region)
        source_board = (source.board_identifier or "").strip()
        source_company = _clean_optional_str(source.company_name) or ""

        if not source.is_active:
            reason = TerminalFailureReason.SOURCE_INACTIVE
            safe_metadata["source_inactive"] = True
            safe_metadata["terminal_failure"] = reason.value
            run.status = "failed"
            run.finished_at = finished_at
            run.fetched_count = fetched
            run.inserted_count = inserted
            run.updated_count = updated
            run.skipped_count = skipped
            run.failed_count = failed
            run.error_message = reason.value
            run.execution_metadata = safe_metadata
            self._apply_schedule(
                source,
                schedule_db_now,
                succeeded=False,
                retry_after_seconds=retry_after_seconds,
                retry_after_at=retry_after_at,
            )
            return self._make_result(
                snapshot,
                run_id=run_id,
                status="failed",
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                error=reason.value,
            )

        if (
            source_provider != snapshot.ats_provider
            or source_region != snapshot.api_region
            or source_board != snapshot.board_identifier
            or source_company != snapshot.company_name
        ):
            reason = TerminalFailureReason.SOURCE_CONFIGURATION_CHANGED
            safe_metadata["source_configuration_changed"] = True
            safe_metadata["terminal_failure"] = reason.value
            run.status = "failed"
            run.finished_at = finished_at
            run.fetched_count = fetched
            run.inserted_count = inserted
            run.updated_count = updated
            run.skipped_count = skipped
            run.failed_count = failed
            run.error_message = reason.value
            run.execution_metadata = safe_metadata
            self._apply_schedule(
                source,
                schedule_db_now,
                succeeded=False,
                retry_after_seconds=retry_after_seconds,
                retry_after_at=retry_after_at,
            )
            return self._make_result(
                snapshot,
                run_id=run_id,
                status="failed",
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                error=reason.value,
            )

        # Normal finalization.
        run.status = status
        run.finished_at = finished_at
        run.fetched_count = fetched
        run.inserted_count = inserted
        run.updated_count = updated
        run.skipped_count = skipped
        run.failed_count = failed
        run.error_message = error_class
        run.execution_metadata = safe_metadata
        self._apply_schedule(
            source,
            schedule_db_now,
            succeeded=status in ("completed", "partial"),
            retry_after_seconds=retry_after_seconds,
            retry_after_at=retry_after_at,
        )

        source.last_checked_at = finished_at
        if connector_succeeded and fetch_completed_at is not None:
            source.last_success_at = fetch_completed_at
            source.failure_count = 0
        elif not connector_succeeded:
            source.failure_count = int(source.failure_count or 0) + 1
        return None

    def _finalize_fenced(
        self,
        *,
        snapshot: _SourceSnapshot,
        run_id: uuid.UUID,
        grant: LeaseGrant,
        status: str,
        fetched: int,
        inserted: int,
        updated: int,
        skipped: int,
        failed: int,
        error_class: Optional[str],
        connector_succeeded: bool,
        fetch_completed_at: Optional[datetime],
        unattempted_count: int,
        retry_after_seconds: Optional[float] = None,
        retry_after_at: Optional[datetime] = None,
        lifecycle: Optional[_DiscoveryLifecycleState] = None,
    ) -> DiscoverySourceResult:
        finished_at = self._clock()
        safe_metadata = self._build_metadata(
            snapshot,
            connector_succeeded=connector_succeeded,
            fencing_version=grant.fencing_version,
            unattempted_count=unattempted_count,
            terminal_failure=None,
        )

        session: Optional[Session] = None
        finalization_ok = False
        commit_started = False
        finalization_outcome_unknown = False
        early_result: Optional[DiscoverySourceResult] = None
        validation_reason: Optional[TerminalFailureReason] = None
        try:
            session = self._session_factory()
            session.begin()
            # Must be the first DB operation in this transaction.
            source = self._lease_service.validate_grant(session, grant)
            schedule_db_now = self._lock_and_validate_lease(session, grant)
            early_result = self._apply_finalization(
                session,
                source,
                snapshot=snapshot,
                run_id=run_id,
                finished_at=finished_at,
                status=status,
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                error_class=error_class,
                connector_succeeded=connector_succeeded,
                fetch_completed_at=fetch_completed_at,
                schedule_db_now=schedule_db_now,
                retry_after_seconds=retry_after_seconds,
                retry_after_at=retry_after_at,
                safe_metadata=safe_metadata,
            )
            commit_started = True
            session.commit()
            finalization_ok = True
        except SourceLeaseLostError:
            if session is not None and session.in_transaction():
                session.rollback()
            validation_reason = TerminalFailureReason.LEASE_LOST
        except SourceLeaseValidationError:
            if session is not None and session.in_transaction():
                session.rollback()
            validation_reason = TerminalFailureReason.VALIDATION_FAILED
        except SQLAlchemyError:
            if session is not None and session.in_transaction():
                session.rollback()
            finalization_outcome_unknown = commit_started
            finalization_ok = False
        except Exception:
            if session is not None and session.in_transaction():
                session.rollback()
            finalization_outcome_unknown = commit_started
            finalization_ok = False
        except BaseException:
            if commit_started:
                finalization_outcome_unknown = True
                if lifecycle is not None:
                    lifecycle.finalization_outcome_unknown = True
            elif session is not None and session.in_transaction():
                session.rollback()
            raise
        finally:
            if session is not None:
                session.close()

        if finalization_outcome_unknown:
            if lifecycle is not None:
                lifecycle.finalization_outcome_unknown = True
            return self._make_result(
                snapshot,
                run_id=run_id,
                status="failed",
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                error=_CLEANUP_FINALIZATION_OUTCOME_UNKNOWN,
                cleanup_error=_CLEANUP_FINALIZATION_OUTCOME_UNKNOWN,
            )

        if validation_reason is not None:
            return self._finalize_terminal_fallback(
                snapshot=snapshot,
                run_id=run_id,
                grant=grant,
                reason=validation_reason,
                error_message=validation_reason.value,
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                unattempted_count=unattempted_count,
                connector_succeeded=connector_succeeded,
                finished_at=finished_at,
                retry_after_seconds=retry_after_seconds,
                retry_after_at=retry_after_at,
                lifecycle=lifecycle,
            )

        if not finalization_ok:
            return self._finalize_terminal_fallback(
                snapshot=snapshot,
                run_id=run_id,
                grant=grant,
                reason=None,
                error_message="FinalizationFailed",
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                unattempted_count=unattempted_count,
                connector_succeeded=connector_succeeded,
                finished_at=finished_at,
                finalization_failed=True,
                retry_after_seconds=retry_after_seconds,
                retry_after_at=retry_after_at,
                lifecycle=lifecycle,
            )

        if early_result is not None:
            return early_result

        return self._make_result(
            snapshot,
            run_id=run_id,
            status=status,
            fetched=fetched,
            inserted=inserted,
            updated=updated,
            skipped=skipped,
            failed=failed,
            error=error_class,
        )
