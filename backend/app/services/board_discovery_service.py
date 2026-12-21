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
- Run-only fallback updates only DiscoveryRun with
  ``WHERE id = :run_id AND status = 'running'`` and never reads or writes
  JobSource.
- Lock ordering: JobSource -> SourceExecutionLease wherever both are touched.
  Renewal touches only the lease row; release locks JobSource first and then
  conditionally updates the lease.
- Read-only preview performs SELECT-only inspection of registered JobSource rows
  without acquiring or inspecting leases, creating runs, fetching, updating
  health, or otherwise writing.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Callable, Optional
import logging
import uuid

from sqlalchemy import select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.models.job import DiscoveryRun, JobSource
from app.services.connectors.base import (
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
_CLEANUP_RELEASE_SKIPPED_HEARTBEAT_ALIVE = "HeartbeatThreadAlive"
_CLEANUP_RELEASE_LEASE_LOST = "LeaseReleaseLost"
_CLEANUP_RELEASE_FAILED = "LeaseReleaseFailed"


class DiscoverySourceNotFoundError(Exception):
    """Raised when no JobSource exists for the requested source id."""


class SourceNotDiscoverableError(Exception):
    """Raised when a JobSource lacks required board discovery configuration."""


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
    board = (row.board_identifier or "").strip()
    provider = (row.ats_provider or "").strip().lower()
    region = _normalize_api_region(row.api_region)
    company = _clean_optional_str(row.company_name) or ""
    if not board or not provider or not company:
        return None
    return _SourceSnapshot(
        source_id=row.id,
        ats_provider=provider,
        api_region=region,
        board_identifier=board,
        company_name=company,
    )


def _preview_from_source_row(row: JobSource) -> SourceDiscoveryPreview:
    """Build a static preview using the batch snapshot eligibility predicate."""
    snapshot = _snapshot_from_source_row(row)
    is_active = bool(row.is_active)

    if snapshot is not None:
        ats_provider: Optional[str] = snapshot.ats_provider
        api_region: Optional[str] = snapshot.api_region
        board_identifier: Optional[str] = snapshot.board_identifier
        company_name: Optional[str] = snapshot.company_name
    else:
        ats_provider = _clean_optional_str(row.ats_provider)
        if ats_provider is not None:
            ats_provider = ats_provider.lower()
        api_region = _normalize_api_region(row.api_region)
        board_identifier = _clean_optional_str(row.board_identifier)
        company_name = _clean_optional_str(row.company_name)

    if not is_active:
        eligible = False
        reason: Optional[str] = "SourceInactive"
    elif snapshot is None:
        eligible = False
        reason = "SourceNotDiscoverable"
    else:
        eligible = True
        reason = None

    return SourceDiscoveryPreview(
        source_id=row.id,
        ats_provider=ats_provider,
        api_region=api_region,
        board_identifier=board_identifier,
        company_name=company_name,
        is_active=is_active,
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
        self._clock = clock
        self._heartbeat_interval_seconds = interval
        self._cleanup_margin_seconds = margin
        self._heartbeat_join_timeout_seconds = max_renewal_operation_seconds + margin

    # -- public entry points -----------------------------------------------

    def discover_source(self, source_id: uuid.UUID) -> DiscoverySourceResult:
        if not isinstance(source_id, uuid.UUID):
            raise TypeError("source_id must be a uuid.UUID.")
        snapshot = self._load_source_snapshot(source_id)
        batch_id = uuid.uuid4()
        return self._safe_discover_one(snapshot, batch_id)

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
        return metadata

    # -- per-source execution ---------------------------------------------

    def _safe_discover_one(
        self,
        snapshot: _SourceSnapshot,
        batch_id: uuid.UUID,
    ) -> DiscoverySourceResult:
        try:
            return self._discover_one_source(snapshot, batch_id)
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
        return SourceLeaseHeartbeat(
            self._lease_service,
            grant,
            interval_seconds=self._heartbeat_interval_seconds,
            join_timeout_seconds=self._heartbeat_join_timeout_seconds,
            thread_name=f"jobsprint-lease-heartbeat-{grant.source_id}",
        )

    def _discover_one_source(
        self,
        snapshot: _SourceSnapshot,
        batch_id: uuid.UUID,
    ) -> DiscoverySourceResult:
        try:
            outcome = self._lease_service.acquire(snapshot.source_id)
        except Exception:
            return self._make_result(
                snapshot,
                run_id=None,
                status="failed",
                error="AcquisitionFailed",
            )

        if outcome.status in _ACQUIRE_SKIPPED_ERRORS:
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

        heartbeat: Optional[SourceLeaseHeartbeat] = None
        run_id: Optional[uuid.UUID] = None
        try:
            if not self._grant_matches_snapshot(grant, snapshot):
                # The original selection snapshot is authoritative. Do not
                # fetch with a mismatched identity; finalize as a failed
                # SourceConfigurationChanged run without health updates.
                run_id = self._create_running_run(snapshot.source_id, batch_id)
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
                )
                return self._apply_release(grant, False, result)

            run_id = self._create_running_run(snapshot.source_id, batch_id)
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
                )

            heartbeat = self._make_heartbeat(grant)
            if not heartbeat.start():
                alive = heartbeat.stop_and_join()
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
                )
                return self._apply_release(grant, alive, result)

            result, heartbeat_alive = self._run_leased_source(
                snapshot, run_id, grant, heartbeat
            )
            return self._apply_release(grant, heartbeat_alive, result)
        except Exception as exc:
            heartbeat_alive = False
            if heartbeat is not None:
                try:
                    heartbeat_alive = heartbeat.stop_and_join()
                except Exception:
                    heartbeat_alive = heartbeat.is_alive()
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
            return self._apply_release(grant, heartbeat_alive, result)

    def _run_leased_source(
        self,
        snapshot: _SourceSnapshot,
        run_id: uuid.UUID,
        grant: LeaseGrant,
        heartbeat: SourceLeaseHeartbeat,
    ) -> tuple[DiscoverySourceResult, bool]:
        config = ConnectorSourceConfig(
            ats_provider=snapshot.ats_provider,
            company_name=snapshot.company_name,
            board_identifier=snapshot.board_identifier,
            api_region=snapshot.api_region,
        )

        # Fetch outside any DB session.
        try:
            connector = self._ingestion.build_connector(
                snapshot.ats_provider, snapshot.api_region
            )
            raw_postings = connector.fetch_postings(config)
            fetch_completed_at = self._clock()
        except Exception as exc:
            alive = heartbeat.stop_and_join()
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
                )
            return result, alive

        if not isinstance(raw_postings, list):
            alive = heartbeat.stop_and_join()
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
                )
            return result, alive

        fetched = len(raw_postings)
        inserted = updated = skipped = failed = 0
        unattempted_count = 0
        terminal_reason: Optional[TerminalFailureReason] = None

        for index, raw in enumerate(raw_postings):
            if not heartbeat.try_admit_posting():
                terminal_reason = (
                    heartbeat.terminal_reason
                    or TerminalFailureReason.HEARTBEAT_FAILED
                )
                unattempted_count = fetched - index
                break
            try:
                result = self._ingestion.persist_discovered_posting(
                    raw,
                    config,
                    source_id=snapshot.source_id,
                    lease_grant=grant,
                    discovered_at=fetch_completed_at,
                )
            except SourceLeaseLostError:
                failed += 1
                terminal_reason = TerminalFailureReason.LEASE_LOST
                unattempted_count = fetched - index - 1
                break
            except SourceLeaseValidationError:
                failed += 1
                terminal_reason = TerminalFailureReason.VALIDATION_FAILED
                unattempted_count = fetched - index - 1
                break
            except SourceInactiveError:
                failed += 1
                terminal_reason = TerminalFailureReason.SOURCE_INACTIVE
                unattempted_count = fetched - index - 1
                break
            except SourceConfigurationChangedError:
                failed += 1
                terminal_reason = TerminalFailureReason.SOURCE_CONFIGURATION_CHANGED
                unattempted_count = fetched - index - 1
                break
            except (
                PostingNormalizationError,
                PostingIdentityConflictError,
                IngestionPersistenceError,
            ):
                failed += 1
                continue
            except Exception:
                failed += 1
                continue

            if result.disposition is PersistenceDisposition.INSERTED:
                inserted += 1
            elif result.disposition is PersistenceDisposition.UPDATED:
                updated += 1
            elif result.disposition is PersistenceDisposition.SKIPPED:
                skipped += 1

        alive = heartbeat.stop_and_join()
        terminal_reason = _stronger_terminal(
            terminal_reason, heartbeat.terminal_reason
        )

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
        )
        return result, alive

    # -- release -----------------------------------------------------------

    def _apply_release(
        self,
        grant: LeaseGrant,
        heartbeat_alive: bool,
        result: DiscoverySourceResult,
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
        try:
            outcome = self._lease_service.release(grant)
        except Exception:
            return replace(
                result,
                cleanup_error=_merge_cleanup_error(
                    result.cleanup_error, _CLEANUP_RELEASE_FAILED
                ),
            )

        status = getattr(outcome, "status", None)
        if status == "released":
            return result
        if status == "lease_lost":
            cleanup_token = _CLEANUP_RELEASE_LEASE_LOST
        elif status == "release_failed":
            cleanup_token = _CLEANUP_RELEASE_FAILED
        else:
            cleanup_token = _CLEANUP_RELEASE_FAILED
        return replace(
            result,
            cleanup_error=_merge_cleanup_error(
                result.cleanup_error, cleanup_token
            ),
        )

    # -- run lifecycle -----------------------------------------------------

    def _create_running_run(
        self, source_id: uuid.UUID, batch_id: uuid.UUID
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
                    execution_metadata={},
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
        finished_at: datetime,
        fetched: int,
        inserted: int,
        updated: int,
        skipped: int,
        failed: int,
        error_message: str,
        execution_metadata: dict[str, object],
    ) -> tuple[bool, Optional[str]]:
        """Update only the current run row, guarded by id + running status."""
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
        try:
            session = self._session_factory()
            with session.begin():
                result = session.execute(stmt)
                if result.rowcount != 1:
                    return False, _CLEANUP_FALLBACK_UPDATE_SKIPPED
            return True, None
        except SQLAlchemyError:
            if session is not None and session.in_transaction():
                session.rollback()
            logger.warning(
                "Run-only fallback failed for run %s", run_id, exc_info=True
            )
            return False, _CLEANUP_FALLBACK_UPDATE_FAILED
        except Exception:
            if session is not None and session.in_transaction():
                session.rollback()
            logger.warning(
                "Run-only fallback failed for run %s", run_id, exc_info=True
            )
            return False, _CLEANUP_FALLBACK_UPDATE_FAILED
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
            finished_at=finished_at,
            fetched=fetched,
            inserted=inserted,
            updated=updated,
            skipped=skipped,
            failed=failed,
            error_message=error_message,
            execution_metadata=metadata,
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
        safe_metadata: dict[str, object],
    ) -> Optional[DiscoverySourceResult]:
        """Apply finalization DB changes inside an open transaction.

        ``source`` must be the locked, refreshed JobSource row returned by
        validate_grant() in this same transaction. Returns a
        DiscoverySourceResult for the inactive/identity-changed early-exit
        cases; returns None to signal normal completion. Raises if the run row
        is missing or on any DB error.
        """
        run = session.get(DiscoveryRun, run_id)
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
        early_result: Optional[DiscoverySourceResult] = None
        validation_reason: Optional[TerminalFailureReason] = None
        try:
            session = self._session_factory()
            with session.begin():
                # Must be the first DB operation in this transaction.
                source = self._lease_service.validate_grant(session, grant)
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
                    safe_metadata=safe_metadata,
                )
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
            finalization_ok = False
        except Exception:
            if session is not None and session.in_transaction():
                session.rollback()
            finalization_ok = False
        finally:
            if session is not None:
                session.close()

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
