"""In-process board discovery for registered ATS sources.

Phase 2.5.3. Discovers postings from active, registered JobSource rows by
calling the existing provider connectors, then normalizing, classifying and
persisting each RawJobPosting through JobIngestionService.

Boundaries honored here:
- No scheduler, worker, leases, outbox, or missing-posting detection.
- Never creates, reactivates, or mutates source health per posting.
- Never clears closed_at on existing postings.
- Never holds a DB session open while performing network requests.
- One DiscoveryRun per source, committed before the connector fetch and
  finalized (with source-health update) in one transaction afterwards.
- Finalization re-verifies the source is still active and that all four
  identity fields (provider, region, board, company) still match the
  snapshot taken during selection.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Optional
import uuid

from sqlalchemy import select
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
    _clean_optional_str,
    _normalize_api_region,
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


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
    status: str  # completed | partial | failed
    fetched: int
    inserted: int
    updated: int
    skipped: int
    failed: int
    error: Optional[str]


@dataclass(frozen=True)
class BoardDiscoverySummary:
    batch_id: uuid.UUID
    started_at: datetime
    finished_at: datetime
    sources_processed: int
    sources_succeeded: int
    sources_failed: int
    results: tuple[DiscoverySourceResult, ...]


class BoardDiscoveryService:
    """Orchestrates board discovery over registered active sources."""

    def __init__(
        self,
        session_factory: Callable[[], Session],
        ingestion_service: JobIngestionService,
        *,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._ingestion = ingestion_service
        self._clock = clock

    # -- public entry point ------------------------------------------------

    def discover_active_sources(self) -> BoardDiscoverySummary:
        batch_id = uuid.uuid4()
        started_at = self._clock()

        snapshots = self._select_active_board_sources()

        results: list[DiscoverySourceResult] = []
        for snapshot in snapshots:
            result = self._discover_one_source(snapshot, batch_id)
            results.append(result)

        finished_at = self._clock()
        succeeded = sum(1 for r in results if r.status in ("completed", "partial"))
        failed = sum(1 for r in results if r.status == "failed")
        return BoardDiscoverySummary(
            batch_id=batch_id,
            started_at=started_at,
            finished_at=finished_at,
            sources_processed=len(results),
            sources_succeeded=succeeded,
            sources_failed=failed,
            results=tuple(results),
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
                board = (row.board_identifier or "").strip()
                provider = (row.ats_provider or "").strip().lower()
                region = _normalize_api_region(row.api_region)
                company = _clean_optional_str(row.company_name) or ""
                if not board or not provider or not company:
                    continue
                snapshots.append(
                    _SourceSnapshot(
                        source_id=row.id,
                        ats_provider=provider,
                        api_region=region,
                        board_identifier=board,
                        company_name=company,
                    )
                )
            return snapshots
        finally:
            session.close()

    # -- per-source execution ---------------------------------------------

    def _discover_one_source(
        self,
        snapshot: _SourceSnapshot,
        batch_id: uuid.UUID,
    ) -> DiscoverySourceResult:
        run_id = self._create_running_run(snapshot.source_id, batch_id)
        if run_id is None:
            return DiscoverySourceResult(
                source_id=snapshot.source_id,
                ats_provider=snapshot.ats_provider,
                api_region=snapshot.api_region,
                board_identifier=snapshot.board_identifier,
                run_id=None,
                status="failed",
                fetched=0,
                inserted=0,
                updated=0,
                skipped=0,
                failed=0,
                error="RunCreationFailed",
            )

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
            return self._finalize_failed(
                snapshot=snapshot,
                run_id=run_id,
                error_class=type(exc).__name__,
                fetched=0,
                inserted=0,
                updated=0,
                skipped=0,
                failed=0,
                fetch_completed_at=None,
            )

        if not isinstance(raw_postings, list):
            return self._finalize_failed(
                snapshot=snapshot,
                run_id=run_id,
                error_class="ConnectorValidationError",
                fetched=0,
                inserted=0,
                updated=0,
                skipped=0,
                failed=0,
                fetch_completed_at=None,
            )

        fetched = len(raw_postings)
        inserted = updated = skipped = failed = 0

        for raw in raw_postings:
            try:
                result = self._ingestion.persist_discovered_posting(
                    raw,
                    config,
                    source_id=snapshot.source_id,
                    discovered_at=fetch_completed_at,
                )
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

        return self._finalize(
            snapshot=snapshot,
            run_id=run_id,
            status=status,
            fetched=fetched,
            inserted=inserted,
            updated=updated,
            skipped=skipped,
            failed=failed,
            error_class=error_class,
            connector_succeeded=True,
            fetch_completed_at=fetch_completed_at,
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

    def _finalize_failed(
        self,
        *,
        snapshot: _SourceSnapshot,
        run_id: uuid.UUID,
        error_class: str,
        fetched: int,
        inserted: int,
        updated: int,
        skipped: int,
        failed: int,
        fetch_completed_at: Optional[datetime],
    ) -> DiscoverySourceResult:
        return self._finalize(
            snapshot=snapshot,
            run_id=run_id,
            status="failed",
            fetched=fetched,
            inserted=inserted,
            updated=updated,
            skipped=skipped,
            failed=failed,
            error_class=error_class,
            connector_succeeded=False,
            fetch_completed_at=fetch_completed_at,
        )

    def _apply_finalization(
        self,
        session: Session,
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

        Returns a DiscoverySourceResult for the inactive/identity-changed
        early-exit cases; returns None to signal normal completion.
        Raises if the run or source rows are missing, or on any DB error.
        """
        run = session.get(DiscoveryRun, run_id)
        if run is None:
            raise RuntimeError("DiscoveryRun row missing during finalization")

        source = session.get(JobSource, snapshot.source_id)
        if source is None:
            raise RuntimeError("JobSource row missing during finalization")

        # Re-verify active status and identity at finalization.
        source_provider = (source.ats_provider or "").strip().lower()
        source_region = _normalize_api_region(source.api_region)
        source_board = (source.board_identifier or "").strip()
        source_company = _clean_optional_str(source.company_name) or ""

        if not source.is_active:
            run.status = "failed"
            run.finished_at = finished_at
            run.fetched_count = fetched
            run.inserted_count = inserted
            run.updated_count = updated
            run.skipped_count = skipped
            run.failed_count = failed
            run.error_message = "SourceInactive"
            run.execution_metadata = safe_metadata
            return DiscoverySourceResult(
                source_id=snapshot.source_id,
                ats_provider=snapshot.ats_provider,
                api_region=snapshot.api_region,
                board_identifier=snapshot.board_identifier,
                run_id=run_id,
                status="failed",
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                error="SourceInactive",
            )

        if (
            source_provider != snapshot.ats_provider
            or source_region != snapshot.api_region
            or source_board != snapshot.board_identifier
            or source_company != snapshot.company_name
        ):
            run.status = "failed"
            run.finished_at = finished_at
            run.fetched_count = fetched
            run.inserted_count = inserted
            run.updated_count = updated
            run.skipped_count = skipped
            run.failed_count = failed
            run.error_message = "SourceConfigurationChanged"
            run.execution_metadata = safe_metadata
            return DiscoverySourceResult(
                source_id=snapshot.source_id,
                ats_provider=snapshot.ats_provider,
                api_region=snapshot.api_region,
                board_identifier=snapshot.board_identifier,
                run_id=run_id,
                status="failed",
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                error="SourceConfigurationChanged",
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

    def _finalize(
        self,
        *,
        snapshot: _SourceSnapshot,
        run_id: uuid.UUID,
        status: str,
        fetched: int,
        inserted: int,
        updated: int,
        skipped: int,
        failed: int,
        error_class: Optional[str],
        connector_succeeded: bool,
        fetch_completed_at: Optional[datetime],
    ) -> DiscoverySourceResult:
        finished_at = self._clock()
        safe_metadata: dict[str, object] = {
            "provider": snapshot.ats_provider,
            "api_region": snapshot.api_region,
            "board_identifier": snapshot.board_identifier,
            "connector_succeeded": connector_succeeded,
        }

        session: Optional[Session] = None
        finalization_ok = False
        early_result: Optional[DiscoverySourceResult] = None
        try:
            session = self._session_factory()
            with session.begin():
                early_result = self._apply_finalization(
                    session,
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

        if not finalization_ok:
            return DiscoverySourceResult(
                source_id=snapshot.source_id,
                ats_provider=snapshot.ats_provider,
                api_region=snapshot.api_region,
                board_identifier=snapshot.board_identifier,
                run_id=run_id,
                status="failed",
                fetched=fetched,
                inserted=inserted,
                updated=updated,
                skipped=skipped,
                failed=failed,
                error="FinalizationFailed",
            )

        if early_result is not None:
            return early_result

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
            error=error_class,
        )
