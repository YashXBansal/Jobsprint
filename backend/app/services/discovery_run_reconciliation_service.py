"""Phase 2.5.6 Unit 3 — stale DiscoveryRun reconciliation.

The run age is used only to select candidates. Reconciliation is authorized by
locking the source and its lease in the same order used by lease acquisition,
then comparing the run's persisted fencing generation with the lease row.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
from typing import Callable, Literal, Optional
import uuid

from sqlalchemy import and_, func, or_, select, text, update
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.models.job import DiscoveryRun, JobSource, SourceExecutionLease
from app.services.discovery_schedule_policy import DiscoverySchedulePolicy

logger = logging.getLogger(__name__)

_DEFAULT_BATCH_SIZE = 100
_MAX_BATCH_SIZE = 500
_DEFAULT_STATEMENT_TIMEOUT_MS = 5_000
_DEFAULT_LOCK_TIMEOUT_MS = 2_000

_RECONCILED_ERROR = "ReconciledStaleRun"
_MAX_UTC_DATETIME = datetime.max.replace(tzinfo=timezone.utc)

ReconciliationDisposition = Literal["reconciled", "deferred", "skipped", "failed"]


@dataclass(frozen=True)
class DiscoveryRunReconciliationItem:
    run_id: uuid.UUID
    source_id: uuid.UUID
    disposition: ReconciliationDisposition
    reason: str


@dataclass(frozen=True)
class DiscoveryRunReconciliationCursor:
    started_at: datetime
    run_id: uuid.UUID


@dataclass(frozen=True)
class DiscoveryRunReconciliationSummary:
    stale_before: datetime
    candidate_count: int
    reconciled_count: int
    deferred_count: int
    skipped_count: int
    failed_count: int
    items: tuple[DiscoveryRunReconciliationItem, ...]
    next_cursor: Optional[DiscoveryRunReconciliationCursor]


@dataclass(frozen=True)
class _LeaseSnapshot:
    is_owned: bool
    lease_expires_at: Optional[datetime]
    fencing_version: int


def _database_now(session: Session) -> datetime:
    """Return the database clock value used for lease-expiry decisions."""
    if session.bind.dialect.name == "postgresql":
        return session.execute(select(func.clock_timestamp())).scalar_one()
    return session.execute(select(func.current_timestamp())).scalar_one()


def _is_aware(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


def _is_timeout_error(exc: BaseException) -> bool:
    original = getattr(exc, "orig", None)
    for attribute in ("pgcode", "sqlstate"):
        state = getattr(original, attribute, None)
        if state in {"55P03", "57014"}:
            return True
    message = str(original or exc).lower()
    return "lock timeout" in message or "statement timeout" in message


def _lease_snapshot(row: object) -> Optional[_LeaseSnapshot]:
    """Validate the all-null/all-populated lease shape; fail closed otherwise."""
    try:
        worker_id, lease_token, lease_expires_at, heartbeat_at, fencing_version = row  # type: ignore[misc]
    except (TypeError, ValueError):
        return None

    ownership_fields = (worker_id, lease_token, lease_expires_at, heartbeat_at)
    all_empty = all(value is None for value in ownership_fields)
    all_populated = all(value is not None for value in ownership_fields)
    if not (all_empty or all_populated):
        return None
    if all_populated and (
        not isinstance(worker_id, str)
        or not worker_id.strip()
        or not isinstance(lease_token, str)
        or not lease_token
        or not isinstance(lease_expires_at, datetime)
        or not isinstance(heartbeat_at, datetime)
    ):
        return None
    if type(fencing_version) is not int or fencing_version < 0:
        return None

    return _LeaseSnapshot(
        is_owned=all_populated,
        lease_expires_at=lease_expires_at,
        fencing_version=fencing_version,
    )


def _run_fencing_version(metadata: object) -> tuple[bool, Optional[int]]:
    """Return (valid, generation); a missing key denotes a legacy run."""
    if not isinstance(metadata, dict):
        return False, None
    if "fencing_version" not in metadata:
        return True, None
    value = metadata.get("fencing_version")
    if type(value) is not int or value <= 0:
        return False, None
    return True, value


class DiscoveryRunReconciliationService:
    """Safely terminalize abandoned ``running`` discovery runs.

    The caller supplies an explicit UTC-aware cutoff. ``stale_before`` only
    selects old candidates; a candidate is changed only after the source and
    lease locks establish that its lease generation is no longer current.

    Lock order is always ``JobSource`` -> ``SourceExecutionLease`` ->
    ``DiscoveryRun``. The service never releases a lease or updates source
    health.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session],
        *,
        statement_timeout_ms: int = _DEFAULT_STATEMENT_TIMEOUT_MS,
        lock_timeout_ms: int = _DEFAULT_LOCK_TIMEOUT_MS,
        schedule_policy: Optional[DiscoverySchedulePolicy] = None,
    ) -> None:
        if not callable(session_factory):
            raise ValueError("session_factory must be callable.")
        if type(statement_timeout_ms) is not int or statement_timeout_ms <= 0:
            raise ValueError("statement_timeout_ms must be a positive integer.")
        if type(lock_timeout_ms) is not int or lock_timeout_ms <= 0:
            raise ValueError("lock_timeout_ms must be a positive integer.")
        self._session_factory = session_factory
        self._schedule_policy = (
            schedule_policy or DiscoverySchedulePolicy.from_settings()
        )
        self._statement_timeout_ms = statement_timeout_ms
        self._lock_timeout_ms = lock_timeout_ms

    def reconcile_stale_runs(
        self,
        *,
        stale_before: datetime,
        limit: int = _DEFAULT_BATCH_SIZE,
        cursor: Optional[DiscoveryRunReconciliationCursor] = None,
        source_id: Optional[uuid.UUID] = None,
    ) -> DiscoveryRunReconciliationSummary:
        """Reconcile at most ``limit`` old running rows.

        ``stale_before`` must be timezone-aware. A strict ``started_at < cutoff``
        predicate is used. Each candidate is processed in its own transaction,
        so one failure does not roll back earlier successful reconciliations.
        """
        if not isinstance(stale_before, datetime) or not _is_aware(stale_before):
            raise ValueError("stale_before must be a timezone-aware datetime.")
        if type(limit) is not int or not 1 <= limit <= _MAX_BATCH_SIZE:
            raise ValueError(f"limit must be an integer between 1 and {_MAX_BATCH_SIZE}.")

        if source_id is not None and not isinstance(source_id, uuid.UUID):
            raise ValueError("source_id must be a UUID.")

        stale_before = stale_before.astimezone(timezone.utc)
        if cursor is not None:
            if not isinstance(cursor, DiscoveryRunReconciliationCursor):
                raise ValueError("cursor must be a DiscoveryRunReconciliationCursor.")
            if (
                not isinstance(cursor.run_id, uuid.UUID)
                or not isinstance(cursor.started_at, datetime)
                or not _is_aware(cursor.started_at)
            ):
                raise ValueError("cursor must contain a UUID and timezone-aware started_at.")
            cursor = DiscoveryRunReconciliationCursor(
                started_at=cursor.started_at.astimezone(timezone.utc),
                run_id=cursor.run_id,
            )

        candidates = self._load_candidates(
            stale_before=stale_before,
            limit=limit,
            cursor=cursor,
            source_id=source_id,
        )
        items = tuple(
            self._reconcile_candidate(run_id, source_id, stale_before)
            for run_id, source_id, _started_at in candidates
        )
        next_cursor = None
        if candidates:
            last_run_id, _last_source_id, last_started_at = candidates[-1]
            next_cursor = DiscoveryRunReconciliationCursor(
                started_at=(
                    last_started_at.replace(tzinfo=timezone.utc)
                    if last_started_at.tzinfo is None
                    else last_started_at.astimezone(timezone.utc)
                ),
                run_id=last_run_id,
            )

        return DiscoveryRunReconciliationSummary(
            stale_before=stale_before,
            candidate_count=len(candidates),
            reconciled_count=sum(item.disposition == "reconciled" for item in items),
            deferred_count=sum(item.disposition == "deferred" for item in items),
            skipped_count=sum(item.disposition == "skipped" for item in items),
            failed_count=sum(item.disposition == "failed" for item in items),
            items=items,
            next_cursor=next_cursor,
        )

    def _load_candidates(
        self,
        *,
        stale_before: datetime,
        limit: int,
        cursor: Optional[DiscoveryRunReconciliationCursor],
        source_id: Optional[uuid.UUID] = None,
    ) -> list[tuple[uuid.UUID, uuid.UUID, datetime]]:
        session: Optional[Session] = None
        try:
            session = self._session_factory()
            predicates = [
                DiscoveryRun.status == "running",
                DiscoveryRun.started_at < stale_before,
            ]
            if source_id is not None:
                predicates.append(DiscoveryRun.source_id == source_id)
            if cursor is not None:
                predicates.append(
                    or_(
                        DiscoveryRun.started_at > cursor.started_at,
                        and_(
                            DiscoveryRun.started_at == cursor.started_at,
                            DiscoveryRun.id > cursor.run_id,
                        ),
                    )
                )
            with session.begin():
                self._apply_timeouts(session)
                rows = session.execute(
                    select(DiscoveryRun.id, DiscoveryRun.source_id, DiscoveryRun.started_at)
                    .where(*predicates)
                    .order_by(DiscoveryRun.started_at.asc(), DiscoveryRun.id.asc())
                    .limit(limit)
                ).all()
            return [(row[0], row[1], row[2]) for row in rows]
        finally:
            if session is not None:
                try:
                    session.close()
                except Exception:
                    logger.warning("Failed to close candidate-query session.")

    def _apply_timeouts(self, session: Session) -> None:
        if session.bind.dialect.name != "postgresql":
            return
        # Values are validated positive integers in __init__, not user SQL.
        session.execute(
            text(f"SET LOCAL statement_timeout = '{self._statement_timeout_ms}ms'")
        )
        session.execute(text(f"SET LOCAL lock_timeout = '{self._lock_timeout_ms}ms'"))

    def _reconcile_candidate(
        self,
        run_id: uuid.UUID,
        source_id: uuid.UUID,
        stale_before: datetime,
    ) -> DiscoveryRunReconciliationItem:
        session: Optional[Session] = None
        try:
            session = self._session_factory()
            with session.begin():
                self._apply_timeouts(session)

                # Preserve the global lock order used by lease acquire and
                # fenced finalization: source first, then lease, then run.
                source = session.execute(
                    select(JobSource)
                    .where(JobSource.id == source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if source is None:
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "deferred", "source_missing"
                    )

                lease_row = session.execute(
                    select(
                        SourceExecutionLease.worker_id,
                        SourceExecutionLease.lease_token,
                        SourceExecutionLease.lease_expires_at,
                        SourceExecutionLease.heartbeat_at,
                        SourceExecutionLease.fencing_version,
                    )
                    .where(SourceExecutionLease.source_id == source_id)
                    .with_for_update()
                ).first()
                if lease_row is None:
                    # A run produced by the leased discovery path should have
                    # a lease row. Missing state is not equivalent to idle.
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "deferred", "lease_row_missing"
                    )
                lease = _lease_snapshot(lease_row)
                if lease is None:
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "deferred", "lease_state_unknown"
                    )

                run = session.execute(
                    select(DiscoveryRun)
                    .where(DiscoveryRun.id == run_id)
                    .with_for_update()
                ).scalar_one_or_none()
                if run is None:
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "skipped", "run_missing"
                    )
                if run.status != "running":
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "skipped", "run_not_running"
                    )
                if run.source_id != source_id:
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "skipped", "candidate_changed"
                    )
                if run.finished_at is not None:
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "deferred", "running_run_has_finished_at"
                    )

                metadata_valid, run_fencing_version = _run_fencing_version(
                    run.execution_metadata
                )
                if not metadata_valid:
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "deferred", "run_metadata_unknown"
                    )

                db_now = _database_now(session)
                if not lease.is_owned:
                    lease_state = "released"
                elif lease.lease_expires_at is not None and lease.lease_expires_at > db_now:
                    lease_state = "active"
                else:
                    lease_state = "expired"

                reason: Optional[str] = None
                if run_fencing_version is None:
                    # A missing generation cannot establish whether this run
                    # belongs to an expired/released lease or was superseded.
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "deferred", "run_fencing_version_missing"
                    )
                elif run_fencing_version > lease.fencing_version:
                    return DiscoveryRunReconciliationItem(
                        run_id,
                        source_id,
                        "deferred",
                        "run_fencing_version_ahead_of_lease",
                    )
                elif run_fencing_version < lease.fencing_version:
                    # A later fencing generation has superseded this run,
                    # even when that successor currently holds an active lease.
                    reason = "superseded_fencing_version"
                elif lease_state == "active":
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "deferred", "active_matching_lease"
                    )
                elif lease_state == "expired":
                    reason = "matching_lease_expired"
                else:
                    reason = "matching_lease_released"

                if reason is None:
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "deferred", "lease_state_unknown"
                    )

                updated_metadata = dict(run.execution_metadata)
                updated_metadata["interrupted"] = True
                updated_metadata["reconciled"] = True
                updated_metadata["reconciliation_reason"] = reason
                updated_metadata["reconciled_at"] = db_now.isoformat()

                update_result = session.execute(
                    update(DiscoveryRun)
                    .where(
                        DiscoveryRun.id == run_id,
                        DiscoveryRun.source_id == source_id,
                        DiscoveryRun.status == "running",
                    )
                    .values(
                        status="failed",
                        finished_at=db_now,
                        error_message=_RECONCILED_ERROR,
                        execution_metadata=updated_metadata,
                    )
                    .execution_options(synchronize_session=False)
                )
                if update_result.rowcount != 1:
                    return DiscoveryRunReconciliationItem(
                        run_id, source_id, "skipped", "run_changed_before_update"
                    )

                if (
                    run_fencing_version is not None
                    and run_fencing_version == lease.fencing_version
                    and lease_state in {"expired", "released"}
                ):
                    schedule_outcome = self._schedule_policy.failure_outcome(
                        int(source.schedule_failure_count or 0)
                    )
                    schedule_now = (
                        db_now.replace(tzinfo=timezone.utc)
                        if db_now.tzinfo is None
                        else db_now.astimezone(timezone.utc)
                    )
                    try:
                        next_discovery_at = schedule_now + timedelta(
                            seconds=schedule_outcome.delay_seconds
                        )
                    except OverflowError:
                        next_discovery_at = _MAX_UTC_DATETIME
                    source.schedule_failure_count = schedule_outcome.failure_count
                    source.next_discovery_at = next_discovery_at

                return DiscoveryRunReconciliationItem(
                    run_id, source_id, "reconciled", reason
                )
        except OperationalError as exc:
            if _is_timeout_error(exc):
                logger.info("DiscoveryRun reconciliation deferred after database timeout.")
                return DiscoveryRunReconciliationItem(
                    run_id, source_id, "deferred", "database_timeout"
                )
            logger.warning(
                "DiscoveryRun reconciliation database failure for run %s (%s).",
                run_id,
                type(exc).__name__,
            )
            return DiscoveryRunReconciliationItem(
                run_id, source_id, "failed", "database_error"
            )
        except SQLAlchemyError as exc:
            logger.warning(
                "DiscoveryRun reconciliation database failure for run %s (%s).",
                run_id,
                type(exc).__name__,
            )
            return DiscoveryRunReconciliationItem(
                run_id, source_id, "failed", "database_error"
            )
        except Exception as exc:
            logger.warning(
                "DiscoveryRun reconciliation failure for run %s (%s).",
                run_id,
                type(exc).__name__,
            )
            return DiscoveryRunReconciliationItem(
                run_id, source_id, "failed", "reconciliation_error"
            )
        finally:
            if session is not None:
                try:
                    session.close()
                except Exception:
                    logger.warning("Failed to close reconciliation session.")
