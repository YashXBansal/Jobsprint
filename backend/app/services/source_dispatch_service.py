"""Phase 2.5.7.2 — source selection, dispatch claims, and rolling publication.

This module is broker-independent. It owns the durable one-row-per-source
dispatch claim state machine, SQL-filtered fair candidate selection, the two
TTL windows (pre-publication reservation and post-publication authorization),
and the publish guard. It imports no Celery/Redis/transport libraries.

PostgreSQL is the supported multi-dispatcher production dialect: candidate
selection is one deterministic, SQL-filtered, ordered ``LIMIT 1`` query with
``FOR UPDATE OF job_sources SKIP LOCKED``. SQLite has no row-level
``FOR UPDATE``/``SKIP LOCKED``; its path below is a functional fallback for
ordering, eligibility filtering, state transitions, and rolling publication
tests only. It does not claim concurrent skip-lock or starvation guarantees.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
import logging
import math
import os
import secrets
import socket
from typing import Callable, Iterable, Literal, Optional, Protocol, runtime_checkable
import uuid

from sqlalchemy import and_, func, or_, select, text, update
from sqlalchemy.exc import IntegrityError, OperationalError, SQLAlchemyError
from sqlalchemy.orm import Session, aliased

from app.models.job import (
    DiscoveryRun,
    JobSource,
    SourceDispatchClaim,
    SourceExecutionLease,
)
from app.services.source_eligibility import (
    clean_optional_str,
    dispatch_eligibility_reason,
    normalize_api_region,
    normalize_provider_filter,
    rotation_key_expression,
    snapshot_from_source_row,
    sql_dispatch_eligible_predicate,
    sql_provider_predicate,
)


logger = logging.getLogger(__name__)

MAX_DISPATCHER_ID_LEN = 128
# Bounded per-invocation retries/continuations. These are not TTL defaults;
# TTLs, publish budget, limit, and DB timeouts are all required constructor
# arguments with no implicit numeric defaults.
MAX_STALE_SNAPSHOT_RETRIES = 3
MAX_SQL_PYTHON_MISMATCH_CONTINUATIONS = 32
DISPATCH_CONSUME_OUTCOME_UNKNOWN = "DispatchConsumeOutcomeUnknown"


# ---------------------------------------------------------------------------
# Public DTOs and outcome value objects
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DispatchClaim:
    """Immutable handoff DTO. The token is hidden from repr/str/logs."""

    source_id: uuid.UUID
    dispatcher_id: str
    claim_token: str = field(repr=False)
    batch_id: uuid.UUID
    dispatch_version: int
    state: str
    claimed_at: datetime
    reservation_expires_at: datetime
    authorization_expires_at: datetime
    published_at: Optional[datetime]
    consumed_at: Optional[datetime]
    released_at: Optional[datetime]
    ats_provider: str
    api_region: str
    board_identifier: str
    company_name: str


@dataclass(frozen=True)
class ClaimNextOutcome:
    status: Literal["claimed", "none", "timeout", "failed"]
    claim: Optional[DispatchClaim] = None
    error: Optional[str] = None
    skipped_non_dispatchable: int = 0


@dataclass(frozen=True)
class MarkPublishedOutcome:
    status: Literal[
        "published",
        "already_published",
        "already_consumed",
        "already_released",
        "expired",
        "superseded",
        "not_found",
        "timeout",
        "failed",
    ]
    published_at: Optional[datetime] = None
    authorization_expires_at: Optional[datetime] = None
    error: Optional[str] = None


@dataclass(frozen=True)
class ReleaseClaimOutcome:
    status: Literal[
        "released",
        "already_consumed",
        "already_released",
        "expired",
        "superseded",
        "not_found",
        "timeout",
        "failed",
    ]
    released_at: Optional[datetime] = None
    error: Optional[str] = None


@dataclass(frozen=True)
class ConsumeClaimOutcome:
    status: Literal[
        "consumed",
        "already_consumed",
        "released",
        "expired",
        "superseded",
        "not_found",
        "timeout",
        "failed",
        "outcome_unknown",
    ]
    run_id: Optional[uuid.UUID] = None
    batch_id: Optional[uuid.UUID] = None
    error: Optional[str] = None


@dataclass(frozen=True)
class DispatchPreviewItem:
    source_id: uuid.UUID
    ats_provider: str
    api_region: str
    board_identifier: str
    company_name: str
    is_active: bool
    eligible: bool
    reason: Optional[str]
    rotation_key: Optional[datetime]


@dataclass(frozen=True)
class DispatchPreviewSummary:
    limit: int
    results: tuple[DispatchPreviewItem, ...]

    @property
    def returned(self) -> int:
        return len(self.results)


class PublishOutcomeStatus(str, Enum):
    ACCEPTED = "accepted"
    DEFINITE_REJECTION = "definite_rejection"
    AMBIGUOUS = "ambiguous"


@dataclass(frozen=True)
class PublishOutcome:
    status: PublishOutcomeStatus
    reason: Optional[str] = None

    @classmethod
    def accepted(cls) -> "PublishOutcome":
        return cls(PublishOutcomeStatus.ACCEPTED)

    @classmethod
    def definite_rejection(
        cls, reason: Optional[str] = None
    ) -> "PublishOutcome":
        return cls(PublishOutcomeStatus.DEFINITE_REJECTION, reason)

    @classmethod
    def ambiguous(cls, reason: Optional[str] = None) -> "PublishOutcome":
        return cls(PublishOutcomeStatus.AMBIGUOUS, reason)


class PublishRejectedError(Exception):
    """Typed definite publisher rejection (safe to release the claim)."""


class PublishAmbiguousError(Exception):
    """Typed ambiguous publisher outcome (must leave the claim active)."""


# Convenience aliases for integrations that prefer the longer names.
PublisherDefiniteRejection = PublishRejectedError
PublisherAmbiguousOutcome = PublishAmbiguousError


@runtime_checkable
class DispatchPublisher(Protocol):
    def publish(self, claim: DispatchClaim) -> PublishOutcome:
        """Publish one dispatch envelope and classify the outcome."""


@dataclass(frozen=True)
class DispatchBatchItem:
    source_id: uuid.UUID
    dispatch_version: int
    status: Literal[
        "published",
        "publish_record_failed",
        "rejected",
        "ambiguous",
        "not_published",
        "guard_timeout",
        "guard_failed",
    ]
    mark_status: Optional[str] = None
    release_status: Optional[str] = None
    error: Optional[str] = None


@dataclass(frozen=True)
class DispatchBatchSummary:
    batch_id: uuid.UUID
    requested_limit: int
    items: tuple[DispatchBatchItem, ...]
    stopped_reason: Optional[str] = None

    @property
    def claimed_count(self) -> int:
        return len(self.items)


# ---------------------------------------------------------------------------
# Internal markers and validators
# ---------------------------------------------------------------------------


class _StaleCandidate(Exception):
    """Candidate snapshot no longer matches state after source lock."""


class _RejectedNonDispatchable(Exception):
    def __init__(
        self,
        source_id: uuid.UUID,
        due_at: datetime,
        rotation_key: Optional[datetime],
    ) -> None:
        super().__init__("non-dispatchable candidate")
        self.source_id = source_id
        self.due_at = due_at
        self.rotation_key = rotation_key


def _generate_dispatcher_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"[
        :MAX_DISPATCHER_ID_LEN
    ]


def _validate_dispatcher_id(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("dispatcher_id must be a string.")
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("dispatcher_id must be non-empty.")
    if len(cleaned) > MAX_DISPATCHER_ID_LEN:
        raise ValueError(
            f"dispatcher_id exceeds {MAX_DISPATCHER_ID_LEN} characters."
        )
    return cleaned


def _validate_positive_seconds(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a positive number.")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0:
        raise ValueError(f"{name} must be a positive number.")
    return numeric


def _validate_positive_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer.")
    return int(value)


def _validate_token(token: object) -> str:
    if not isinstance(token, str) or not token.strip():
        raise ValueError("claim_token must be a non-empty string.")
    return token


def _validate_required_version(version: object) -> int:
    if version is None:
        raise ValueError("dispatch_version is required.")
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise ValueError("dispatch_version must be a positive integer.")
    return int(version)


def _validate_source_id(source_id: object) -> uuid.UUID:
    if not isinstance(source_id, uuid.UUID):
        raise TypeError("source_id must be a uuid.UUID.")
    return source_id


def _rollback_quietly(session: Session) -> None:
    try:
        session.rollback()
    except Exception:
        pass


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
        "statement timeout" in msg
        or "canceling statement due to statement timeout" in msg
        or "canceling statement due to lock timeout" in msg
    ):
        return True
    if "lock timeout" in msg or "statement timeout" in msg:
        return True
    return False


def _db_now_expr(session: Session):
    if session.bind.dialect.name == "postgresql":
        return func.clock_timestamp()
    return func.current_timestamp()


def _identity_from_source(
    source: JobSource,
) -> tuple[str, str, str, str]:
    snapshot = snapshot_from_source_row(source)
    if snapshot is not None:
        return (
            snapshot.ats_provider,
            snapshot.api_region,
            snapshot.board_identifier,
            snapshot.company_name,
        )
    provider = (clean_optional_str(source.ats_provider) or "").lower()
    region = normalize_api_region(source.api_region)
    board = clean_optional_str(source.board_identifier) or ""
    company = clean_optional_str(source.company_name) or ""
    return provider, region, board, company


def _claim_dto(
    claim: SourceDispatchClaim, source: JobSource
) -> DispatchClaim:
    provider, region, board, company = _identity_from_source(source)
    return DispatchClaim(
        source_id=claim.source_id,
        dispatcher_id=claim.dispatcher_id,
        claim_token=claim.claim_token,
        batch_id=claim.batch_id,
        dispatch_version=int(claim.dispatch_version),
        state=claim.state,
        claimed_at=claim.claimed_at,
        reservation_expires_at=claim.reservation_expires_at,
        authorization_expires_at=claim.authorization_expires_at,
        published_at=claim.published_at,
        consumed_at=claim.consumed_at,
        released_at=claim.released_at,
        ats_provider=provider,
        api_region=region,
        board_identifier=board,
        company_name=company,
    )


def _normalize_publish_result(result: object) -> PublishOutcomeStatus:
    if isinstance(result, PublishOutcome):
        result = result.status
    if isinstance(result, PublishOutcomeStatus):
        return result
    if isinstance(result, Enum):
        result = result.value
    if isinstance(result, str):
        normalized = result.strip().lower()
        if normalized in ("accepted", "accept", "published"):
            return PublishOutcomeStatus.ACCEPTED
        if normalized in (
            "definite_rejection",
            "rejected",
            "rejection",
            "definite_reject",
        ):
            return PublishOutcomeStatus.DEFINITE_REJECTION
        if normalized == "ambiguous":
            return PublishOutcomeStatus.AMBIGUOUS
    # Unclassified return values are never treated as definite outcomes.
    return PublishOutcomeStatus.AMBIGUOUS


class SourceDispatchService:
    """Durable source dispatch claims, preview, and rolling publication."""

    def __init__(
        self,
        session_factory: Callable[[], Session],
        *,
        reservation_ttl_seconds: float,
        delivery_ttl_seconds: float,
        publish_attempt_budget_seconds: float,
        max_dispatch_limit: int,
        statement_timeout_ms: int,
        lock_timeout_ms: int,
        dispatcher_id: Optional[str] = None,
    ) -> None:
        self._session_factory = session_factory
        self._reservation_ttl_seconds = _validate_positive_seconds(
            "reservation_ttl_seconds", reservation_ttl_seconds
        )
        self._delivery_ttl_seconds = _validate_positive_seconds(
            "delivery_ttl_seconds", delivery_ttl_seconds
        )
        self._publish_attempt_budget_seconds = _validate_positive_seconds(
            "publish_attempt_budget_seconds", publish_attempt_budget_seconds
        )
        self._max_dispatch_limit = _validate_positive_int(
            "max_dispatch_limit", max_dispatch_limit
        )
        self._statement_timeout_ms = _validate_positive_int(
            "statement_timeout_ms", statement_timeout_ms
        )
        self._lock_timeout_ms = _validate_positive_int(
            "lock_timeout_ms", lock_timeout_ms
        )
        self._dispatcher_id = (
            _validate_dispatcher_id(dispatcher_id)
            if dispatcher_id is not None
            else _generate_dispatcher_id()
        )

    # --- configuration properties ----------------------------------------

    @property
    def dispatcher_id(self) -> str:
        return self._dispatcher_id

    @property
    def reservation_ttl_seconds(self) -> float:
        return self._reservation_ttl_seconds

    @property
    def delivery_ttl_seconds(self) -> float:
        return self._delivery_ttl_seconds

    @property
    def publish_attempt_budget_seconds(self) -> float:
        return self._publish_attempt_budget_seconds

    @property
    def max_dispatch_limit(self) -> int:
        return self._max_dispatch_limit

    @property
    def statement_timeout_ms(self) -> int:
        return self._statement_timeout_ms

    @property
    def lock_timeout_ms(self) -> int:
        return self._lock_timeout_ms

    # --- internal helpers -------------------------------------------------

    @staticmethod
    def _apply_timeouts(session: Session, statement_ms: int, lock_ms: int) -> None:
        if session.bind.dialect.name != "postgresql":
            return
        session.execute(
            text(f"SET LOCAL statement_timeout = '{int(statement_ms)}ms'")
        )
        session.execute(text(f"SET LOCAL lock_timeout = '{int(lock_ms)}ms'"))

    def _validate_limit(self, limit: object) -> int:
        validated = _validate_positive_int("limit", limit)
        if validated > self._max_dispatch_limit:
            raise ValueError(
                "limit exceeds max_dispatch_limit "
                f"({validated} > {self._max_dispatch_limit})."
            )
        return validated

    def _new_token(self) -> str:
        return secrets.token_urlsafe(32)

    def _reservation_expiry(self, db_now: datetime) -> datetime:
        return db_now + timedelta(seconds=self._reservation_ttl_seconds)

    def _publish_window_threshold(self, db_now: datetime) -> datetime:
        return db_now + timedelta(seconds=self._publish_attempt_budget_seconds)

    # --- read-only bounded preview ---------------------------------------

    def preview_dispatch(
        self,
        limit: int,
        *,
        include_ineligible: bool = False,
    ) -> DispatchPreviewSummary:
        """Return a bounded, read-only dispatch preview.

        By default only currently dispatch-eligible/claimable rows are listed
        by oldest due deadline, then deterministic rotation order. With
        ``include_ineligible=True`` the first ``limit`` rows in that order
        are inspected and shared reason
        codes (``SourceInactive``, ``SourceNotDiscoverable``,
        ``SourceNotDue``, ``DispatchClaimed``, ``SourceLeased``, and
        ``DiscoveryRunActive``) are reported. No locks or writes occur; lease
        and running-run state are inspected with SELECT-only queries.
        """
        validated_limit = self._validate_limit(limit)
        session = self._session_factory()
        try:
            with session.begin():
                dialect = session.bind.dialect.name
                now_expr = _db_now_expr(session)
                claim_alias = aliased(SourceDispatchClaim)
                rotation = rotation_key_expression(claim_alias)
                live_lease = (
                    select(SourceExecutionLease.source_id)
                    .where(
                        SourceExecutionLease.source_id == JobSource.id,
                        SourceExecutionLease.lease_expires_at > now_expr,
                    )
                    .exists()
                )
                running_run = (
                    select(DiscoveryRun.id)
                    .where(
                        DiscoveryRun.source_id == JobSource.id,
                        DiscoveryRun.status == "running",
                    )
                    .exists()
                )
                stmt = (
                    select(
                        JobSource,
                        claim_alias.state,
                        claim_alias.authorization_expires_at,
                        claim_alias.claimed_at,
                        live_lease.label("has_live_lease"),
                        running_run.label("has_running_run"),
                    )
                    .outerjoin(
                        claim_alias,
                        claim_alias.source_id == JobSource.id,
                    )
                    .order_by(
                        JobSource.next_discovery_at.asc().nulls_last(),
                        rotation.asc(),
                        JobSource.id.asc(),
                    )
                    .limit(validated_limit)
                )
                if not include_ineligible:
                    stmt = stmt.where(
                        sql_dispatch_eligible_predicate(
                            dialect=dialect,
                            now_expr=now_expr,
                            claim_model=claim_alias,
                        )
                    )
                db_now = session.execute(select(now_expr)).scalar_one()
                rows = session.execute(stmt).all()
                items: list[DispatchPreviewItem] = []
                for (
                    source,
                    claim_state,
                    claim_auth_expires,
                    claim_claimed_at,
                    has_live_lease,
                    has_running_run,
                ) in rows:
                    provider, region, board, company = _identity_from_source(
                        source
                    )
                    rotation_key = (
                        claim_claimed_at
                        if claim_claimed_at is not None
                        else source.dispatch_eligible_at
                    )
                    eligible, reason = dispatch_eligibility_reason(
                        source,
                        claim_state=claim_state,
                        claim_authorization_expires_at=claim_auth_expires,
                        db_now=db_now,
                        has_live_lease=bool(has_live_lease),
                        has_running_run=bool(has_running_run),
                    )
                    if include_ineligible or eligible:
                        items.append(
                            DispatchPreviewItem(
                                source_id=source.id,
                                ats_provider=provider,
                                api_region=region,
                                board_identifier=board,
                                company_name=company,
                                is_active=bool(source.is_active),
                                eligible=eligible,
                                reason=reason,
                                rotation_key=rotation_key,
                            )
                        )
                return DispatchPreviewSummary(
                    limit=validated_limit,
                    results=tuple(items),
                )
        finally:
            session.close()

    # --- claim acquisition ------------------------------------------------

    def claim_next(
        self,
        batch_id: Optional[uuid.UUID] = None,
        *,
        exclude_source_ids: Optional[Iterable[uuid.UUID]] = None,
        provider: Optional[str] = None,
    ) -> ClaimNextOutcome:
        """Claim at most one eligible source for dispatch.

        PostgreSQL runs the ordered, SQL-filtered single-row query with
        ``FOR UPDATE OF job_sources SKIP LOCKED LIMIT 1`` and revalidates after
        locking. SQLite runs the same deterministic ordered lookup as a
        functional fallback without concurrency guarantees.

        When ``provider`` is supplied, only eligible sources whose normalized
        ``ats_provider`` matches that value are considered. All other
        due-source, claim, lease, and running-run rules are unchanged.
        """
        normalized_provider = (
            normalize_provider_filter(provider) if provider is not None else None
        )
        if batch_id is None:
            batch_id = uuid.uuid4()
        elif not isinstance(batch_id, uuid.UUID):
            raise TypeError("batch_id must be a uuid.UUID or None.")
        excluded = {
            _validate_source_id(source_id)
            for source_id in (exclude_source_ids or ())
        }

        stale_attempts = 0
        mismatch_skips = 0
        after_due: Optional[datetime] = None
        after_key: Optional[datetime] = None
        after_id: Optional[uuid.UUID] = None

        while True:
            if stale_attempts > MAX_STALE_SNAPSHOT_RETRIES:
                return ClaimNextOutcome(
                    status="failed",
                    error="StaleSnapshotRetryExhausted",
                    skipped_non_dispatchable=mismatch_skips,
                )
            try:
                tx_kwargs = dict(
                    excluded=excluded,
                    after_due=after_due,
                    after_key=after_key,
                    after_id=after_id,
                )
                if normalized_provider is not None:
                    tx_kwargs["provider"] = normalized_provider
                outcome = self._claim_next_tx(batch_id, **tx_kwargs)
                if mismatch_skips and outcome.status == "claimed":
                    return ClaimNextOutcome(
                        status="claimed",
                        claim=outcome.claim,
                        error=outcome.error,
                        skipped_non_dispatchable=mismatch_skips,
                    )
                if mismatch_skips:
                    return ClaimNextOutcome(
                        status=outcome.status,
                        claim=outcome.claim,
                        error=outcome.error,
                        skipped_non_dispatchable=mismatch_skips,
                    )
                return outcome
            except _StaleCandidate:
                stale_attempts += 1
                continue
            except _RejectedNonDispatchable as exc:
                mismatch_skips += 1
                if mismatch_skips > MAX_SQL_PYTHON_MISMATCH_CONTINUATIONS:
                    return ClaimNextOutcome(
                        status="failed",
                        error="NonDispatchableCandidatesExhausted",
                        skipped_non_dispatchable=mismatch_skips,
                    )
                logger.warning(
                    "Skipping non-dispatchable source %s after SQL/Python "
                    "eligibility mismatch.",
                    exc.source_id,
                )
                after_due = exc.due_at
                after_key = exc.rotation_key
                after_id = exc.source_id
                continue
            except IntegrityError:
                # Under the source-row lock this is only expected on the
                # SQLite functional fallback (or anomalous external writes);
                # retry from a fresh short transaction.
                stale_attempts += 1
                continue
            except OperationalError as exc:
                if _is_timeout_error(exc):
                    return ClaimNextOutcome(
                        status="timeout",
                        error="ClaimTimeout",
                        skipped_non_dispatchable=mismatch_skips,
                    )
                return ClaimNextOutcome(
                    status="failed",
                    error="ClaimFailed",
                    skipped_non_dispatchable=mismatch_skips,
                )
            except SQLAlchemyError:
                return ClaimNextOutcome(
                    status="failed",
                    error="ClaimFailed",
                    skipped_non_dispatchable=mismatch_skips,
                )
            except Exception:
                return ClaimNextOutcome(
                    status="failed",
                    error="ClaimFailed",
                    skipped_non_dispatchable=mismatch_skips,
                )

    def _claim_next_tx(
        self,
        batch_id: uuid.UUID,
        *,
        excluded: set[uuid.UUID],
        after_due: Optional[datetime],
        after_key: Optional[datetime],
        after_id: Optional[uuid.UUID],
        provider: Optional[str] = None,
    ) -> ClaimNextOutcome:
        session = self._session_factory()
        try:
            with session.begin():
                self._apply_timeouts(
                    session,
                    self._statement_timeout_ms,
                    self._lock_timeout_ms,
                )
                dialect = session.bind.dialect.name
                now_expr = _db_now_expr(session)
                claim_alias = aliased(SourceDispatchClaim)
                rotation = rotation_key_expression(claim_alias)
                stmt = (
                    select(
                        JobSource,
                        claim_alias.state,
                        claim_alias.dispatch_version,
                        claim_alias.claimed_at,
                    )
                    .outerjoin(
                        claim_alias,
                        claim_alias.source_id == JobSource.id,
                    )
                    .where(
                        sql_dispatch_eligible_predicate(
                            dialect=dialect,
                            now_expr=now_expr,
                            claim_model=claim_alias,
                        )
                    )
                )
                if provider is not None:
                    stmt = stmt.where(
                        sql_provider_predicate(dialect=dialect, provider=provider)
                    )
                if excluded:
                    stmt = stmt.where(JobSource.id.notin_(list(excluded)))
                if (
                    after_due is not None
                    and after_key is not None
                    and after_id is not None
                ):
                    stmt = stmt.where(
                        or_(
                            JobSource.next_discovery_at > after_due,
                            and_(
                                JobSource.next_discovery_at == after_due,
                                rotation > after_key,
                            ),
                            and_(
                                JobSource.next_discovery_at == after_due,
                                rotation == after_key,
                                JobSource.id > after_id,
                            ),
                        )
                    )
                stmt = stmt.order_by(
                    JobSource.next_discovery_at.asc(),
                    rotation.asc(),
                    JobSource.id.asc(),
                ).limit(1)
                if dialect == "postgresql":
                    stmt = stmt.with_for_update(
                        of=JobSource, skip_locked=True
                    )
                row = session.execute(stmt).first()
                if row is None:
                    return ClaimNextOutcome(status="none")

                (
                    candidate_source,
                    cand_claim_state,
                    cand_claim_version,
                    cand_claim_claimed_at,
                ) = row
                candidate_source_id = candidate_source.id
                candidate_source_eligible_at = (
                    candidate_source.dispatch_eligible_at
                )

                # Source-first lock/re-read and fresh claim lock/re-read.
                fresh_source = session.execute(
                    select(JobSource)
                    .where(JobSource.id == candidate_source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if fresh_source is None:
                    raise _StaleCandidate()

                fresh_claim = session.execute(
                    select(SourceDispatchClaim)
                    .where(
                        SourceDispatchClaim.source_id == candidate_source_id
                    )
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()

                db_now = session.execute(select(now_expr)).scalar_one()
                lease = session.execute(
                    select(SourceExecutionLease)
                    .where(
                        SourceExecutionLease.source_id == candidate_source_id
                    )
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                running_run_id = session.execute(
                    select(DiscoveryRun.id)
                    .where(
                        DiscoveryRun.source_id == candidate_source_id,
                        DiscoveryRun.status == "running",
                    )
                    .with_for_update()
                ).scalar_one_or_none()

                fresh_state = fresh_claim.state if fresh_claim is not None else None
                fresh_version = (
                    fresh_claim.dispatch_version
                    if fresh_claim is not None
                    else None
                )
                fresh_claimed_at = (
                    fresh_claim.claimed_at
                    if fresh_claim is not None
                    else None
                )
                if (
                    fresh_state != cand_claim_state
                    or fresh_version != cand_claim_version
                    or fresh_claimed_at != cand_claim_claimed_at
                    or fresh_source.dispatch_eligible_at
                    != candidate_source_eligible_at
                    or not bool(fresh_source.is_active)
                    or fresh_source.next_discovery_at is None
                    or fresh_source.next_discovery_at > db_now
                ):
                    raise _StaleCandidate()

                if (
                    fresh_claim is not None
                    and fresh_claim.state == "active"
                    and fresh_claim.authorization_expires_at > db_now
                ):
                    raise _StaleCandidate()
                if (
                    lease is not None
                    and lease.lease_expires_at is not None
                    and lease.lease_expires_at > db_now
                ):
                    raise _StaleCandidate()
                if running_run_id is not None:
                    raise _StaleCandidate()

                snapshot = snapshot_from_source_row(fresh_source)
                if snapshot is None:
                    fresh_rotation = (
                        fresh_claim.claimed_at
                        if fresh_claim is not None
                        else fresh_source.dispatch_eligible_at
                    )
                    raise _RejectedNonDispatchable(
                        fresh_source.id,
                        fresh_source.next_discovery_at,
                        fresh_rotation,
                    )

                token = self._new_token()
                reservation_expires_at = self._reservation_expiry(db_now)
                new_version = (
                    int(fresh_claim.dispatch_version) + 1
                    if fresh_claim is not None
                    else 1
                )

                if fresh_claim is None:
                    session.add(
                        SourceDispatchClaim(
                            source_id=fresh_source.id,
                            state="active",
                            dispatcher_id=self._dispatcher_id,
                            claim_token=token,
                            batch_id=batch_id,
                            dispatch_version=new_version,
                            claimed_at=db_now,
                            reservation_expires_at=reservation_expires_at,
                            authorization_expires_at=reservation_expires_at,
                            published_at=None,
                            consumed_at=None,
                            released_at=None,
                            created_at=db_now,
                            updated_at=db_now,
                        )
                    )
                    session.flush()
                else:
                    result = session.execute(
                        update(SourceDispatchClaim)
                        .where(
                            SourceDispatchClaim.source_id == fresh_source.id,
                            SourceDispatchClaim.dispatch_version
                            == fresh_claim.dispatch_version,
                        )
                        .values(
                            state="active",
                            dispatcher_id=self._dispatcher_id,
                            claim_token=token,
                            batch_id=batch_id,
                            dispatch_version=new_version,
                            claimed_at=db_now,
                            reservation_expires_at=reservation_expires_at,
                            authorization_expires_at=reservation_expires_at,
                            published_at=None,
                            consumed_at=None,
                            released_at=None,
                            updated_at=db_now,
                        )
                        .execution_options(synchronize_session=False)
                    )
                    if result.rowcount != 1:
                        raise _StaleCandidate()

                claim_dto = DispatchClaim(
                    source_id=fresh_source.id,
                    dispatcher_id=self._dispatcher_id,
                    claim_token=token,
                    batch_id=batch_id,
                    dispatch_version=new_version,
                    state="active",
                    claimed_at=db_now,
                    reservation_expires_at=reservation_expires_at,
                    authorization_expires_at=reservation_expires_at,
                    published_at=None,
                    consumed_at=None,
                    released_at=None,
                    ats_provider=snapshot.ats_provider,
                    api_region=snapshot.api_region,
                    board_identifier=snapshot.board_identifier,
                    company_name=snapshot.company_name,
                )
                return ClaimNextOutcome(status="claimed", claim=claim_dto)
        finally:
            session.close()

    # --- mark published ---------------------------------------------------

    def mark_published(
        self,
        source_id: uuid.UUID,
        claim_token: str,
        dispatch_version: int,
    ) -> MarkPublishedOutcome:
        """Record first successful publication and extend authorization once.

        The caller must pass the explicit matching ``dispatch_version``.
        ``published_at`` is telemetry only; this method never changes state,
        token, or version and never extends expired/consumed/released claims.
        """
        source_id = _validate_source_id(source_id)
        token = _validate_token(claim_token)
        version = _validate_required_version(dispatch_version)

        session = self._session_factory()
        try:
            with session.begin():
                self._apply_timeouts(
                    session,
                    self._statement_timeout_ms,
                    self._lock_timeout_ms,
                )
                source = session.execute(
                    select(JobSource)
                    .where(JobSource.id == source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if source is None:
                    return MarkPublishedOutcome(status="not_found")
                claim = session.execute(
                    select(SourceDispatchClaim)
                    .where(SourceDispatchClaim.source_id == source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if claim is None:
                    return MarkPublishedOutcome(status="not_found")
                if (
                    not secrets.compare_digest(claim.claim_token, token)
                    or int(claim.dispatch_version) != version
                ):
                    return MarkPublishedOutcome(status="superseded")
                if claim.state == "consumed":
                    return MarkPublishedOutcome(status="already_consumed")
                if claim.state == "released":
                    return MarkPublishedOutcome(status="already_released")

                db_now = session.execute(select(_db_now_expr(session))).scalar_one()
                if claim.authorization_expires_at <= db_now:
                    return MarkPublishedOutcome(status="expired")
                if claim.published_at is not None:
                    return MarkPublishedOutcome(
                        status="already_published",
                        published_at=claim.published_at,
                        authorization_expires_at=claim.authorization_expires_at,
                    )

                extended = db_now + timedelta(
                    seconds=self._delivery_ttl_seconds
                )
                new_auth = max(claim.authorization_expires_at, extended)
                claim.published_at = db_now
                claim.authorization_expires_at = new_auth
                claim.updated_at = db_now
                session.flush()
                return MarkPublishedOutcome(
                    status="published",
                    published_at=db_now,
                    authorization_expires_at=new_auth,
                )
        except OperationalError as exc:
            if _is_timeout_error(exc):
                return MarkPublishedOutcome(
                    status="timeout", error="MarkPublishedTimeout"
                )
            return MarkPublishedOutcome(
                status="failed", error="MarkPublishedFailed"
            )
        except SQLAlchemyError:
            return MarkPublishedOutcome(
                status="failed", error="MarkPublishedFailed"
            )
        except Exception:
            return MarkPublishedOutcome(
                status="failed", error="MarkPublishedFailed"
            )
        finally:
            session.close()

    # --- release claim ----------------------------------------------------

    def release_claim(
        self,
        source_id: uuid.UUID,
        claim_token: str,
        dispatch_version: int,
    ) -> ReleaseClaimOutcome:
        """Release an active matching unexpired claim (definite rejection).

        The caller must pass the explicit matching ``dispatch_version``; an
        omitted version is rejected and never falls back to a token-only
        lookup.
        """
        source_id = _validate_source_id(source_id)
        token = _validate_token(claim_token)
        version = _validate_required_version(dispatch_version)

        session = self._session_factory()
        try:
            with session.begin():
                self._apply_timeouts(
                    session,
                    self._statement_timeout_ms,
                    self._lock_timeout_ms,
                )
                source = session.execute(
                    select(JobSource)
                    .where(JobSource.id == source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if source is None:
                    return ReleaseClaimOutcome(status="not_found")
                claim = session.execute(
                    select(SourceDispatchClaim)
                    .where(SourceDispatchClaim.source_id == source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if claim is None:
                    return ReleaseClaimOutcome(status="not_found")
                if not secrets.compare_digest(claim.claim_token, token):
                    return ReleaseClaimOutcome(status="superseded")
                if int(claim.dispatch_version) != version:
                    return ReleaseClaimOutcome(status="superseded")
                if claim.state == "consumed":
                    return ReleaseClaimOutcome(status="already_consumed")
                if claim.state == "released":
                    return ReleaseClaimOutcome(status="already_released")

                db_now = session.execute(select(_db_now_expr(session))).scalar_one()
                if claim.authorization_expires_at <= db_now:
                    return ReleaseClaimOutcome(status="expired")
                claim.state = "released"
                claim.released_at = db_now
                claim.updated_at = db_now
                session.flush()
                return ReleaseClaimOutcome(
                    status="released", released_at=db_now
                )
        except OperationalError as exc:
            if _is_timeout_error(exc):
                return ReleaseClaimOutcome(
                    status="timeout", error="ReleaseClaimTimeout"
                )
            return ReleaseClaimOutcome(
                status="failed", error="ReleaseClaimFailed"
            )
        except SQLAlchemyError:
            return ReleaseClaimOutcome(
                status="failed", error="ReleaseClaimFailed"
            )
        except Exception:
            return ReleaseClaimOutcome(
                status="failed", error="ReleaseClaimFailed"
            )
        finally:
            session.close()

    # --- atomic worker consume + running run ------------------------------

    def consume_claim_for_run(
        self,
        source_id: uuid.UUID,
        claim_token: str,
        dispatch_version: int,
        *,
        fencing_version: int,
        started_at: Optional[datetime] = None,
    ) -> ConsumeClaimOutcome:
        """Atomically consume an active valid claim and insert a running run.

        The caller must pass the explicit matching ``dispatch_version``.
        No ``published_at`` check is used: an active matching token/version
        with an unexpired authorization window authorizes execution even if
        ``mark_published`` has not run yet. The created ``DiscoveryRun`` uses
        the claim's ``batch_id`` and stores only the lease fencing version in
        metadata (never the claim token).
        """
        source_id = _validate_source_id(source_id)
        token = _validate_token(claim_token)
        version = _validate_required_version(dispatch_version)
        if (
            isinstance(fencing_version, bool)
            or not isinstance(fencing_version, int)
            or fencing_version < 0
        ):
            raise ValueError("fencing_version must be a non-negative integer.")
        if started_at is not None and not isinstance(started_at, datetime):
            raise TypeError("started_at must be a datetime or None.")
        if started_at is None:
            started_at = datetime.now(timezone.utc)

        session = self._session_factory()
        try:
            # Transaction body: any exception here occurs before COMMIT, so
            # rollback is definite and a safe failure may be returned.
            try:
                session.begin()
                self._apply_timeouts(
                    session,
                    self._statement_timeout_ms,
                    self._lock_timeout_ms,
                )
                source = session.execute(
                    select(JobSource)
                    .where(JobSource.id == source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if source is None:
                    return ConsumeClaimOutcome(status="not_found")
                claim = session.execute(
                    select(SourceDispatchClaim)
                    .where(SourceDispatchClaim.source_id == source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if claim is None:
                    return ConsumeClaimOutcome(status="not_found")
                if not secrets.compare_digest(claim.claim_token, token):
                    return ConsumeClaimOutcome(status="superseded")
                if int(claim.dispatch_version) != version:
                    return ConsumeClaimOutcome(status="superseded")
                if claim.state == "consumed":
                    return ConsumeClaimOutcome(status="already_consumed")
                if claim.state == "released":
                    return ConsumeClaimOutcome(status="released")

                db_now = session.execute(select(_db_now_expr(session))).scalar_one()
                if claim.authorization_expires_at <= db_now:
                    return ConsumeClaimOutcome(status="expired")

                claim.state = "consumed"
                claim.consumed_at = db_now
                claim.updated_at = db_now
                run = DiscoveryRun(
                    batch_id=claim.batch_id,
                    source_id=claim.source_id,
                    status="running",
                    started_at=started_at,
                    execution_metadata={
                        "fencing_version": int(fencing_version)
                    },
                )
                session.add(run)
                session.flush()
                consumed_run_id = run.id
                consumed_batch_id = claim.batch_id
            except IntegrityError:
                _rollback_quietly(session)
                return ConsumeClaimOutcome(
                    status="failed", error="RunCreationFailed"
                )
            except OperationalError as exc:
                _rollback_quietly(session)
                if _is_timeout_error(exc):
                    return ConsumeClaimOutcome(
                        status="timeout", error="ConsumeClaimTimeout"
                    )
                return ConsumeClaimOutcome(
                    status="failed", error="ConsumeClaimFailed"
                )
            except SQLAlchemyError:
                _rollback_quietly(session)
                return ConsumeClaimOutcome(
                    status="failed", error="ConsumeClaimFailed"
                )
            except Exception:
                _rollback_quietly(session)
                return ConsumeClaimOutcome(
                    status="failed", error="ConsumeClaimFailed"
                )

            # A commit acknowledgement failure is not a definite rollback:
            # the database may have committed both the consumed claim and the
            # running DiscoveryRun. Return a distinct unknown outcome so the
            # caller retains the execution lease instead of releasing it and
            # leaving a committed run without lease safety.
            try:
                session.commit()
            except Exception:
                _rollback_quietly(session)
                logger.warning(
                    "Dispatch claim consume commit outcome unknown for source %s.",
                    source_id,
                )
                return ConsumeClaimOutcome(
                    status="outcome_unknown",
                    error=DISPATCH_CONSUME_OUTCOME_UNKNOWN,
                )

            return ConsumeClaimOutcome(
                status="consumed",
                run_id=consumed_run_id,
                batch_id=consumed_batch_id,
            )
        finally:
            try:
                session.close()
            except Exception:
                logger.warning(
                    "Could not close dispatch claim consume session for source %s.",
                    source_id,
                )

    # --- rolling dispatch -------------------------------------------------

    def _pre_publish_guard(self, claim: DispatchClaim) -> tuple[str, Optional[str]]:
        """Revalidate a claimed reservation immediately before publication.

        Returns ``(guard_status, detail)``. ``ok`` is the only status that
        permits calling the publisher. When the remaining reservation is not
        strictly greater than the configured publish attempt budget while the
        authorization window is still valid, the active matching claim is
        released deterministically in this same short transaction and no
        publisher call is made.
        """
        session = self._session_factory()
        try:
            with session.begin():
                self._apply_timeouts(
                    session,
                    self._statement_timeout_ms,
                    self._lock_timeout_ms,
                )
                source = session.execute(
                    select(JobSource)
                    .where(JobSource.id == claim.source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if source is None:
                    return "not_found", None
                row = session.execute(
                    select(SourceDispatchClaim)
                    .where(SourceDispatchClaim.source_id == claim.source_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                ).scalar_one_or_none()
                if row is None:
                    return "not_found", None
                if (
                    not secrets.compare_digest(row.claim_token, claim.claim_token)
                    or int(row.dispatch_version) != int(claim.dispatch_version)
                ):
                    return "superseded", None
                if row.state == "consumed":
                    return "already_consumed", None
                if row.state == "released":
                    return "already_released", None
                if row.published_at is not None:
                    return "already_published", None

                db_now = session.execute(select(_db_now_expr(session))).scalar_one()
                if row.authorization_expires_at <= db_now:
                    return "expired", None
                if row.reservation_expires_at > self._publish_window_threshold(db_now):
                    return "ok", None

                row.state = "released"
                row.released_at = db_now
                row.updated_at = db_now
                session.flush()
                return "insufficient_window_released", "released"
        except OperationalError as exc:
            if _is_timeout_error(exc):
                return "timeout", None
            return "failed", None
        except SQLAlchemyError:
            return "failed", None
        except Exception:
            return "failed", None
        finally:
            session.close()

    def _publish_one(
        self,
        claim: DispatchClaim,
        publisher: DispatchPublisher,
    ) -> DispatchBatchItem:
        guard_status, release_status = self._pre_publish_guard(claim)
        if guard_status != "ok":
            if guard_status == "timeout":
                return DispatchBatchItem(
                    source_id=claim.source_id,
                    dispatch_version=claim.dispatch_version,
                    status="guard_timeout",
                    error="PublishGuardTimeout",
                )
            if guard_status == "failed":
                return DispatchBatchItem(
                    source_id=claim.source_id,
                    dispatch_version=claim.dispatch_version,
                    status="guard_failed",
                    error="PublishGuardFailed",
                )
            return DispatchBatchItem(
                source_id=claim.source_id,
                dispatch_version=claim.dispatch_version,
                status="not_published",
                release_status=release_status,
                error=f"PublishGuard_{guard_status}",
            )

        # No session or transaction is open across publisher I/O.
        try:
            raw_outcome = publisher.publish(claim)
        except PublishRejectedError:
            publish_status = PublishOutcomeStatus.DEFINITE_REJECTION
        except PublishAmbiguousError:
            publish_status = PublishOutcomeStatus.AMBIGUOUS
        except Exception:
            # Unclassified exceptions are treated as ambiguous unless typed
            # definite above: the broker may have accepted the message.
            publish_status = PublishOutcomeStatus.AMBIGUOUS
        else:
            publish_status = _normalize_publish_result(raw_outcome)

        if publish_status is PublishOutcomeStatus.AMBIGUOUS:
            return DispatchBatchItem(
                source_id=claim.source_id,
                dispatch_version=claim.dispatch_version,
                status="ambiguous",
                error="PublisherAmbiguous",
            )

        if publish_status is PublishOutcomeStatus.DEFINITE_REJECTION:
            release = self.release_claim(
                claim.source_id,
                claim.claim_token,
                claim.dispatch_version,
            )
            return DispatchBatchItem(
                source_id=claim.source_id,
                dispatch_version=claim.dispatch_version,
                status="rejected",
                release_status=release.status,
                error=release.error,
            )

        mark = self.mark_published(
            claim.source_id,
            claim.claim_token,
            claim.dispatch_version,
        )
        if mark.status in (
            "published",
            "already_published",
            "already_consumed",
            "already_released",
        ):
            return DispatchBatchItem(
                source_id=claim.source_id,
                dispatch_version=claim.dispatch_version,
                status="published",
                mark_status=mark.status,
            )
        if mark.status in ("timeout", "failed"):
            return DispatchBatchItem(
                source_id=claim.source_id,
                dispatch_version=claim.dispatch_version,
                status="publish_record_failed",
                mark_status=mark.status,
                error=mark.error,
            )
        return DispatchBatchItem(
            source_id=claim.source_id,
            dispatch_version=claim.dispatch_version,
            status="publish_record_failed",
            mark_status=mark.status,
            error="PublishAckNotRecorded",
        )

    def dispatch_batch(
        self,
        limit: int,
        publisher: DispatchPublisher,
        *,
        provider: Optional[str] = None,
    ) -> DispatchBatchSummary:
        """Rolling claim-one/publish-one dispatch, up to ``limit`` claims.

        Each claim is committed before publisher I/O and marked/released before
        the next candidate is claimed. No bulk pre-reservation occurs. When
        ``provider`` is supplied, selection is restricted to that normalized
        provider; all claim, publication, and expiry behavior is unchanged.
        """
        validated_limit = self._validate_limit(limit)
        normalized_provider = (
            normalize_provider_filter(provider) if provider is not None else None
        )
        if publisher is None or not callable(getattr(publisher, "publish", None)):
            raise ValueError("publisher with a callable publish(claim) is required.")
        batch_id = uuid.uuid4()
        items: list[DispatchBatchItem] = []
        seen_source_ids: set[uuid.UUID] = set()
        stopped_reason: Optional[str] = None

        for _ in range(validated_limit):
            outcome = self.claim_next(
                batch_id=batch_id,
                exclude_source_ids=seen_source_ids,
                provider=normalized_provider,
            )
            if outcome.status != "claimed" or outcome.claim is None:
                stopped_reason = outcome.error or outcome.status
                break
            claim = outcome.claim
            seen_source_ids.add(claim.source_id)
            items.append(self._publish_one(claim, publisher))

        return DispatchBatchSummary(
            batch_id=batch_id,
            requested_limit=validated_limit,
            items=tuple(items),
            stopped_reason=stopped_reason,
        )


__all__ = [
    "ClaimNextOutcome",
    "DispatchBatchItem",
    "DispatchBatchSummary",
    "DispatchClaim",
    "DispatchPreviewItem",
    "DispatchPreviewSummary",
    "DispatchPublisher",
    "MarkPublishedOutcome",
    "PublishAmbiguousError",
    "PublishOutcome",
    "PublishOutcomeStatus",
    "PublishRejectedError",
    "PublisherAmbiguousOutcome",
    "PublisherDefiniteRejection",
    "ReleaseClaimOutcome",
    "ConsumeClaimOutcome",
    "DISPATCH_CONSUME_OUTCOME_UNKNOWN",
    "SourceDispatchService",
]
