"""Shared source normalization and eligibility helpers.

This module is the single source of truth for the board-discovery snapshot
normalization used by preview, batch selection, and dispatch.  The SQL
predicates mirror the Python predicate so the dispatcher can prefilter
inactive, non-discoverable, whitespace-only, not-yet-due, claimed, actively
leased, and running sources before ordering, limiting, and locking candidates.

Python ``str.strip()`` removes every Unicode whitespace/control character for
which ``str.isspace()`` is true.  PostgreSQL's default ``TRIM``/``BTRIM`` only
removes spaces unless an explicit character set is supplied, and SQLite's
one-argument ``trim`` behaves similarly.  The SQL helpers below pass the
explicit Python whitespace character set to PostgreSQL ``btrim`` and to
SQLite ``trim``, which remove only leading/trailing characters and preserve
internal whitespace.  Other SQL dialects fall back to one-argument ``trim``
(space-only), which is a documented dialect limitation; they are not approved
production targets for the dispatcher's starvation-resistance guarantee.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from sqlalchemy import and_, func, or_, select

from app.models.job import (
    DiscoveryRun,
    JobSource,
    SourceDispatchClaim,
    SourceExecutionLease,
)


SOURCE_INACTIVE_REASON = "SourceInactive"
SOURCE_NOT_DISCOVERABLE_REASON = "SourceNotDiscoverable"
DISPATCH_CLAIMED_REASON = "DispatchClaimed"
SOURCE_NOT_DUE_REASON = "SourceNotDue"
SOURCE_LEASED_REASON = "SourceLeased"
SOURCE_RUN_ACTIVE_REASON = "DiscoveryRunActive"
DEFAULT_API_REGION = "global"

# Every character for which Python's str.isspace() returns True.  Keeping this
# explicit makes SQL and Python whitespace handling match on both PostgreSQL
# and SQLite.
PYTHON_WHITESPACE_CHARS = (
    "\t\n\x0b\x0c\r\x1c\x1d\x1e\x1f "
    "\x85\xa0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000"
)


@dataclass(frozen=True)
class SourceSnapshot:
    source_id: object
    ats_provider: str
    api_region: str
    board_identifier: str
    company_name: str


def clean_optional_str(value: object) -> Optional[str]:
    """Mirror the ingestion service's optional-string normalization."""
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped if stripped else None


def normalize_api_region(value: object) -> str:
    """Mirror the ingestion service's API-region normalization."""
    cleaned = clean_optional_str(value)
    return cleaned.lower() if cleaned else DEFAULT_API_REGION


def snapshot_from_source_row(row: JobSource) -> Optional[SourceSnapshot]:
    """Build a normalized snapshot or return None when not discoverable.

    This preserves the exact behavior previously implemented privately in
    ``board_discovery_service._snapshot_from_source_row``.
    """
    board = (row.board_identifier or "").strip()
    provider = (row.ats_provider or "").strip().lower()
    region = normalize_api_region(row.api_region)
    company = clean_optional_str(row.company_name) or ""
    if not board or not provider or not company:
        return None
    return SourceSnapshot(
        source_id=row.id,
        ats_provider=provider,
        api_region=region,
        board_identifier=board,
        company_name=company,
    )


def normalized_preview_fields(
    row: JobSource,
) -> tuple[Optional[str], str, Optional[str], Optional[str]]:
    """Return normalized display fields for preview compatibility.

    Mirrors the helper in board_discovery_service: when the source is
    discoverable the snapshot values are used; otherwise each raw field is
    normalized individually and blank values become None.
    """
    snapshot = snapshot_from_source_row(row)
    if snapshot is not None:
        return (
            snapshot.ats_provider,
            snapshot.api_region,
            snapshot.board_identifier,
            snapshot.company_name,
        )
    provider = clean_optional_str(row.ats_provider)
    if provider is not None:
        provider = provider.lower()
    region = normalize_api_region(row.api_region)
    board_identifier = clean_optional_str(row.board_identifier)
    company_name = clean_optional_str(row.company_name)
    return provider, region, board_identifier, company_name


def is_source_discoverable(row: JobSource) -> bool:
    return snapshot_from_source_row(row) is not None


def preview_eligibility_reason(
    row: JobSource,
    *,
    snapshot: Optional[SourceSnapshot] = None,
) -> tuple[bool, Optional[str]]:
    """Return (eligible, reason) using existing preview precedence."""
    if snapshot is None:
        snapshot = snapshot_from_source_row(row)
    if not bool(row.is_active):
        return False, SOURCE_INACTIVE_REASON
    if snapshot is None:
        return False, SOURCE_NOT_DISCOVERABLE_REASON
    return True, None


def dispatch_eligibility_reason(
    row: JobSource,
    *,
    claim_state: Optional[str] = None,
    claim_authorization_expires_at: Optional[datetime] = None,
    db_now: Optional[datetime] = None,
    has_live_lease: bool = False,
    has_running_run: bool = False,
) -> tuple[bool, Optional[str]]:
    """Return dispatch eligibility and reason for a snapshot/read view.

    Precedence matches the shared contract: inactive first, then
    non-discoverable, then currently claimed.  Expired active claims, terminal
    claims, and absent claims do not block eligibility.
    """
    eligible, reason = preview_eligibility_reason(row)
    if not eligible:
        return False, reason
    if (
        row.next_discovery_at is None
        or db_now is None
        or row.next_discovery_at > db_now
    ):
        return False, SOURCE_NOT_DUE_REASON
    if (
        claim_state == "active"
        and claim_authorization_expires_at is not None
        and db_now is not None
        and claim_authorization_expires_at > db_now
    ):
        return False, DISPATCH_CLAIMED_REASON
    if has_live_lease:
        return False, SOURCE_LEASED_REASON
    if has_running_run:
        return False, SOURCE_RUN_ACTIVE_REASON
    return True, None


def sql_trimmed_whitespace_expression(column, *, dialect: str):
    """Return a SQL expression with Python-equivalent whitespace handling.

    PostgreSQL trims every Python whitespace character from both ends with
    ``btrim``.  SQLite trims the same explicit character set from both ends
    with three-argument ``trim(X, Y)``, preserving internal whitespace just
    like Python ``str.strip()``.  In both cases the expression is empty
    exactly when Python's ``str.strip()`` result is empty.
    """
    if dialect == "postgresql":
        return func.btrim(column, PYTHON_WHITESPACE_CHARS)
    if dialect == "sqlite":
        return func.trim(column, PYTHON_WHITESPACE_CHARS)
    # Documented fallback limitation: only space characters are trimmed.
    return func.trim(column)


def sql_nonblank_predicate(column, *, dialect: str):
    trimmed = sql_trimmed_whitespace_expression(column, dialect=dialect)
    return and_(column.is_not(None), func.length(trimmed) > 0)


def sql_source_discoverable_predicate(*, dialect: str):
    return and_(
        sql_nonblank_predicate(JobSource.ats_provider, dialect=dialect),
        sql_nonblank_predicate(JobSource.company_name, dialect=dialect),
        sql_nonblank_predicate(JobSource.board_identifier, dialect=dialect),
    )


def sql_claim_available_predicate(claim_model=SourceDispatchClaim, *, now_expr):
    """Claim-availability predicate for a LEFT OUTER JOIN to claims.

    The explicit ``source_id IS NULL`` branch is required because SQL three
    valued logic would otherwise turn the absent-claim row's NULL state into
    an unknown WHERE result.
    """
    return or_(
        claim_model.source_id.is_(None),
        claim_model.state != "active",
        claim_model.authorization_expires_at <= now_expr,
    )


def sql_dispatch_eligible_predicate(
    *,
    dialect: str,
    now_expr,
    claim_model=SourceDispatchClaim,
):
    return and_(
        JobSource.is_active.is_(True),
        JobSource.next_discovery_at.is_not(None),
        JobSource.next_discovery_at <= now_expr,
        sql_source_discoverable_predicate(dialect=dialect),
        sql_claim_available_predicate(claim_model, now_expr=now_expr),
        ~select(SourceExecutionLease.source_id)
        .where(
            SourceExecutionLease.source_id == JobSource.id,
            SourceExecutionLease.lease_expires_at > now_expr,
        )
        .exists(),
        ~select(DiscoveryRun.id)
        .where(
            DiscoveryRun.source_id == JobSource.id,
            DiscoveryRun.status == "running",
        )
        .exists(),
    )


def normalize_provider_filter(value: object) -> str:
    """Validate and normalize an explicit provider filter value."""
    if not isinstance(value, str):
        raise ValueError("provider must be a non-empty string.")
    cleaned = value.strip().lower()
    if not cleaned:
        raise ValueError("provider must be a non-empty string.")
    return cleaned


def sql_provider_predicate(*, dialect: str, provider: str):
    """Exact normalized provider match mirroring ``snapshot_from_source_row``."""
    return (
        func.lower(sql_trimmed_whitespace_expression(JobSource.ats_provider, dialect=dialect))
        == provider
    )


def rotation_key_expression(claim_model=SourceDispatchClaim):
    """Fair rotation key SQL expression."""
    return func.coalesce(claim_model.claimed_at, JobSource.dispatch_eligible_at)


def db_now_expression(session):
    """Return the database-current-time SQL expression for the dialect."""
    if session.bind.dialect.name == "postgresql":
        return func.clock_timestamp()
    return func.current_timestamp()
