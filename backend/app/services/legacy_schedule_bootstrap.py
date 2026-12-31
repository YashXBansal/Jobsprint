"""Bounded initialization of NULL recurring-discovery deadlines."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
from typing import Callable

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.job import JobSource


@dataclass(frozen=True)
class LegacyScheduleBootstrapSummary:
    dry_run: bool
    processed: int
    initialized: int
    skipped_inactive: int
    remaining_active: int
    provider_counts: dict[str, dict[str, int]]


def _validate_inputs(
    rollout_start_at: datetime,
    spread_window_seconds: int,
    limit: int,
) -> datetime:
    if (
        not isinstance(rollout_start_at, datetime)
        or rollout_start_at.tzinfo is None
        or rollout_start_at.utcoffset() is None
    ):
        raise ValueError("rollout_start_at must be timezone-aware.")
    if type(spread_window_seconds) is not int or spread_window_seconds <= 0:
        raise ValueError("spread_window_seconds must be a positive integer.")
    if type(limit) is not int or not 1 <= limit <= 500:
        raise ValueError("limit must be an integer between 1 and 500.")
    return rollout_start_at.astimezone(timezone.utc)


def _rollout_offset(provider: str, source_id: object, spread_window_seconds: int) -> int:
    key = f"{provider.strip().lower()}:{source_id}".encode("utf-8")
    digest = hashlib.sha256(key).digest()
    hash_value = int.from_bytes(digest[:8], "big")
    return hash_value * spread_window_seconds // (1 << 64)


def bootstrap_legacy_schedules(
    session_factory: Callable[[], Session],
    *,
    rollout_start_at: datetime,
    spread_window_seconds: int,
    limit: int = 100,
    apply: bool = False,
) -> LegacyScheduleBootstrapSummary:
    """Inspect or initialize one locked, bounded page of legacy sources."""
    rollout_start_at = _validate_inputs(
        rollout_start_at,
        spread_window_seconds,
        limit,
    )
    if not callable(session_factory):
        raise ValueError("session_factory must be callable.")

    session = session_factory()
    try:
        with session.begin():
            stmt = (
                select(JobSource)
                .where(
                    JobSource.is_active.is_(True),
                    JobSource.next_discovery_at.is_(None),
                )
                .order_by(
                    JobSource.ats_provider.asc(),
                    JobSource.id.asc(),
                )
                .limit(limit)
                .execution_options(populate_existing=True)
            )
            if session.bind.dialect.name == "postgresql":
                stmt = stmt.with_for_update(skip_locked=True)
            rows = list(session.execute(stmt).scalars())

            provider_counts: dict[str, dict[str, int]] = {}
            initialized = 0
            for source in rows:
                provider = (source.ats_provider or "").strip().lower() or "unknown"
                counts = provider_counts.setdefault(
                    provider,
                    {"candidates": 0, "initialized": 0, "skipped_inactive": 0},
                )
                counts["candidates"] += 1
                if source.next_discovery_at is not None:
                    continue
                if apply:
                    source.next_discovery_at = rollout_start_at + timedelta(
                        seconds=_rollout_offset(
                            provider,
                            source.id,
                            spread_window_seconds,
                        )
                    )
                initialized += 1
                counts["initialized"] += 1

            if apply:
                session.flush()
            inactive_counts = session.execute(
                select(
                    func.coalesce(
                        func.nullif(func.lower(func.trim(JobSource.ats_provider)), ""),
                        "unknown",
                    ),
                    func.count(),
                )
                .where(
                    JobSource.is_active.is_(False),
                    JobSource.next_discovery_at.is_(None),
                )
                .group_by(
                    func.coalesce(
                        func.nullif(func.lower(func.trim(JobSource.ats_provider)), ""),
                        "unknown",
                    )
                )
            ).all()
            skipped_inactive = 0
            for provider_value, count in inactive_counts:
                provider = provider_value or "unknown"
                counts = provider_counts.setdefault(
                    provider,
                    {"candidates": 0, "initialized": 0, "skipped_inactive": 0},
                )
                counts["skipped_inactive"] = int(count)
                skipped_inactive += int(count)
            remaining_active = session.execute(
                select(func.count())
                .select_from(JobSource)
                .where(
                    JobSource.is_active.is_(True),
                    JobSource.next_discovery_at.is_(None),
                )
            ).scalar_one()

        return LegacyScheduleBootstrapSummary(
            dry_run=not apply,
            processed=len(rows),
            initialized=initialized,
            skipped_inactive=skipped_inactive,
            remaining_active=int(remaining_active),
            provider_counts=provider_counts,
        )
    finally:
        session.close()


__all__ = [
    "LegacyScheduleBootstrapSummary",
    "bootstrap_legacy_schedules",
]
