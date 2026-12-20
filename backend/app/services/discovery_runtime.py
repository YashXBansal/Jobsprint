"""Shared production runtime composition for board discovery.

This module is the single place that wires a ``SourceExecutionLeaseService``
into both ``JobIngestionService`` and ``BoardDiscoveryService`` so the two
services receive the exact same lease-service instance.  Constructing the
runtime performs no database I/O and creates no engine; when no
``session_factory`` is supplied, ``SessionLocal`` is resolved lazily inside
``build_discovery_runtime``.

No scheduler, worker, CLI, or API wiring lives here.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Callable, Optional

from sqlalchemy.orm import Session

from app.services.board_discovery_service import (
    DEFAULT_HEARTBEAT_CLEANUP_MARGIN_SECONDS,
    BoardDiscoveryService,
)
from app.services.connectors.base import BaseConnector
from app.services.job_ingestion_service import JobIngestionService
from app.services.source_execution_lease_service import SourceExecutionLeaseService


@dataclass(frozen=True)
class DiscoveryRuntime:
    """Immutable container for the shared discovery service graph."""

    lease_service: SourceExecutionLeaseService
    ingestion_service: JobIngestionService
    discovery_service: BoardDiscoveryService


def build_discovery_runtime(
    session_factory: Optional[Callable[[], Session]] = None,
    *,
    worker_id: Optional[str] = None,
    lease_ttl_seconds: int = 300,
    heartbeat_interval_seconds: Optional[float] = None,
    cleanup_margin_seconds: float = DEFAULT_HEARTBEAT_CLEANUP_MARGIN_SECONDS,
    clock: Optional[Callable[[], datetime]] = None,
    connector_factory: Optional[Callable[[str, str], BaseConnector]] = None,
) -> DiscoveryRuntime:
    """Build the shared lease, ingestion, and discovery service graph.

    The same ``SourceExecutionLeaseService`` instance is passed to both
    ``JobIngestionService`` and ``BoardDiscoveryService``.  Existing
    constructor validation (identity and timing invariants) is intentionally
    left untouched so configuration errors propagate to the caller.
    """

    if session_factory is None:
        # Resolved only when the factory is actually called, so importing this
        # module does not initialize the SQLAlchemy engine.
        from app.core.database import SessionLocal

        session_factory = SessionLocal

    lease_service = SourceExecutionLeaseService(
        session_factory=session_factory,
        worker_id=worker_id,
        lease_ttl_seconds=lease_ttl_seconds,
    )

    ingestion_service = JobIngestionService(
        session_factory=session_factory,
        connector_factory=connector_factory,
        lease_service=lease_service,
    )

    if clock is None:
        discovery_service = BoardDiscoveryService(
            session_factory=session_factory,
            ingestion_service=ingestion_service,
            lease_service=lease_service,
            heartbeat_interval_seconds=heartbeat_interval_seconds,
            cleanup_margin_seconds=cleanup_margin_seconds,
        )
    else:
        discovery_service = BoardDiscoveryService(
            session_factory=session_factory,
            ingestion_service=ingestion_service,
            lease_service=lease_service,
            clock=clock,
            heartbeat_interval_seconds=heartbeat_interval_seconds,
            cleanup_margin_seconds=cleanup_margin_seconds,
        )

    return DiscoveryRuntime(
        lease_service=lease_service,
        ingestion_service=ingestion_service,
        discovery_service=discovery_service,
    )
