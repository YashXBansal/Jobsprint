"""Unit tests for the shared discovery runtime composition factory.

These tests construct real services with a dummy session factory that is never
called, so no live database is required.  Constructor spies delegate to the
real service classes so existing identity and timing validation still runs.
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError, is_dataclass
from datetime import datetime, timezone

import pytest

import app.services.discovery_runtime as runtime_module
from app.services.board_discovery_service import (
    DEFAULT_HEARTBEAT_CLEANUP_MARGIN_SECONDS,
    BoardDiscoveryService,
)
from app.services.discovery_runtime import (
    DiscoveryRuntime,
    build_discovery_runtime,
)
from app.services.job_ingestion_service import JobIngestionService
from app.services.source_execution_lease_service import SourceExecutionLeaseService


def _unused_session_factory():
    raise AssertionError("session_factory must not be called during construction")


@pytest.fixture
def construction_spy(monkeypatch):
    """Record constructor calls while still invoking the real constructors."""
    calls = {"lease": [], "ingestion": [], "discovery": []}
    real_lease_cls = SourceExecutionLeaseService
    real_ingestion_cls = JobIngestionService
    real_discovery_cls = BoardDiscoveryService

    def lease_factory(*args, **kwargs):
        instance = real_lease_cls(*args, **kwargs)
        calls["lease"].append(
            {"args": args, "kwargs": kwargs, "instance": instance}
        )
        return instance

    def ingestion_factory(*args, **kwargs):
        instance = real_ingestion_cls(*args, **kwargs)
        calls["ingestion"].append(
            {"args": args, "kwargs": kwargs, "instance": instance}
        )
        return instance

    def discovery_factory(*args, **kwargs):
        instance = real_discovery_cls(*args, **kwargs)
        calls["discovery"].append(
            {"args": args, "kwargs": kwargs, "instance": instance}
        )
        return instance

    monkeypatch.setattr(
        runtime_module, "SourceExecutionLeaseService", lease_factory
    )
    monkeypatch.setattr(runtime_module, "JobIngestionService", ingestion_factory)
    monkeypatch.setattr(
        runtime_module, "BoardDiscoveryService", discovery_factory
    )
    return calls


# ---------------------------------------------------------------------------
# Requirement 1: immutable runtime container
# ---------------------------------------------------------------------------


def test_discovery_runtime_is_frozen_dataclass():
    runtime = build_discovery_runtime(session_factory=_unused_session_factory)

    assert isinstance(runtime, DiscoveryRuntime)
    assert is_dataclass(runtime)

    for field_name in (
        "lease_service",
        "ingestion_service",
        "discovery_service",
    ):
        with pytest.raises(FrozenInstanceError):
            setattr(runtime, field_name, getattr(runtime, field_name))


# ---------------------------------------------------------------------------
# Requirements 2-5: construction count and exact object identity
# ---------------------------------------------------------------------------


def test_factory_constructs_exactly_one_lease_service(construction_spy):
    runtime = build_discovery_runtime(session_factory=_unused_session_factory)

    assert len(construction_spy["lease"]) == 1
    assert construction_spy["lease"][0]["instance"] is runtime.lease_service
    assert len(construction_spy["ingestion"]) == 1
    assert len(construction_spy["discovery"]) == 1
    assert isinstance(runtime.lease_service, SourceExecutionLeaseService)


def test_ingestion_service_receives_exact_lease_service_instance(
    construction_spy,
):
    runtime = build_discovery_runtime(session_factory=_unused_session_factory)

    ingestion_call = construction_spy["ingestion"][0]
    assert ingestion_call["kwargs"]["lease_service"] is runtime.lease_service
    assert runtime.ingestion_service.lease_service is runtime.lease_service


def test_discovery_service_receives_exact_lease_service_instance(
    construction_spy,
):
    runtime = build_discovery_runtime(session_factory=_unused_session_factory)

    discovery_call = construction_spy["discovery"][0]
    assert discovery_call["kwargs"]["lease_service"] is runtime.lease_service
    assert isinstance(runtime.discovery_service, BoardDiscoveryService)


def test_discovery_service_receives_exact_ingestion_service_instance(
    construction_spy,
):
    runtime = build_discovery_runtime(session_factory=_unused_session_factory)

    discovery_call = construction_spy["discovery"][0]
    assert (
        discovery_call["kwargs"]["ingestion_service"]
        is runtime.ingestion_service
    )
    assert isinstance(runtime.ingestion_service, JobIngestionService)


# ---------------------------------------------------------------------------
# Requirements 6-7: session-factory injection and lazy SessionLocal resolution
# ---------------------------------------------------------------------------


def test_factory_propagates_injected_session_factory(construction_spy):
    def injected_session_factory():
        raise AssertionError("session_factory must not be called here")

    runtime = build_discovery_runtime(
        session_factory=injected_session_factory
    )

    assert runtime.lease_service is not None
    for call_group in ("lease", "ingestion", "discovery"):
        assert (
            construction_spy[call_group][0]["kwargs"]["session_factory"]
            is injected_session_factory
        )


def test_factory_resolves_session_local_lazily_when_not_injected(
    monkeypatch, construction_spy
):
    import app.core.database as database_module

    def session_local_sentinel():
        raise AssertionError("resolved SessionLocal must not be called here")

    # The symbol must not be captured at discovery_runtime import time.
    assert not hasattr(runtime_module, "SessionLocal")

    monkeypatch.setattr(
        database_module, "SessionLocal", session_local_sentinel
    )

    runtime = build_discovery_runtime()

    assert runtime.lease_service is not None
    for call_group in ("lease", "ingestion", "discovery"):
        assert (
            construction_spy[call_group][0]["kwargs"]["session_factory"]
            is session_local_sentinel
        )


# ---------------------------------------------------------------------------
# Requirement 8: constructor/configuration errors propagate
# ---------------------------------------------------------------------------


def test_configuration_error_propagates():
    with pytest.raises(ValueError, match="lease_ttl_seconds must be greater"):
        build_discovery_runtime(
            session_factory=_unused_session_factory,
            lease_ttl_seconds=1,
        )


def test_constructor_error_propagates(monkeypatch):
    class LeaseConstructionError(RuntimeError):
        pass

    failure = LeaseConstructionError("lease construction failed")

    def failing_lease_factory(*args, **kwargs):
        raise failure

    monkeypatch.setattr(
        runtime_module, "SourceExecutionLeaseService", failing_lease_factory
    )

    with pytest.raises(LeaseConstructionError) as exc_info:
        build_discovery_runtime(session_factory=_unused_session_factory)

    assert exc_info.value is failure


# ---------------------------------------------------------------------------
# Timing defaults and clock forwarding
# ---------------------------------------------------------------------------


def test_factory_preserves_defaults_and_omits_none_clock(construction_spy):
    build_discovery_runtime(session_factory=_unused_session_factory)

    lease_kwargs = construction_spy["lease"][0]["kwargs"]
    assert lease_kwargs["lease_ttl_seconds"] == 300
    assert lease_kwargs["worker_id"] is None

    discovery_kwargs = construction_spy["discovery"][0]["kwargs"]
    assert discovery_kwargs["heartbeat_interval_seconds"] is None
    assert (
        discovery_kwargs["cleanup_margin_seconds"]
        == DEFAULT_HEARTBEAT_CLEANUP_MARGIN_SECONDS
    )
    assert "clock" not in discovery_kwargs


def test_factory_forwards_explicit_clock(construction_spy):
    def clock():
        return datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)

    build_discovery_runtime(
        session_factory=_unused_session_factory,
        clock=clock,
    )

    discovery_kwargs = construction_spy["discovery"][0]["kwargs"]
    assert discovery_kwargs["clock"] is clock
