"""WP4 U3 failure/backoff, broker outage, reconciliation, and crash-recovery integration tests."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import subprocess
import time
from typing import Any, Optional
import uuid

from sqlalchemy import func, select, update

from app.models.job import DiscoveryRun, JobSource, SourceExecutionLease

from .conftest import (
    IntegrationTestConfig,
    PgAlembicIntegrationFixture,
    RedisQueueHarness,
    WorkerLifecycle,
)
from .fake_connector_barrier import (
    BARRIER_NAMESPACE_ENV,
    BLOCK_TIMEOUT_ENV,
    STATE_RELEASE_REQUESTED,
    STATE_RELEASED,
)
from .test_worker_broker_integration import (
    _claim_expiry_remaining_seconds,
    _claim_is_expired,
    _claim_snapshot,
    _diagnostics,
    _fake_fetch_count,
    _graceful_stop_and_capture_logs,
    _job_count_for_source,
    _lease_is_expired,
    _lease_snapshot,
    _posting_count,
    _run_snapshots,
    _set_source_first_in_rotation,
    _start_worker,
    _task_log_count,
    _wait_for_terminal_run,
    _worker_execution_pid,
)
from .test_recurring_discovery_lifecycle import (
    _make_source_due,
    _schedule_policy_env,
    _schedule_state,
    _scheduler_env,
    _start_scheduler,
)

_POLL_INTERVAL_SECONDS = 0.1
_SCENARIO_BOARDS = (
    "wp4-c-backoff",
    "wp4-d-valid-retry",
    "wp4-e-invalid-retry",
    "wp4-f-partial",
)
_DISPATCH_CYCLE_STARTED = "Discovery scheduler dispatch cycle started"


def _log_line_count(logs: str, fragment: str) -> int:
    return sum(1 for line in logs.splitlines() if fragment in line)


def _isolated_redis_container_id() -> str:
    result = subprocess.run(
        [
            "docker",
            "ps",
            "-a",
            "--filter",
            "name=jobsprint-wp4-u2-redis",
            "--format",
            "{{.ID}}",
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    container_id = (result.stdout or "").strip()
    if result.returncode != 0 or not container_id:
        raise AssertionError(
            "Unable to locate the isolated jobsprint-wp4-u2-redis container."
        )
    return container_id


def _isolated_redis_is_running(container_id: str) -> bool:
    result = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Running}}", container_id],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    return result.returncode == 0 and (result.stdout or "").strip() == "True"


def _stop_isolated_redis() -> None:
    container_id = _isolated_redis_container_id()
    result = subprocess.run(
        ["docker", "stop", container_id],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, "Unable to stop the isolated Redis container."


def _start_isolated_redis() -> None:
    container_id = _isolated_redis_container_id()
    result = subprocess.run(
        ["docker", "start", container_id],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, "Unable to start the isolated Redis container."


def _ensure_isolated_redis_running() -> None:
    container_id = _isolated_redis_container_id()
    if not _isolated_redis_is_running(container_id):
        _start_isolated_redis()


def _safe_queue_depth(redis_harness: RedisQueueHarness) -> Optional[int]:
    try:
        return int(redis_harness.queue_depth())
    except Exception:
        return None


def _lease_heartbeat_at(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> Optional[datetime]:
    with pg.session_factory() as session:
        return session.execute(
            select(SourceExecutionLease.heartbeat_at).where(
                SourceExecutionLease.source_id == source_id
            )
        ).scalar_one_or_none()


def _db_clock_at_or_after(
    pg: PgAlembicIntegrationFixture,
    moment: datetime,
) -> bool:
    with pg.session_factory() as session:
        return bool(
            session.execute(
                select(func.clock_timestamp() >= moment)
            ).scalar_one()
        )


def _age_lease_expiry(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
    *,
    seconds_in_past: float,
) -> None:
    """Controlled test-only aging of the isolated DB lease timestamp.

    The real lease, worker ownership, fencing generation, and production
    reconciliation service are used unchanged; only this isolated test row's
    expiry is moved into the past so the bounded test does not wait 300
    seconds for the production lease TTL.
    """
    with pg.session_factory() as session:
        with session.begin():
            result = session.execute(
                update(SourceExecutionLease)
                .where(SourceExecutionLease.source_id == source_id)
                .values(
                    lease_expires_at=(
                        func.clock_timestamp()
                        - func.make_interval(
                            0, 0, 0, 0, 0, 0, float(seconds_in_past)
                        )
                    )
                )
            )
            if result.rowcount != 1:
                raise AssertionError(
                    "Fixture-owned source lease row was not updated."
                )


def _seed_scenario_sources(
    pg: PgAlembicIntegrationFixture,
) -> dict[str, uuid.UUID]:
    sources: dict[str, uuid.UUID] = {}
    for board in _SCENARIO_BOARDS:
        source_id = pg.seed_source(board_identifier=board)
        _make_source_due(pg, source_id)
        _set_source_first_in_rotation(pg, source_id)
        sources[board] = source_id
    return sources


def test_wp4_u3_scenario_c_failure_backoff_retry_after_and_partial(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    sources = _seed_scenario_sources(pg)

    scheduler = _start_scheduler(
        worker_lifecycle,
        env=_scheduler_env(
            greenhouse_admission="0.2",
            tick="0.1",
        ),
    )
    first_source_id = next(iter(sources.values()))
    worker = _start_worker(
        worker_lifecycle,
        integration_test_config,
        extra_env=_schedule_policy_env(),
        diagnostics=lambda: _diagnostics(
            pg,
            redis_harness,
            None,
            first_source_id,
        ),
    )

    def terminal_states() -> bool:
        for source_id in sources.values():
            runs = _run_snapshots(pg, source_id)
            if len(runs) != 1:
                return False
            if runs[0].status not in {"failed", "partial"}:
                return False
        if redis_harness.queue_depth() != 0:
            return False
        return True

    wait_until(
        terminal_states,
        timeout=60.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="Scenario C terminal runs for all sources",
        diagnostics=lambda: {
            "runs": {
                board: [
                    {"status": run.status, "error": run.error_message}
                    for run in _run_snapshots(pg, source_id)
                ]
                for board, source_id in sources.items()
            },
            "queue_depth": redis_harness.queue_depth(),
        },
    )

    for board in ("wp4-c-backoff", "wp4-d-valid-retry", "wp4-e-invalid-retry"):
        source_id = sources[board]
        runs = _run_snapshots(pg, source_id)
        assert len(runs) == 1
        assert runs[0].status == "failed"
        state = _schedule_state(pg, source_id)
        assert state.schedule_failure_count == 1
        delay = (state.next_discovery_at - state.db_now).total_seconds()
        if board == "wp4-c-backoff":
            assert 55.0 <= delay <= 70.0
        elif board == "wp4-d-valid-retry":
            assert delay >= 119.0
        else:
            assert 55.0 <= delay <= 70.0

    source_id = sources["wp4-f-partial"]
    runs = _run_snapshots(pg, source_id)
    assert len(runs) == 1
    assert runs[0].status == "partial"
    assert runs[0].fetched_count == 2
    assert runs[0].inserted_count == 1
    state = _schedule_state(pg, source_id)
    assert state.schedule_failure_count == 0
    delay = (state.next_discovery_at - state.db_now).total_seconds()
    assert 3595.0 <= delay <= 3660.0

    with pg.session_factory() as session:
        rows = session.execute(
            select(JobSource.is_active).where(
                JobSource.id.in_(list(sources.values()))
            )
        ).scalars().all()
    assert rows == [True, True, True, True]

    worker_logs = worker.logs()
    assert _fake_fetch_count(worker_logs) == 4
    assert _task_log_count(worker_logs, "received") == 4

    # Boundary-observation window: every persisted retry deadline is in the
    # future, so several real scheduler ticks must produce no new claim
    # generation, run, queue delivery, or connector fetch. This observes only
    # the first persisted retry delay for each source; it does not claim
    # repeated-failure backoff progression end to end.
    for source_id in sources.values():
        state = _schedule_state(pg, source_id)
        assert state.next_discovery_at is not None
        assert state.next_discovery_at > state.db_now
    states_before = {
        board: _schedule_state(pg, source_id)
        for board, source_id in sources.items()
    }
    claims_before = {
        board: _claim_snapshot(pg, source_id)
        for board, source_id in sources.items()
    }
    runs_before = {
        board: _run_snapshots(pg, source_id)
        for board, source_id in sources.items()
    }
    for board, source_id in sources.items():
        assert claims_before[board] is not None
        assert claims_before[board].state == "consumed"
    queue_before = redis_harness.queue_depth()
    assert queue_before == 0
    fetches_before = _fake_fetch_count(worker.logs())
    received_before = _task_log_count(worker.logs(), "received")
    dispatch_ticks_before = _log_line_count(
        scheduler.logs(), _DISPATCH_CYCLE_STARTED
    )

    observation_deadline = time.monotonic() + 3.0
    while time.monotonic() < observation_deadline:
        assert {
            board: _claim_snapshot(pg, source_id)
            for board, source_id in sources.items()
        } == claims_before
        assert {
            board: _run_snapshots(pg, source_id)
            for board, source_id in sources.items()
        } == runs_before
        assert redis_harness.queue_depth() == queue_before
        assert _fake_fetch_count(worker.logs()) == fetches_before
        assert _task_log_count(worker.logs(), "received") == received_before
        time.sleep(0.2)

    assert (
        _log_line_count(scheduler.logs(), _DISPATCH_CYCLE_STARTED)
        - dispatch_ticks_before
        >= 2
    )
    for board, source_id in sources.items():
        state = _schedule_state(pg, source_id)
        assert state.schedule_failure_count == states_before[board].schedule_failure_count
        assert state.next_discovery_at == states_before[board].next_discovery_at
        assert state.next_discovery_at is not None
        assert state.next_discovery_at > state.db_now


def test_wp4_u3_scenario_d_broker_outage_expiry_and_generation_2_reclaim(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    source_id = pg.seed_source(board_identifier="wp4-a-outage")
    with pg.session_factory() as session:
        with session.begin():
            session.execute(
                update(JobSource)
                .where(JobSource.id == source_id)
                .values(
                    dispatch_eligible_at=(
                        datetime.now(timezone.utc) + timedelta(seconds=60)
                    )
                )
            )

    scheduler_env = _scheduler_env(
        greenhouse_admission="0.2",
        tick="0.1",
        extra={
            # Reservation TTL must exceed the publish-attempt budget, or the
            # pre-publish guard deterministically releases every claim
            # (insufficient_window_released) before publication is attempted.
            # The delivery TTL provides a valid unexpired authorization window
            # for the worker to start and consume the reclaimed generation; it
            # does not weaken any expiry validation.
            "DISCOVERY_DISPATCH_RESERVATION_TTL_SECONDS": "20.0",
            "DISCOVERY_DISPATCH_PUBLISH_ATTEMPT_BUDGET_SECONDS": "10.0",
            "DISCOVERY_DISPATCH_DELIVERY_TTL_SECONDS": "120.0",
        },
    )
    scheduler = _start_scheduler(worker_lifecycle, env=scheduler_env)
    _stop_isolated_redis()
    try:
        # Make the source due only after Redis is verifiably down; otherwise
        # the scheduler can publish generation 1 before the stop completes.
        with pg.session_factory() as session:
            with session.begin():
                session.execute(
                    update(JobSource)
                    .where(JobSource.id == source_id)
                    .values(
                        dispatch_eligible_at=(
                            datetime.now(timezone.utc) - timedelta(seconds=1)
                        )
                    )
                )
        wait_until(
            lambda: _claim_snapshot(pg, source_id) is not None,
            timeout=25.0,
            interval=_POLL_INTERVAL_SECONDS,
            description="first dispatch claim while Redis is unavailable",
            diagnostics=lambda: {"claim": _claim_snapshot(pg, source_id)},
        )
        first_claim = _claim_snapshot(pg, source_id)
        assert first_claim is not None
        assert first_claim.state == "active"
        assert first_claim.published_at is None
        assert first_claim.dispatch_version == 1
        assert first_claim.consumed_at is None
        assert not _claim_is_expired(pg, source_id)
        assert _safe_queue_depth(redis_harness) is None
        assert _run_snapshots(pg, source_id) == []
        current_claim = _claim_snapshot(pg, source_id)
        assert current_claim is not None
        assert current_claim.dispatch_version == 1

        # Keep Redis unavailable until generation 1's authorization has
        # expired so generation 1 can never be published; the only recovery
        # path is then a generation-2 reclaim followed by a fresh publication
        # whose authorization is extended once by the delivery TTL (120s).
        # Generation 2's publish-attempt budget (10s) covers restoring Redis,
        # without weakening any expiry validation.
        wait_until(
            lambda: bool(
                _db_clock_at_or_after(pg, first_claim.authorization_expires_at)
            ),
            timeout=30.0,
            interval=_POLL_INTERVAL_SECONDS,
            description="generation-1 claim authorization expiry",
            diagnostics=lambda: {
                "claim": _claim_snapshot(pg, source_id),
                "first_generation_expires_at": first_claim.authorization_expires_at,
            },
        )
        _start_isolated_redis()
        # Wait for the generation-2 reclaim to be published with a valid
        # unexpired authorization window; never accept a failed or
        # zero-ingestion run.
        wait_until(
            lambda: (
                (lambda current: current is not None
                 and current.dispatch_version == 2
                 and current.state == "active"
                 and current.published_at is not None
                 and current.consumed_at is None
                 and not _claim_is_expired(pg, source_id)
                 and (_claim_expiry_remaining_seconds(pg, source_id) or 0.0)
                 > 10.0)(_claim_snapshot(pg, source_id))
            ),
            timeout=90.0,
            interval=_POLL_INTERVAL_SECONDS,
            description="generation-2 reclaim with valid unexpired publication",
            diagnostics=lambda: {
                "claim": _claim_snapshot(pg, source_id),
                "expiry_remaining": _claim_expiry_remaining_seconds(
                    pg, source_id
                ),
            },
        )
        published_claim = _claim_snapshot(pg, source_id)
        assert published_claim is not None
        assert published_claim.dispatch_version == 2
        assert published_claim.claim_token != first_claim.claim_token
        assert published_claim.published_at is not None
        assert published_claim.consumed_at is None
        assert not _claim_is_expired(pg, source_id)
        assert _claim_expiry_remaining_seconds(pg, source_id) > 10.0
        assert redis_harness.queue_depth() == 1

        worker = _start_worker(
            worker_lifecycle,
            integration_test_config,
            extra_env=_schedule_policy_env(),
            diagnostics=lambda: _diagnostics(
                pg,
                redis_harness,
                None,
                source_id,
            ),
        )
        runs = _wait_for_terminal_run(
            pg,
            redis_harness,
            worker,
            source_id,
            wait_until,
            expected_runs=1,
        )
        assert len(runs) == 1
        assert runs[0].status == "completed"
        assert runs[0].fetched_count == 2
        assert runs[0].inserted_count == 2
        assert _posting_count(pg, source_id) == 2
        assert _job_count_for_source(pg, source_id) == 2
        executed_claim = _claim_snapshot(pg, source_id)
        assert executed_claim is not None
        assert executed_claim.state == "consumed"
        assert executed_claim.dispatch_version == 2
        assert executed_claim.claim_token == published_claim.claim_token
        assert executed_claim.claim_token != first_claim.claim_token
        assert executed_claim.consumed_at is not None

        # Stale-token rejection lives in the durable claim protocol, not the
        # publisher: the superseded generation-1 token must be rejected and
        # must not consume, mutate, or create a run.
        from app.services.source_dispatch_service import SourceDispatchService

        stale_consume = SourceDispatchService(
            pg.session_factory,
            reservation_ttl_seconds=30,
            delivery_ttl_seconds=60,
            publish_attempt_budget_seconds=5,
            max_dispatch_limit=1,
            statement_timeout_ms=5000,
            lock_timeout_ms=2000,
            dispatcher_id="wp4-u3-stale-envelope-check",
        ).consume_claim_for_run(
            source_id,
            first_claim.claim_token,
            1,
            fencing_version=0,
        )
        assert stale_consume.status == "superseded"
        assert stale_consume.run_id is None
        assert _claim_snapshot(pg, source_id) == executed_claim
        assert redis_harness.queue_depth() == 0
        assert len(_run_snapshots(pg, source_id)) == 1

        worker_logs = worker.logs()
        scheduler_logs = scheduler.logs()
        assert first_claim.claim_token not in worker_logs
        assert first_claim.claim_token not in scheduler_logs
        assert published_claim.claim_token not in worker_logs
        assert published_claim.claim_token not in scheduler_logs
    finally:
        _ensure_isolated_redis_running()


def test_wp4_u3_scenario_g_reconciliation_defers_active_lease_then_fails_expired_run(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    del integration_test_config, integration_queue_name, integration_redis_fixture
    pg = pg_alembic_integration_fixture
    source_id = pg.seed_source()
    _set_source_first_in_rotation(pg, source_id)
    cli = worker_lifecycle.run_dispatch_cli(limit=1)
    assert cli.returncode == 0
    claim = _claim_snapshot(pg, source_id)
    assert claim is not None and claim.state == "active"

    from app.services.discovery_run_reconciliation_service import (
        DiscoveryRunReconciliationService,
    )
    from app.services.source_dispatch_service import SourceDispatchService
    from app.services.source_execution_lease_service import (
        SourceExecutionLeaseService,
    )

    lease_service = SourceExecutionLeaseService(
        pg.session_factory,
        worker_id=f"wp4-u3-reconcile-{uuid.uuid4().hex[:8]}",
        lease_ttl_seconds=5,
    )
    acquired = lease_service.acquire(source_id)
    assert acquired.status == "acquired"
    assert acquired.grant is not None
    dispatch_service = SourceDispatchService(
        pg.session_factory,
        reservation_ttl_seconds=30,
        delivery_ttl_seconds=60,
        publish_attempt_budget_seconds=5,
        max_dispatch_limit=1,
        statement_timeout_ms=5000,
        lock_timeout_ms=2000,
        dispatcher_id="wp4-u3-reconcile",
    )
    consumed = dispatch_service.consume_claim_for_run(
        source_id,
        claim.claim_token,
        claim.dispatch_version,
        fencing_version=acquired.grant.fencing_version,
        started_at=datetime.now(timezone.utc),
    )
    assert consumed.status == "consumed"
    assert consumed.run_id is not None

    # Snapshot the exact lease ownership/expiry/fencing generation and the
    # persisted schedule before the first reconciliation attempt.
    lease_before = _lease_snapshot(pg, source_id)
    assert lease_before is not None
    assert lease_before[0] is not None
    assert lease_before[1] is not None
    assert not _lease_is_expired(pg, source_id)
    state_before = _schedule_state(pg, source_id)

    reconciler = DiscoveryRunReconciliationService(pg.session_factory)
    stale_before = datetime.now(timezone.utc) + timedelta(days=1)
    first = reconciler.reconcile_stale_runs(
        stale_before=stale_before,
        source_id=source_id,
    )
    assert first.deferred_count == 1
    assert first.items[0].reason == "active_matching_lease"
    assert _run_snapshots(pg, source_id)[0].status == "running"
    lease_after_defer = _lease_snapshot(pg, source_id)
    assert lease_after_defer == lease_before
    state_after_defer = _schedule_state(pg, source_id)
    assert state_after_defer.schedule_failure_count == state_before.schedule_failure_count
    assert state_after_defer.next_discovery_at == state_before.next_discovery_at

    wait_until(
        lambda: _lease_is_expired(pg, source_id),
        timeout=15.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="execution lease to expire",
        diagnostics=lambda: {
            "lease_expired": _lease_is_expired(pg, source_id),
        },
    )
    second = reconciler.reconcile_stale_runs(
        stale_before=stale_before,
        source_id=source_id,
    )
    assert second.reconciled_count == 1
    assert second.items[0].reason == "matching_lease_expired"
    failed_run = _run_snapshots(pg, source_id)[0]
    assert failed_run.status == "failed"
    metadata = failed_run.execution_metadata
    assert set(metadata) == {
        "fencing_version",
        "interrupted",
        "reconciled",
        "reconciliation_reason",
        "reconciled_at",
    }
    assert type(metadata["fencing_version"]) is int
    assert metadata["fencing_version"] == acquired.grant.fencing_version
    assert metadata["fencing_version"] == lease_before[2]
    assert metadata["interrupted"] is True
    assert metadata["reconciled"] is True
    assert metadata["reconciliation_reason"] == "matching_lease_expired"
    assert "claim_token" not in metadata
    with pg.session_factory() as session:
        persisted = session.get(DiscoveryRun, consumed.run_id)
        assert persisted is not None
        assert persisted.error_message == "ReconciledStaleRun"
        assert persisted.status == "failed"
        finished_at = persisted.finished_at
        assert finished_at is not None
        assert datetime.fromisoformat(metadata["reconciled_at"]) == finished_at

    # The failure schedule is applied exactly once and the lease ownership,
    # expiry, and fencing generation are retained (not reset).
    lease_after_reconcile = _lease_snapshot(pg, source_id)
    assert lease_after_reconcile == lease_before
    state_after_reconcile = _schedule_state(pg, source_id)
    assert (
        state_after_reconcile.schedule_failure_count
        == state_before.schedule_failure_count + 1
    )
    assert state_after_reconcile.next_discovery_at is not None
    assert state_after_reconcile.next_discovery_at != state_before.next_discovery_at
    delay = (
        state_after_reconcile.next_discovery_at - state_after_reconcile.db_now
    ).total_seconds()
    assert 55.0 <= delay <= 120.0

    third = reconciler.reconcile_stale_runs(
        stale_before=stale_before,
        source_id=source_id,
    )
    assert third.candidate_count == 0
    with pg.session_factory() as session:
        persisted = session.get(DiscoveryRun, consumed.run_id)
        assert persisted is not None
        assert persisted.status == "failed"
        assert persisted.finished_at == finished_at
        assert persisted.error_message == "ReconciledStaleRun"
        assert persisted.execution_metadata == metadata
    state_after_repeat = _schedule_state(pg, source_id)
    assert (
        state_after_repeat.schedule_failure_count
        == state_after_reconcile.schedule_failure_count
    )
    assert (
        state_after_repeat.next_discovery_at
        == state_after_reconcile.next_discovery_at
    )
    assert _lease_snapshot(pg, source_id) == lease_before
    assert _posting_count(pg, source_id) == 0


def test_wp4_u3_scenario_e2_forced_crash_lease_expiry_reconciliation_and_replacement(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    del integration_queue_name
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    board = "wp4-b-barrier"
    source_id = pg.seed_source(board_identifier=board)
    _make_source_due(pg, source_id)

    namespace = f"wp4e2{uuid.uuid4().hex[:12]}"
    barrier = redis_harness.create_fake_connector_barrier(
        provider="greenhouse",
        board_identifier=board,
        namespace=namespace,
    )
    worker_env = {
        **_schedule_policy_env(),
        BARRIER_NAMESPACE_ENV: namespace,
        BLOCK_TIMEOUT_ENV: "180",
    }
    scheduler = _start_scheduler(
        worker_lifecycle,
        env=_scheduler_env(
            greenhouse_admission="0.2",
            tick="0.1",
            extra={
                "DISCOVERY_SCHEDULER_RECONCILIATION_INTERVAL_SECONDS": "1.0",
                "DISCOVERY_SCHEDULER_RECONCILIATION_STALE_SECONDS": "1.0",
            },
        ),
    )
    worker = _start_worker(
        worker_lifecycle,
        integration_test_config,
        extra_env=worker_env,
        diagnostics=lambda: _diagnostics(pg, redis_harness, None, source_id),
    )

    # Wait for the real scheduler to publish and the worker to consume the
    # claim and enter the deterministic test-only connector barrier.
    barrier_deadline = time.monotonic() + 60.0
    while barrier.state() != "entered":
        assert time.monotonic() < barrier_deadline, (
            "Worker did not enter the fake connector barrier in time; "
            f"observed_state={barrier.state()!r}"
        )
        time.sleep(_POLL_INTERVAL_SECONDS)

    consumed_claim = _claim_snapshot(pg, source_id)
    assert consumed_claim is not None
    assert consumed_claim.state == "consumed"
    assert consumed_claim.dispatch_version == 1
    assert consumed_claim.consumed_at is not None
    runs = _run_snapshots(pg, source_id)
    assert len(runs) == 1
    assert runs[0].status == "running"
    lease_initial = _lease_snapshot(pg, source_id)
    assert lease_initial is not None
    assert lease_initial[0] is not None
    assert lease_initial[1] is not None
    assert lease_initial[2] == 1
    assert not _lease_is_expired(pg, source_id)
    initial_heartbeat = _lease_heartbeat_at(pg, source_id)
    assert initial_heartbeat is not None
    schedule_before_crash = _schedule_state(pg, source_id)

    # Production lease heartbeats renew every 60 seconds; wait for one real
    # renewal to prove the heartbeat is live before the forced kill.
    wait_until(
        lambda: (
            (lambda heartbeat: heartbeat is not None and heartbeat > initial_heartbeat)(
                _lease_heartbeat_at(pg, source_id)
            )
        ),
        timeout=100.0,
        interval=0.25,
        description="real production lease heartbeat renewal",
        diagnostics=lambda: {
            "heartbeat_at": _lease_heartbeat_at(pg, source_id),
            "initial_heartbeat_at": initial_heartbeat,
            "lease": _lease_snapshot(pg, source_id),
            "run_statuses": [row.status for row in _run_snapshots(pg, source_id)],
        },
    )
    lease_after_renewal = _lease_snapshot(pg, source_id)
    heartbeat_after_renewal = _lease_heartbeat_at(pg, source_id)
    assert lease_after_renewal is not None
    assert lease_after_renewal[0] == lease_initial[0]
    assert lease_after_renewal[2] == lease_initial[2]
    assert heartbeat_after_renewal is not None
    assert heartbeat_after_renewal > initial_heartbeat
    renewed_expires_at = lease_after_renewal[1]
    assert renewed_expires_at is not None
    assert lease_initial[1] is not None
    assert renewed_expires_at > lease_initial[1]
    assert barrier.state() == "entered"

    # Force-kill the worker's executing prefork child while it is blocked at
    # the connector boundary.
    victim = _worker_execution_pid(
        worker,
        wait_until,
        diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
    )
    worker.force_kill_child(victim)
    wait_until(
        lambda: victim not in worker.child_pids(),
        timeout=15.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="force-killed worker child removal",
        diagnostics=lambda: {
            "victim_pid": victim,
            "child_pids": worker.child_pids(),
            "test_state": _diagnostics(pg, redis_harness, worker, source_id),
        },
    )
    lease_after_kill = (
        _lease_snapshot(pg, source_id),
        _lease_heartbeat_at(pg, source_id),
    )
    assert lease_after_kill == (lease_after_renewal, heartbeat_after_renewal)

    deferral_marker = (
        "reconciliation cycle finished candidates=1 reconciled=0 deferred=1"
    )
    deferrals_before_observation = _log_line_count(
        scheduler.logs(), deferral_marker
    )

    # Observe one full production renewal interval after the kill: the
    # heartbeat timestamp and lease expiry must not advance, and scheduler
    # reconciliation must keep deferring while the matching lease is active.
    observation_deadline = time.monotonic() + 65.0
    while time.monotonic() < observation_deadline:
        assert (
            _lease_snapshot(pg, source_id),
            _lease_heartbeat_at(pg, source_id),
        ) == lease_after_kill
        assert not _lease_is_expired(pg, source_id)
        assert _claim_snapshot(pg, source_id) == consumed_claim
        current_runs = _run_snapshots(pg, source_id)
        assert len(current_runs) == 1
        assert current_runs[0].status == "running"
        current_state = _schedule_state(pg, source_id)
        assert (
            current_state.schedule_failure_count
            == schedule_before_crash.schedule_failure_count
        )
        assert (
            current_state.next_discovery_at
            == schedule_before_crash.next_discovery_at
        )
        time.sleep(0.5)
    assert (
        _log_line_count(scheduler.logs(), deferral_marker)
        >= deferrals_before_observation + 1
    )

    # Controlled test-only aging of this isolated DB lease expires the real
    # lease row; the production scheduler reconciliation service then
    # terminalizes the abandoned running run and applies the failure schedule
    # exactly once.
    _age_lease_expiry(pg, source_id, seconds_in_past=60.0)
    assert _lease_is_expired(pg, source_id)
    lease_before_reconcile = _lease_snapshot(pg, source_id)
    assert lease_before_reconcile is not None

    reconciled_marker = "reconciliation cycle finished candidates=1 reconciled=1"
    wait_until(
        lambda: _log_line_count(scheduler.logs(), reconciled_marker) >= 1,
        timeout=15.0,
        interval=0.2,
        description="scheduler reconciliation after lease expiry",
        diagnostics=lambda: {
            "scheduler_tail": scheduler.logs()[-4000:],
            "lease": _lease_snapshot(pg, source_id),
            "runs": [row.status for row in _run_snapshots(pg, source_id)],
            "schedule": _schedule_state(pg, source_id),
        },
    )
    assert _log_line_count(scheduler.logs(), reconciled_marker) == 1

    reconciled_runs = _run_snapshots(pg, source_id)
    assert len(reconciled_runs) == 1
    reconciled_run = reconciled_runs[0]
    assert reconciled_run.status == "failed"
    assert reconciled_run.execution_metadata["reconciled"] is True
    assert (
        reconciled_run.execution_metadata["reconciliation_reason"]
        == "matching_lease_expired"
    )
    assert "claim_token" not in reconciled_run.execution_metadata
    with pg.session_factory() as session:
        persisted = session.get(DiscoveryRun, reconciled_run.run_id)
        assert persisted is not None
        assert persisted.status == "failed"
        assert persisted.error_message == "ReconciledStaleRun"
        assert persisted.finished_at is not None
        reconciled_finished_at = persisted.finished_at

    lease_after_reconcile = _lease_snapshot(pg, source_id)
    assert lease_after_reconcile == lease_before_reconcile
    state_after_reconcile = _schedule_state(pg, source_id)
    assert state_after_reconcile.schedule_failure_count == 1
    assert state_after_reconcile.next_discovery_at is not None
    retry_delay = (
        state_after_reconcile.next_discovery_at - state_after_reconcile.db_now
    ).total_seconds()
    assert 55.0 <= retry_delay <= 120.0
    assert _claim_snapshot(pg, source_id) == consumed_claim

    # No retry claim, run, queue delivery, or fetch before the persisted
    # deadline while the real scheduler keeps ticking. Capture the crashed
    # worker's connector fetch count immediately before the observation.
    old_worker_fetches_before_wait = _fake_fetch_count(worker.logs())
    assert old_worker_fetches_before_wait == 1
    queue_before_wait = redis_harness.queue_depth()
    assert queue_before_wait == 0
    dispatch_before_wait = _log_line_count(
        scheduler.logs(), _DISPATCH_CYCLE_STARTED
    )
    wait_deadline = time.monotonic() + 3.5
    while time.monotonic() < wait_deadline:
        assert _claim_snapshot(pg, source_id) == consumed_claim
        assert _run_snapshots(pg, source_id) == reconciled_runs
        assert _lease_snapshot(pg, source_id) == lease_after_reconcile
        current_state = _schedule_state(pg, source_id)
        assert (
            current_state.schedule_failure_count
            == state_after_reconcile.schedule_failure_count
        )
        assert (
            current_state.next_discovery_at
            == state_after_reconcile.next_discovery_at
        )
        assert redis_harness.queue_depth() == queue_before_wait
        assert (
            _fake_fetch_count(worker.logs()) == old_worker_fetches_before_wait
        )
        assert _log_line_count(scheduler.logs(), reconciled_marker) == 1
        time.sleep(0.2)
    assert (
        _log_line_count(scheduler.logs(), _DISPATCH_CYCLE_STARTED)
        - dispatch_before_wait
        >= 2
    )
    deadline_state = _schedule_state(pg, source_id)
    assert deadline_state.next_discovery_at is not None
    assert deadline_state.next_discovery_at > deadline_state.db_now
    with pg.session_factory() as session:
        persisted = session.get(DiscoveryRun, reconciled_run.run_id)
        assert persisted is not None
        assert persisted.finished_at == reconciled_finished_at

    old_worker_logs = _graceful_stop_and_capture_logs(
        worker,
        diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
    )
    assert _fake_fetch_count(old_worker_logs) == 1

    barrier.cleanup()
    assert barrier.state() == STATE_RELEASE_REQUESTED

    # Controlled test-owned row update moves the retry deadline into the past
    # so the next generation can be claimed without waiting for real time.
    _make_source_due(pg, source_id)
    wait_until(
        lambda: (
            (lambda current: current is not None
             and current.state == "active"
             and current.dispatch_version == 2
             and current.published_at is not None
             and current.consumed_at is None)(_claim_snapshot(pg, source_id))
        ),
        timeout=30.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="generation-2 dispatch claim after retry deadline",
        diagnostics=lambda: {
            "claim": _claim_snapshot(pg, source_id),
            "schedule": _schedule_state(pg, source_id),
            "queue_depth": redis_harness.queue_depth(),
        },
    )
    retry_claim = _claim_snapshot(pg, source_id)
    assert retry_claim is not None
    assert retry_claim.dispatch_version == 2
    assert retry_claim.claim_token != consumed_claim.claim_token
    assert retry_claim.batch_id != consumed_claim.batch_id
    assert redis_harness.queue_depth() == 1

    replacement = _start_worker(
        worker_lifecycle,
        integration_test_config,
        extra_env=worker_env,
        diagnostics=lambda: _diagnostics(pg, redis_harness, None, source_id),
    )

    # The cleanup release marker is bounded by its key TTL. If a slow
    # replacement worker arrives after that marker expires, release the fresh
    # barrier entry so execution remains deterministic; otherwise the worker
    # observes the existing release marker and acknowledges it.
    barrier_release_deadline = time.monotonic() + 60.0
    released = False
    while time.monotonic() < barrier_release_deadline:
        current_barrier_state = barrier.state()
        if current_barrier_state == STATE_RELEASED:
            released = True
            break
        if current_barrier_state == "entered":
            barrier.release()
        time.sleep(0.2)
    assert released

    replacement_runs = _wait_for_terminal_run(
        pg,
        redis_harness,
        replacement,
        source_id,
        wait_until,
        expected_runs=2,
    )
    assert len(replacement_runs) == 2
    completed_runs = [row for row in replacement_runs if row.status == "completed"]
    failed_runs = [row for row in replacement_runs if row.status == "failed"]
    assert len(completed_runs) == 1
    assert len(failed_runs) == 1
    assert completed_runs[0].run_id != reconciled_run.run_id
    assert completed_runs[0].fetched_count == 2
    assert completed_runs[0].inserted_count == 2
    assert failed_runs[0].run_id == reconciled_run.run_id
    assert _posting_count(pg, source_id) == 2
    assert _job_count_for_source(pg, source_id) == 2

    final_claim = _claim_snapshot(pg, source_id)
    assert final_claim is not None
    assert final_claim.state == "consumed"
    assert final_claim.dispatch_version == 2
    assert final_claim.claim_token == retry_claim.claim_token
    assert final_claim.claim_token != consumed_claim.claim_token
    assert final_claim.consumed_at is not None
    assert final_claim.batch_id == retry_claim.batch_id

    final_lease = _lease_snapshot(pg, source_id)
    assert final_lease is not None
    assert final_lease[0] is None
    assert final_lease[1] is None
    assert final_lease[2] == 2

    final_state = _schedule_state(pg, source_id)
    assert final_state.schedule_failure_count == 0
    assert final_state.next_discovery_at is not None
    success_delay = (
        final_state.next_discovery_at - final_state.db_now
    ).total_seconds()
    assert 3595.0 <= success_delay <= 3660.0

    replacement_logs = _graceful_stop_and_capture_logs(
        replacement,
        diagnostics=lambda: _diagnostics(pg, redis_harness, replacement, source_id),
    )
    assert _fake_fetch_count(replacement_logs) == 1
    assert consumed_claim.claim_token not in old_worker_logs
    assert consumed_claim.claim_token not in replacement_logs
    assert retry_claim.claim_token not in old_worker_logs
    assert retry_claim.claim_token not in replacement_logs
    assert _log_line_count(scheduler.logs(), reconciled_marker) == 1
