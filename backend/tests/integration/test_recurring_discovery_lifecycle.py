"""WP4 U2 real scheduler, broker, and prefork worker lifecycle tests.

These tests exercise the real dedicated scheduler CLI process
(``python -m app.cli.run_scheduler``) and the real Redis/Celery Linux prefork
worker against the isolated PostgreSQL/Redis harness from U0/U1.  They fail
rather than skip when the isolated prerequisites or Linux container execution
are unavailable, and they never weaken the existing isolation guards.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re
import subprocess
import sys
import time
from typing import Any, Mapping, Optional
import uuid

import pytest
from sqlalchemy import func, select, text, update

from app.models.job import JobSource

from .conftest import (
    IntegrationTestConfig,
    PgAlembicIntegrationFixture,
    RedisQueueHarness,
    WorkerHandle,
    WorkerLifecycle,
    wait_for_condition,
)
from .test_worker_broker_integration import (
    _FAKE_POSTING_COUNT,
    _claim_snapshot,
    _diagnostics,
    _fake_fetch_count,
    _graceful_stop_and_capture_logs,
    _job_count_for_source,
    _lease_snapshot,
    _posting_count,
    _run_snapshots,
    _start_worker,
    _task_log_count,
    _verify_successful_run,
    _wait_for_terminal_run,
)


_POLL_INTERVAL_SECONDS = 0.1
_ADMISSION_STARTED_RE = re.compile(
    r"Scheduler provider admission started provider=(\w+) interval_seconds="
)
_LOG_TIMESTAMP_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}"
)


@dataclass(frozen=True)
class _ScheduleState:
    next_discovery_at: Optional[datetime]
    schedule_failure_count: int
    last_checked_at: Optional[datetime]
    last_success_at: Optional[datetime]
    failure_count: int
    db_now: datetime


def _schedule_policy_env(success_poll: str = "3600") -> dict[str, str]:
    """Explicit production schedule-policy values consumed by the worker."""
    return {
        "DISCOVERY_SUCCESS_POLL_INTERVAL_SECONDS": success_poll,
        "DISCOVERY_PROVIDER_SUCCESS_POLL_INTERVAL_SECONDS": "{}",
        "DISCOVERY_MIN_POLL_INTERVAL_SECONDS": "60",
        "DISCOVERY_MAX_POLL_INTERVAL_SECONDS": "7200",
        "DISCOVERY_RETRY_BASE_SECONDS": "60",
        "DISCOVERY_RETRY_MAX_SECONDS": "3600",
    }


def _scheduler_env(
    *,
    greenhouse_admission: str = "0.5",
    tick: str = "0.1",
    success_poll: str = "3600",
    extra: Optional[Mapping[str, str]] = None,
) -> dict[str, str]:
    """Explicit scheduler and schedule-policy test configuration."""
    env = {
        "DISCOVERY_SCHEDULER_TICK_INTERVAL_SECONDS": tick,
        "DISCOVERY_SCHEDULER_RECONCILIATION_INTERVAL_SECONDS": "3600",
        "DISCOVERY_SCHEDULER_RECONCILIATION_BATCH_LIMIT": "10",
        "DISCOVERY_SCHEDULER_RECONCILIATION_STALE_SECONDS": "1800",
        "DISCOVERY_SCHEDULER_LOCK_HEALTH_CHECK_INTERVAL_SECONDS": "1.0",
        "DISCOVERY_SCHEDULER_SHUTDOWN_TIMEOUT_SECONDS": "5.0",
        "DISCOVERY_SCHEDULER_GREENHOUSE_ADMISSION_INTERVAL_SECONDS": (
            greenhouse_admission
        ),
        "DISCOVERY_SCHEDULER_LEVER_ADMISSION_INTERVAL_SECONDS": "3600",
        "DISCOVERY_SCHEDULER_ASHBY_ADMISSION_INTERVAL_SECONDS": "3600",
    }
    env.update(_schedule_policy_env(success_poll))
    if extra:
        env.update({str(key): str(value) for key, value in extra.items()})
    return env


def _scheduler_diagnostics(scheduler: WorkerHandle) -> dict[str, Any]:
    try:
        state = scheduler._container_state()
    except Exception as exc:
        state = {"inspection_error": type(exc).__name__}
    return {
        "running": scheduler.is_running(),
        "exit_code": scheduler.exit_code(),
        "state_status": state.get("Status") if isinstance(state, dict) else None,
        "log_tail": scheduler.logs(tail=20),
    }


def _wait_scheduler_ready(
    scheduler: WorkerHandle,
    *,
    timeout: float = 30.0,
) -> str:
    def ready() -> Optional[str]:
        logs = scheduler.logs()
        if (
            "Discovery scheduler started schema_revision=" in logs
            and "Discovery scheduler singleton lock acquired key=" in logs
        ):
            return logs
        return None

    return wait_for_condition(
        ready,
        timeout=timeout,
        interval=_POLL_INTERVAL_SECONDS,
        description="dedicated scheduler process startup and singleton lock readiness",
        diagnostics=lambda: _scheduler_diagnostics(scheduler),
    )


def _start_scheduler(
    worker_lifecycle: WorkerLifecycle,
    *,
    env: Mapping[str, str],
    ready_timeout: float = 30.0,
) -> WorkerHandle:
    scheduler = worker_lifecycle.start_scheduler_container(
        extra_env=env,
        grace_seconds=10.0,
        timeout_seconds=min(30.0, ready_timeout),
    )
    _wait_scheduler_ready(scheduler, timeout=ready_timeout)
    return scheduler


def _parse_log_timestamp(line: str) -> datetime:
    if not _LOG_TIMESTAMP_RE.match(line):
        raise AssertionError("Scheduler log line is missing its timestamp prefix.")
    return datetime.strptime(line[:23], "%Y-%m-%d %H:%M:%S,%f")


def _admission_timestamps(
    logs: str,
    provider: str,
) -> list[datetime]:
    timestamps: list[datetime] = []
    for line in logs.splitlines():
        match = _ADMISSION_STARTED_RE.search(line)
        if match is None or match.group(1) != provider:
            continue
        timestamps.append(_parse_log_timestamp(line))
    return timestamps


def _wait_admission_count(
    scheduler: WorkerHandle,
    provider: str,
    count: int,
    *,
    timeout: float = 20.0,
) -> list[datetime]:
    def enough() -> Optional[list[datetime]]:
        timestamps = _admission_timestamps(scheduler.logs(), provider)
        return timestamps if len(timestamps) >= count else None

    return wait_for_condition(
        enough,
        timeout=timeout,
        interval=_POLL_INTERVAL_SECONDS,
        description=f"{count} provider admission starts for {provider}",
        diagnostics=lambda: _scheduler_diagnostics(scheduler),
    )


def _wait_log_marker(
    handle: WorkerHandle,
    marker: str,
    *,
    timeout: float = 20.0,
    description: str,
) -> str:
    def present() -> Optional[str]:
        logs = handle.logs()
        return logs if marker in logs else None

    return wait_for_condition(
        present,
        timeout=timeout,
        interval=_POLL_INTERVAL_SECONDS,
        description=description,
        diagnostics=lambda: {
            "running": handle.is_running(),
            "exit_code": handle.exit_code(),
            "log_tail": handle.logs(tail=20),
        },
    )


def _make_source_due(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
    *,
    rotation_offset_seconds: int = 0,
) -> None:
    """Mark a fixture-owned source due now with deterministic rotation order."""
    with pg.session_factory() as session:
        with session.begin():
            result = session.execute(
                update(JobSource)
                .where(JobSource.id == source_id)
                .values(
                    next_discovery_at=datetime(1970, 1, 1, tzinfo=timezone.utc),
                    dispatch_eligible_at=(
                        datetime(1970, 1, 1, tzinfo=timezone.utc)
                        + timedelta(seconds=rotation_offset_seconds)
                    ),
                )
            )
            if result.rowcount != 1:
                raise AssertionError("Fixture-owned source was not updated.")


def _schedule_state(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> _ScheduleState:
    with pg.session_factory() as session:
        row = session.execute(
            select(
                JobSource.next_discovery_at,
                JobSource.schedule_failure_count,
                JobSource.last_checked_at,
                JobSource.last_success_at,
                JobSource.failure_count,
                func.clock_timestamp(),
            ).where(JobSource.id == source_id)
        ).one()
    return _ScheduleState(
        next_discovery_at=row[0],
        schedule_failure_count=int(row[1]),
        last_checked_at=row[2],
        last_success_at=row[3],
        failure_count=int(row[4]),
        db_now=row[5],
    )


def _assert_terminal_success_state(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
    *,
    expected_success_delay_seconds: int,
) -> Any:
    claim = _claim_snapshot(pg, source_id)
    assert claim is not None, "Expected a persisted dispatch claim."
    assert claim.state == "consumed", "Dispatch claim did not reach terminal consumed state."
    assert claim.published_at is not None
    assert claim.consumed_at is not None

    lease = _lease_snapshot(pg, source_id)
    assert lease is not None, "Expected a persisted execution lease row."
    worker_id, lease_expires_at, fencing_version = lease
    assert worker_id is None, "Terminal lease still holds a worker id."
    assert lease_expires_at is None, "Terminal lease still holds an expiry."
    assert fencing_version > 0, "Execution fencing version was not persisted."

    runs = _run_snapshots(pg, source_id)
    assert len(runs) == 1, "Expected exactly one discovery run for this source."
    _verify_successful_run(pg, source_id, claim, runs[0])
    assert _posting_count(pg, source_id) == _FAKE_POSTING_COUNT
    assert _job_count_for_source(pg, source_id) == _FAKE_POSTING_COUNT

    state = _schedule_state(pg, source_id)
    assert state.schedule_failure_count == 0
    assert state.failure_count == 0
    assert state.last_checked_at is not None
    assert state.last_success_at is not None
    assert state.next_discovery_at is not None
    delay = (state.next_discovery_at - state.db_now).total_seconds()
    assert expected_success_delay_seconds - 300 <= delay <= (
        expected_success_delay_seconds + 60
    ), f"Unexpected finalized success schedule delay: {delay:.3f}s"
    return claim


def test_real_scheduler_end_to_end_success_lifecycle(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    board = f"wp4-a-e2e-{uuid.uuid4().hex[:12]}"
    source_id = pg.seed_source(
        ats_provider="greenhouse",
        board_identifier=board,
    )
    _make_source_due(pg, source_id)

    scheduler = _start_scheduler(
        worker_lifecycle,
        env=_scheduler_env(greenhouse_admission="0.8", tick="0.1"),
    )
    worker = _start_worker(
        worker_lifecycle,
        integration_test_config,
        extra_env=_schedule_policy_env(),
        diagnostics=lambda: _diagnostics(pg, redis_harness, None, source_id),
    )

    _wait_admission_count(scheduler, "greenhouse", 1)
    runs = _wait_for_terminal_run(
        pg,
        redis_harness,
        worker,
        source_id,
        wait_until,
        expected_runs=1,
    )
    claim = _assert_terminal_success_state(
        pg,
        source_id,
        expected_success_delay_seconds=3600,
    )
    assert runs[0].status == "completed"
    assert claim.dispatch_version == 1

    # Observe a later production scheduler admission after finalization.  The
    # source is no longer due, so it must not be claimed or executed again.
    _wait_log_marker(
        scheduler,
        "Scheduler provider admission completed provider=greenhouse claimed=0",
        timeout=20.0,
        description="post-finalization scheduler admission with no due work",
    )
    assert len(_run_snapshots(pg, source_id)) == 1
    assert _posting_count(pg, source_id) == _FAKE_POSTING_COUNT
    assert _job_count_for_source(pg, source_id) == _FAKE_POSTING_COUNT
    final_claim = _claim_snapshot(pg, source_id)
    assert final_claim is not None
    assert final_claim.state == "consumed"
    assert final_claim.consumed_at == claim.consumed_at
    assert final_claim.dispatch_version == 1
    assert redis_harness.queue_depth() == 0
    state = _schedule_state(pg, source_id)
    assert state.next_discovery_at is not None
    assert state.next_discovery_at > state.db_now

    worker_logs = worker.logs()
    assert _fake_fetch_count(worker_logs) == 1
    assert _task_log_count(worker_logs, "received") == 1
    assert _task_log_count(worker_logs, "succeeded") == 1
    scheduler_logs = scheduler.logs()
    assert claim.claim_token not in scheduler_logs
    assert claim.claim_token not in worker_logs


def test_real_scheduler_provider_pacing_values_and_no_catchup_burst(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    if not sys.platform.startswith("linux"):
        pytest.fail(
            "WP4 U2 requires Linux prefork containers through Docker host networking.",
            pytrace=False,
        )
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    interval_seconds = 2.0
    tolerance_seconds = 0.15
    board = f"wp4-a-pacing-{uuid.uuid4().hex[:12]}"
    source_id = pg.seed_source(
        ats_provider="greenhouse",
        board_identifier=board,
    )
    _make_source_due(pg, source_id)

    scheduler = _start_scheduler(
        worker_lifecycle,
        env=_scheduler_env(
            greenhouse_admission=str(interval_seconds),
            tick="0.1",
        ),
    )
    ready_logs = _wait_scheduler_ready(scheduler)
    started_line = next(
        line
        for line in ready_logs.splitlines()
        if "Discovery scheduler started schema_revision=" in line
    )
    started_at = _parse_log_timestamp(started_line)
    assert _claim_snapshot(pg, source_id) is None, (
        "Cold-start provider pacing dispatched before one configured interval."
    )

    worker = _start_worker(
        worker_lifecycle,
        integration_test_config,
        extra_env=_schedule_policy_env(),
        diagnostics=lambda: _diagnostics(pg, redis_harness, None, source_id),
    )
    _wait_for_terminal_run(
        pg,
        redis_harness,
        worker,
        source_id,
        wait_until,
        expected_runs=1,
    )
    timestamps = _wait_admission_count(scheduler, "greenhouse", 1)
    cold_start_delay = (timestamps[0] - started_at).total_seconds()
    assert cold_start_delay >= interval_seconds - tolerance_seconds, (
        "Cold-start admission occurred before one full provider interval: "
        f"{cold_start_delay:.3f}s"
    )

    before_pause_logs = scheduler.logs()
    before_pause_admissions = _admission_timestamps(
        before_pause_logs, "greenhouse"
    )
    assert before_pause_admissions
    pause_started = time.monotonic()
    paused = subprocess.run(
        ["docker", "pause", scheduler.container_id or scheduler.name],
        capture_output=True,
        text=True,
        timeout=15.0,
        check=False,
    )
    assert paused.returncode == 0, "Unable to pause scheduler container."
    paused_for_seconds = (interval_seconds * 2.0) + 0.5
    try:
        deadline = time.monotonic() + paused_for_seconds
        wait_for_condition(
            lambda: time.monotonic() >= deadline,
            timeout=paused_for_seconds + 5.0,
            interval=0.05,
            description="controlled delayed scheduler tick window",
        )
        during_pause_logs = scheduler.logs()
        assert _admission_timestamps(
            during_pause_logs, "greenhouse"
        ) == before_pause_admissions, (
            "Scheduler admitted provider work while its tick loop was delayed."
        )
    finally:
        unpaused = subprocess.run(
            ["docker", "unpause", scheduler.container_id or scheduler.name],
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        assert unpaused.returncode == 0, "Unable to resume scheduler container."
    pause_elapsed = time.monotonic() - pause_started
    assert pause_elapsed >= paused_for_seconds

    observed = _wait_admission_count(
        scheduler,
        "greenhouse",
        len(before_pause_admissions) + 2,
        timeout=max(20.0, interval_seconds * 4.0),
    )
    gaps = [
        (later - earlier).total_seconds()
        for earlier, later in zip(observed, observed[1:])
    ]
    assert gaps, "Expected multiple paced provider admissions."
    assert all(
        gap >= interval_seconds - tolerance_seconds for gap in gaps
    ), f"Provider admissions violated monotonic pacing: gaps={gaps!r}"
    assert any(gap > interval_seconds for gap in gaps), (
        "Delayed tick did not advance pacing from current monotonic time."
    )
    post_pause_gaps = gaps[len(before_pause_admissions) - 1 :]
    assert all(
        gap >= interval_seconds - tolerance_seconds for gap in post_pause_gaps
    ), f"Delayed tick produced a catch-up admission burst: gaps={gaps!r}"

    state = _schedule_state(pg, source_id)
    assert state.schedule_failure_count == 0
    assert state.next_discovery_at is not None
    assert state.next_discovery_at > state.db_now
    assert len(_run_snapshots(pg, source_id)) == 1
    claim = _claim_snapshot(pg, source_id)
    assert claim is not None and claim.state == "consumed"
    assert _fake_fetch_count(worker.logs()) == 1


def test_real_scheduler_enforces_provider_concurrency_limit_while_barrier_blocked(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    barrier_board = f"wp4-b-concurrency-{uuid.uuid4().hex[:12]}"
    second_board = f"wp4-a-concurrency-{uuid.uuid4().hex[:12]}"
    first_source_id = pg.seed_source(
        ats_provider="greenhouse",
        board_identifier=barrier_board,
    )
    second_source_id = pg.seed_source(
        ats_provider="greenhouse",
        board_identifier=second_board,
    )
    _make_source_due(pg, first_source_id, rotation_offset_seconds=0)
    _make_source_due(pg, second_source_id, rotation_offset_seconds=60)

    with redis_harness.fake_connector_barrier(
        provider="greenhouse",
        board_identifier=barrier_board,
    ) as barrier:
        scheduler = _start_scheduler(
            worker_lifecycle,
            env=_scheduler_env(greenhouse_admission="0.5", tick="0.1"),
        )
        worker = _start_worker(
            worker_lifecycle,
            integration_test_config,
            extra_env={
                **_schedule_policy_env(),
                "WP4_FAKE_CONNECTOR_BARRIER_NAMESPACE": barrier.namespace,
                "WP4_FAKE_CONNECTOR_BLOCK_TIMEOUT_SECONDS": "30",
            },
            diagnostics=lambda: _diagnostics(
                pg, redis_harness, None, first_source_id
            ),
        )
        barrier.wait_entered(timeout=30.0)

        first_claim = _claim_snapshot(pg, first_source_id)
        assert first_claim is not None
        assert first_claim.state == "consumed"
        assert first_claim.consumed_at is not None
        first_runs = _run_snapshots(pg, first_source_id)
        assert len(first_runs) == 1
        assert first_runs[0].status == "running"
        first_lease = _lease_snapshot(pg, first_source_id)
        assert first_lease is not None
        assert first_lease[0] is not None
        assert first_lease[1] is not None
        assert first_lease[1] > datetime.now(timezone.utc)

        _wait_log_marker(
            scheduler,
            "Scheduler provider admission skipped provider=greenhouse reason=outstanding_",
            timeout=15.0,
            description="scheduler outstanding-work admission skip",
        )
        assert _claim_snapshot(pg, second_source_id) is None, (
            "Second due same-provider source was dispatched while one work item was outstanding."
        )
        assert _run_snapshots(pg, second_source_id) == []
        assert _lease_snapshot(pg, second_source_id) is None
        assert len(_run_snapshots(pg, first_source_id)) == 1

    def both_completed() -> Optional[tuple[list[Any], list[Any]]]:
        first_runs_now = _run_snapshots(pg, first_source_id)
        second_runs_now = _run_snapshots(pg, second_source_id)
        if (
            len(first_runs_now) == 1
            and len(second_runs_now) == 1
            and first_runs_now[0].status == "completed"
            and second_runs_now[0].status == "completed"
            and redis_harness.queue_depth() == 0
        ):
            return first_runs_now, second_runs_now
        return None

    wait_until(
        both_completed,
        timeout=60.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="both same-provider sources to complete sequentially",
        diagnostics=lambda: {
            "first": _diagnostics(pg, redis_harness, worker, first_source_id),
            "second": _diagnostics(pg, redis_harness, worker, second_source_id),
        },
    )
    for source_id in (first_source_id, second_source_id):
        _assert_terminal_success_state(
            pg,
            source_id,
            expected_success_delay_seconds=3600,
        )
    _wait_admission_count(scheduler, "greenhouse", 2, timeout=20.0)
    worker_logs = worker.logs()
    assert _task_log_count(worker_logs, "received") == 2
    assert _task_log_count(worker_logs, "succeeded") == 2
    assert _fake_fetch_count(worker_logs) == 2


def test_real_scheduler_and_worker_bounded_startup_and_graceful_shutdown(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
) -> None:
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture

    startup_started = time.monotonic()
    scheduler = _start_scheduler(
        worker_lifecycle,
        env=_scheduler_env(greenhouse_admission="3600", tick="0.2"),
        ready_timeout=30.0,
    )
    worker = _start_worker(
        worker_lifecycle,
        integration_test_config,
        ready_timeout=45.0,
        diagnostics=lambda: {
            "scheduler": _scheduler_diagnostics(scheduler),
            "worker_running": worker_lifecycle.handles[-1].is_running(),
        },
    )
    startup_elapsed = time.monotonic() - startup_started
    assert startup_elapsed < 60.0
    assert scheduler.is_running()
    assert worker.is_running()
    assert len(worker.child_pids()) == 1
    assert [handle.name for handle in worker_lifecycle.handles] == [
        scheduler.name,
        worker.name,
    ]
    assert worker_lifecycle.termination_confirmed is False
    scheduler_logs_ready = scheduler.logs()
    assert "Discovery scheduler started schema_revision=" in scheduler_logs_ready
    assert "Discovery scheduler singleton lock acquired key=" in scheduler_logs_ready

    worker_stop_started = time.monotonic()
    worker_logs = _graceful_stop_and_capture_logs(
        worker,
        diagnostics=lambda: _diagnostics(
            pg, redis_harness, worker, uuid.uuid4()
        ),
    )
    worker_stop_elapsed = time.monotonic() - worker_stop_started
    assert worker_stop_elapsed < 20.0, "Worker graceful shutdown was not bounded."
    assert not worker.is_running()
    assert worker.child_pids() == []
    worker_logs_lower = worker_logs.lower()
    assert "warm shutdown" in worker_logs_lower, (
        "Idle prefork worker did not log a bounded warm shutdown."
    )
    assert "DiscoveryWorkerShutdownFailed" not in worker_logs
    assert scheduler.is_running(), (
        "Scheduler stopped before the worker lifecycle teardown order."
    )

    scheduler_stop_started = time.monotonic()
    scheduler_logs = _graceful_stop_and_capture_logs(
        scheduler,
        diagnostics=lambda: _scheduler_diagnostics(scheduler),
    )
    scheduler_stop_elapsed = time.monotonic() - scheduler_stop_started
    assert scheduler_stop_elapsed < 20.0, (
        "Scheduler graceful shutdown was not bounded."
    )
    assert not scheduler.is_running()
    assert scheduler.child_pids() == []
    assert "Discovery scheduler stopped cleanly singleton lock released" in scheduler_logs
    assert (
        "Discovery scheduler exited reason=shutdown exit_code=0 safe_to_dispose=True"
        in scheduler_logs
    )

    for handle in (worker, scheduler):
        remaining = subprocess.run(
            ["docker", "ps", "-aq", "--filter", f"name={handle.name}"],
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        assert remaining.returncode == 0
        assert remaining.stdout.strip() == "", (
            f"Orphan container remained after bounded teardown: {handle.name}"
        )

    worker_lifecycle.stop_all()
    assert worker_lifecycle.termination_confirmed is True
    with pg.engine.connect() as connection:
        assert connection.execute(text("SELECT 1")).scalar_one() == 1
    assert redis_harness.client.ping() is True
