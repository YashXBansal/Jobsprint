"""Mandatory real Redis/Celery/PostgreSQL discovery integration tests.

These tests deliberately use the WP3-B fixtures and fail rather than skip
when isolated PostgreSQL/Redis prerequisites or Linux prefork support for the
acknowledgement-loss case are unavailable. They never migrate or reconstruct
the schema.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
import json
import os
import socket
import subprocess
import sys
import time
from types import SimpleNamespace
from typing import Any, Callable, Iterator, Mapping, Optional
import uuid

import pytest
from sqlalchemy import func, select, text, update
from sqlalchemy.engine import make_url

from app.models.job import (
    DiscoveryRun,
    Job,
    JobSource,
    JobSourcePosting,
    SourceDispatchClaim,
    SourceExecutionLease,
)

from .conftest import (
    IntegrationTestConfig,
    PgAlembicIntegrationFixture,
    RedisQueueHarness,
    WorkerHandle,
    WorkerLifecycle,
    _parse_redis_target,
)


_TASK_NAME = "discovery.execute_claimed_source"
_FAKE_POSTING_COUNT = 2
_FAKE_FETCH_MARKER = "WP3C_FAKE_CONNECTOR_FETCH"
_FAKE_FACTORY_MARKER = "WP3C_FAKE_CONNECTOR_FACTORY_INSTALLED"
_FAKE_RUNTIME_BUILD_MARKER = "WP3C_DISCOVERY_RUNTIME_BUILD_WITH_FAKE_CONNECTOR"
_ACK_LOCK_TIMEOUT_MS = 15000
_ACK_STATEMENT_TIMEOUT_MS = 22000
_ACK_OBSERVATION_SECONDS = 12.0
_ACK_EXPIRY_MARGIN_SECONDS = 8.0
_POLL_INTERVAL_SECONDS = 0.1


@dataclass(frozen=True)
class _ClaimSnapshot:
    state: str
    dispatch_version: int
    batch_id: uuid.UUID
    claim_token: str = field(repr=False)
    claimed_at: datetime
    reservation_expires_at: datetime
    authorization_expires_at: datetime
    published_at: Optional[datetime]
    consumed_at: Optional[datetime]


@dataclass(frozen=True)
class _RunSnapshot:
    run_id: uuid.UUID
    batch_id: uuid.UUID
    status: str
    fetched_count: int
    inserted_count: int
    execution_metadata: dict[str, Any]


def _set_source_first_in_rotation(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> None:
    """Make this owned synthetic source the first eligible test candidate."""
    with pg.session_factory() as session:
        with session.begin():
            result = session.execute(
                update(JobSource)
                .where(JobSource.id == source_id)
                .values(dispatch_eligible_at=datetime(1970, 1, 1, tzinfo=timezone.utc))
            )
            if result.rowcount != 1:
                raise AssertionError("Fixture-owned source was not updated.")


def _claim_snapshot(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> Optional[_ClaimSnapshot]:
    with pg.session_factory() as session:
        claim = session.get(SourceDispatchClaim, source_id)
        if claim is None:
            return None
        return _ClaimSnapshot(
            state=str(claim.state),
            dispatch_version=int(claim.dispatch_version),
            batch_id=claim.batch_id,
            claim_token=str(claim.claim_token),
            claimed_at=claim.claimed_at,
            reservation_expires_at=claim.reservation_expires_at,
            authorization_expires_at=claim.authorization_expires_at,
            published_at=claim.published_at,
            consumed_at=claim.consumed_at,
        )


def _run_snapshots(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> list[_RunSnapshot]:
    with pg.session_factory() as session:
        rows = session.execute(
            select(
                DiscoveryRun.id,
                DiscoveryRun.batch_id,
                DiscoveryRun.status,
                DiscoveryRun.fetched_count,
                DiscoveryRun.inserted_count,
                DiscoveryRun.execution_metadata,
            )
            .where(DiscoveryRun.source_id == source_id)
            .order_by(DiscoveryRun.started_at, DiscoveryRun.id)
        ).all()
    return [
        _RunSnapshot(
            run_id=row.id,
            batch_id=row.batch_id,
            status=str(row.status),
            fetched_count=int(row.fetched_count),
            inserted_count=int(row.inserted_count),
            execution_metadata=dict(row.execution_metadata or {}),
        )
        for row in rows
    ]


def _posting_count(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> int:
    with pg.session_factory() as session:
        return int(
            session.execute(
                select(func.count())
                .select_from(JobSourcePosting)
                .where(JobSourcePosting.source_id == source_id)
            ).scalar_one()
        )


def _job_count_for_source(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> int:
    with pg.session_factory() as session:
        return int(
            session.execute(
                select(func.count(func.distinct(Job.id)))
                .join(JobSourcePosting, JobSourcePosting.job_id == Job.id)
                .where(JobSourcePosting.source_id == source_id)
            ).scalar_one()
        )


def _source_health(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> tuple[Optional[datetime], Optional[datetime], int]:
    with pg.session_factory() as session:
        source = session.get(JobSource, source_id)
        if source is None:
            raise AssertionError("Fixture-owned source disappeared.")
        return source.last_checked_at, source.last_success_at, int(source.failure_count)


def _lease_snapshot(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> Optional[tuple[Optional[str], Optional[datetime], int]]:
    with pg.session_factory() as session:
        lease = session.get(SourceExecutionLease, source_id)
        if lease is None:
            return None
        return lease.worker_id, lease.lease_expires_at, int(lease.fencing_version)


def _claim_is_expired(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> bool:
    with pg.session_factory() as session:
        value = session.execute(
            select(
                func.clock_timestamp()
                >= SourceDispatchClaim.authorization_expires_at
            ).where(SourceDispatchClaim.source_id == source_id)
        ).scalar_one_or_none()
    return bool(value)


def _claim_expiry_remaining_seconds(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> Optional[float]:
    with pg.session_factory() as session:
        value = session.execute(
            select(
                func.extract(
                    "epoch",
                    SourceDispatchClaim.authorization_expires_at
                    - func.clock_timestamp(),
                )
            ).where(SourceDispatchClaim.source_id == source_id)
        ).scalar_one_or_none()
    return float(value) if value is not None else None


def _lease_is_expired(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> bool:
    with pg.session_factory() as session:
        value = session.execute(
            select(
                func.clock_timestamp() >= SourceExecutionLease.lease_expires_at
            ).where(SourceExecutionLease.source_id == source_id)
        ).scalar_one_or_none()
    return bool(value)


def _queue_unacked_count(
    redis_harness: RedisQueueHarness,
    queue_name: str,
) -> int:
    """Count only Redis transport deliveries whose serialized route is this queue."""
    queue_bytes = queue_name.encode("utf-8")
    client = redis_harness.client
    if not client.exists("unacked"):
        return 0
    count = 0
    for raw in client.hvals("unacked"):
        if isinstance(raw, str):
            payload = raw.encode("utf-8", "replace")
        else:
            payload = bytes(raw)
        if queue_bytes in payload:
            count += 1
    return count


def _unacked_index_members(redis_harness: RedisQueueHarness) -> frozenset[str]:
    members = redis_harness.client.zrange("unacked_index", 0, -1)
    return frozenset(
        member.decode("utf-8", "replace")
        if isinstance(member, bytes)
        else str(member)
        for member in members
    )


def _diagnostics(
    pg: PgAlembicIntegrationFixture,
    redis_harness: RedisQueueHarness,
    worker: Optional[WorkerHandle],
    source_id: uuid.UUID,
    blocker_pid: Optional[int] = None,
) -> dict[str, Any]:
    claim = _claim_snapshot(pg, source_id)
    lease = _lease_snapshot(pg, source_id)
    worker_state: dict[str, Any] = {"running": None, "parent_pid": None, "child_pids": []}
    if worker is not None:
        try:
            worker_state = {
                "running": worker.is_running(),
                "parent_pid": worker.parent_pid,
                "child_pids": worker.child_pids(),
            }
        except Exception as exc:
            worker_state = {"inspection_error": type(exc).__name__}
    try:
        unacked = _queue_unacked_count(redis_harness, redis_harness.queue_name)
    except Exception as exc:
        unacked = f"inspection_error:{type(exc).__name__}"
    return {
        "claim_state": claim.state if claim else None,
        "dispatch_version": claim.dispatch_version if claim else None,
        "published": bool(claim and claim.published_at),
        "consumed": bool(claim and claim.consumed_at),
        "runs": [
            {"id": str(run.run_id), "status": run.status}
            for run in _run_snapshots(pg, source_id)
        ],
        "lease": (
            {
                "worker_present": lease[0] is not None,
                "expires_at": lease[1].isoformat() if lease[1] else None,
                "fencing_version": lease[2],
            }
            if lease
            else None
        ),
        "queue_depth": redis_harness.queue_depth(),
        "queue_unacked": unacked,
        "unacked_index_count": len(_unacked_index_members(redis_harness)),
        "lock_waits": (
            pg.find_lock_waits(blocker_pid) if blocker_pid is not None else []
        ),
        "worker": worker_state,
    }


def _assert_secret_absent(secret: str, value: str, label: str) -> None:
    assert secret not in value, f"{label} exposed a dispatch claim token."


def _assert_sanitized_text(value: str, label: str) -> None:
    for unsafe_marker in (
        "Traceback (most recent call last)",
        "postgresql://",
        "postgresql+",
        "password=",
        "claim_token=",
        "SELECT ",
    ):
        assert unsafe_marker.lower() not in value.lower(), (
            f"{label} included raw failure details or database configuration."
        )


def _without_expected_billiard_worker_lost_traceback(logs: str) -> str:
    signature = (
        "billiard.exceptions.WorkerLostError: worker exited prematurely: "
        "signal 9 (sigkill) job: 0."
    )
    traceback_marker = "traceback (most recent call last):"
    wrapper_marker = "billiard.einfo.exceptionwithtraceback"
    lowered_logs = logs.lower()
    lowered_signature = signature.lower()
    assert lowered_logs.count(lowered_signature) == 1, (
        "First worker logs must contain exactly one expected Billiard "
        "SIGKILL worker-loss diagnostic."
    )
    assert lowered_logs.count(wrapper_marker) == 1, (
        "First worker logs must contain exactly one Billiard exception wrapper."
    )

    signature_start = lowered_logs.index(lowered_signature)
    wrapper_start = lowered_logs.index(wrapper_marker)
    traceback_positions: list[int] = []
    position = lowered_logs.find(traceback_marker)
    while 0 <= position < signature_start:
        traceback_positions.append(position)
        position = lowered_logs.find(
            traceback_marker,
            position + len(traceback_marker),
        )

    preceding_tracebacks = [
        position for position in traceback_positions if position < wrapper_start
    ]
    following_tracebacks = [
        position
        for position in traceback_positions
        if wrapper_start < position < signature_start
    ]
    assert preceding_tracebacks and following_tracebacks, (
        "Expected Billiard worker-loss diagnostic must include traceback "
        "sections around its exception wrapper."
    )
    traceback_start = preceding_tracebacks[-1]
    nested_traceback_start = following_tracebacks[0]
    expected_tracebacks = [
        position
        for position in traceback_positions
        if traceback_start <= position < signature_start
    ]
    assert expected_tracebacks == [traceback_start, nested_traceback_start], (
        "Expected exactly two traceback sections in the Billiard worker-loss "
        "diagnostic."
    )
    assert traceback_start < wrapper_start < nested_traceback_start < signature_start

    block_start = logs.rfind("\n", 0, traceback_start) + 1
    signature_line_end = logs.find("\n", signature_start)
    block_end = len(logs) if signature_line_end < 0 else signature_line_end + 1
    closing_line = logs[block_end:].splitlines(keepends=True)
    if closing_line and closing_line[0].strip() in {'"""', "'''"}:
        block_end += len(closing_line[0])

    traceback_block = logs[block_start:block_end]
    lowered_block = traceback_block.lower()
    assert lowered_block.count(traceback_marker) == 2, (
        "Expected exactly two traceback markers in the Billiard worker-loss block."
    )
    _assert_sanitized_text(
        lowered_block.replace(
            traceback_marker,
            "Expected Billiard SIGKILL worker-loss traceback.",
        ),
        "Expected Billiard worker-loss diagnostic",
    )
    return logs[:block_start] + logs[block_end:]


def test_billiard_worker_lost_traceback_allowance_is_narrow() -> None:
    signature = (
        "billiard.exceptions.workerlosterror: worker exited prematurely: "
        "signal 9 (sigkill) job: 0."
    )
    expected_log = (
        "before diagnostic\n"
        "Traceback (most recent call last):\n"
        "  File \"billiard/pool.py\", line 42\n"
        "billiard.einfo.ExceptionWithTraceback:\n"
        '"""\n'
        "Traceback (most recent call last):\n"
        "  File \"billiard/pool.py\", line 84\n"
        f"{signature}\n"
        '"""\n'
        "after diagnostic\n"
    )
    filtered_log = _without_expected_billiard_worker_lost_traceback(expected_log)
    assert filtered_log == "before diagnostic\nafter diagnostic\n"
    _assert_sanitized_text(filtered_log, "Filtered Billiard worker-loss output")
    case_variant = (
        expected_log.replace("Traceback", "traceback")
        .replace("ExceptionWithTraceback", "exceptionwithtraceback")
        .replace(
            "billiard.exceptions.workerlosterror",
            "billiard.exceptions.WorkerLostError",
        )
    )
    assert (
        _without_expected_billiard_worker_lost_traceback(case_variant)
        == filtered_log
    )

    unrelated_traceback = (
        "Traceback (most recent call last):\n"
        "ValueError: unexpected application failure\n"
    )
    with pytest.raises(AssertionError):
        _assert_sanitized_text(
            _without_expected_billiard_worker_lost_traceback(
                unrelated_traceback + expected_log
            ),
            "Output with an unrelated traceback",
        )

    for unsafe_marker in (
        "postgresql://db.example/jobsprint",
        "postgresql+psycopg2://db.example/jobsprint",
        "password=secret",
        "claim_token=secret",
        "SELECT * FROM source_dispatch_claims",
    ):
        unsafe_log = expected_log.replace(
            '  File "billiard/pool.py", line 42',
            f"  {unsafe_marker}",
        )
        with pytest.raises(AssertionError):
            _without_expected_billiard_worker_lost_traceback(unsafe_log)

    with pytest.raises(AssertionError):
        _without_expected_billiard_worker_lost_traceback(
            expected_log.replace("signal 9 (sigkill)", "signal 15 (sigterm)")
        )
    with pytest.raises(AssertionError):
        _assert_sanitized_text(
            "postgresql+psycopg2://db.example/jobsprint",
            "Driver-qualified database URL",
        )


def _fake_fetch_count(logs: str) -> int:
    return sum(1 for line in logs.splitlines() if _FAKE_FETCH_MARKER in line)


def _assert_fake_factory_before_runtime(logs: str) -> None:
    installed_at = logs.find(_FAKE_FACTORY_MARKER)
    runtime_build_at = logs.find(_FAKE_RUNTIME_BUILD_MARKER)
    assert installed_at >= 0, "Test fake connector factory was not installed."
    assert runtime_build_at > installed_at, (
        "Discovery runtime construction occurred before fake connector injection."
    )


def _worker_command(queue_name: str, pool: str) -> tuple[str, ...]:
    return (
        "celery",
        "-A",
        "tests.integration.worker_bootstrap:celery_app",
        "worker",
        "--loglevel=INFO",
        f"--pool={pool}",
        "--concurrency=1",
        f"--queues={queue_name}",
    )


def _start_worker(
    worker_lifecycle: WorkerLifecycle,
    integration_test_config: IntegrationTestConfig,
    extra_env: Optional[Mapping[str, str]] = None,
    *,
    ready_timeout: float = 30.0,
    diagnostics: Optional[Callable[[], Any]] = None,
) -> WorkerHandle:
    worker_overrides = {
        "WP3C_ACK_LOSS_LEASE_LOCK_TIMEOUT_MS": "",
        "WP3C_ACK_LOSS_LEASE_STATEMENT_TIMEOUT_MS": "",
    }
    if extra_env:
        worker_overrides.update(extra_env)
    if sys.platform.startswith("linux"):
        handle = worker_lifecycle.start_container(
            command=_worker_command(worker_lifecycle.queue_name, "prefork"),
            extra_env=worker_overrides,
            network="host",
            timeout_seconds=min(45.0, ready_timeout),
        )
    elif sys.platform == "win32":
        handle = worker_lifecycle.start_process(
            command=(
                sys.executable,
                "-m",
                *_worker_command(worker_lifecycle.queue_name, "solo"),
            ),
            extra_env=worker_overrides,
            cwd=integration_test_config.backend_dir,
            timeout_seconds=min(45.0, ready_timeout),
        )
    else:
        pytest.fail(
            "The mandatory worker integration path requires Linux prefork; "
            "only Windows local smoke runs may use the harness solo pool.",
            pytrace=False,
        )
    _wait_worker_ready(
        handle,
        timeout=ready_timeout,
        test_diagnostics=diagnostics,
    )
    return handle


def _graceful_stop_and_capture_logs(
    handle: WorkerHandle,
    *,
    diagnostics: Optional[Callable[[], Any]] = None,
) -> str:
    """Stop the tracked container but read its logs before fixture removal."""
    if handle.kind != "container" or not handle.container_id:
        handle.stop()
        return handle.logs()
    stopped = subprocess.run(
        [
            "docker",
            "stop",
            "--time",
            str(max(0, int(handle.grace_seconds))),
            handle.container_id,
        ],
        capture_output=True,
        text=True,
        timeout=handle.grace_seconds + 15.0,
        check=False,
    )
    assert stopped.returncode == 0, "Tracked worker container did not stop gracefully."
    from .conftest import wait_for_condition

    wait_for_condition(
        lambda: not handle.is_running(),
        timeout=handle.timeout_seconds,
        interval=_POLL_INTERVAL_SECONDS,
        description="tracked worker container to stop gracefully",
        diagnostics=lambda: {
            "test_state": diagnostics() if diagnostics is not None else {},
            "parent_pid": handle.parent_pid,
            "child_pids": handle.child_pids(),
            "exit_code": handle.exit_code(),
        },
    )
    logs = handle.logs()
    handle.stop()
    assert not handle.is_running(), "Tracked worker remained running after stop."
    return logs


def _wait_worker_ready(
    handle: WorkerHandle,
    *,
    timeout: float = 30.0,
    test_diagnostics: Optional[Callable[[], Any]] = None,
) -> None:
    from .conftest import wait_for_condition

    wait_for_condition(
        lambda: " ready." in handle.logs().lower(),
        timeout=timeout,
        interval=_POLL_INTERVAL_SECONDS,
        description="Celery worker to report ready",
        diagnostics=lambda: {
            "test_state": (
                test_diagnostics() if test_diagnostics is not None else {}
            ),
            "running": handle.is_running(),
            "parent_pid": handle.parent_pid,
            "child_pids": handle.child_pids(),
            "exit_code": handle.exit_code(),
        },
    )


def _task_log_count(logs: str, marker: str) -> int:
    return sum(
        1
        for line in logs.splitlines()
        if f"Task {_TASK_NAME}[" in line and marker.lower() in line.lower()
    )


def _worker_execution_pid(
    worker: WorkerHandle,
    wait_until: Any,
    diagnostics: Optional[Callable[[], Any]] = None,
    *,
    timeout: float = 20.0,
) -> int:
    if worker.kind == "container":
        child_pids = wait_until(
            lambda: (
                worker.child_pids()
                if len(worker.child_pids()) == 1
                else None
            ),
            timeout=timeout,
            interval=_POLL_INTERVAL_SECONDS,
            description="one prefork child PID",
            diagnostics=lambda: {
                "test_state": diagnostics() if diagnostics is not None else {},
                "parent_pid": worker.parent_pid,
                "child_pids": worker.child_pids(),
                "running": worker.is_running(),
            },
        )
        return int(child_pids[0])
    pid = worker.parent_pid
    if pid is None:
        raise AssertionError("The local solo worker has no tracked process PID.")
    return int(pid)


def _wait_for_terminal_run(
    pg: PgAlembicIntegrationFixture,
    redis_harness: RedisQueueHarness,
    worker: WorkerHandle,
    source_id: uuid.UUID,
    wait_until: Any,
    *,
    expected_runs: int = 1,
    timeout: float = 90.0,
) -> list[_RunSnapshot]:
    def terminal_rows() -> Optional[list[_RunSnapshot]]:
        rows = _run_snapshots(pg, source_id)
        if len(rows) != expected_runs:
            return None
        if not all(row.status in {"completed", "partial", "failed"} for row in rows):
            return None
        if redis_harness.queue_depth() != 0:
            return None
        return rows

    return wait_until(
        terminal_rows,
        timeout=timeout,
        interval=_POLL_INTERVAL_SECONDS,
        description="expected terminal discovery runs and an empty isolated queue",
        diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
    )


def _verify_successful_run(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
    claim: _ClaimSnapshot,
    run: _RunSnapshot,
) -> None:
    assert run.status == "completed", "The deterministic fake discovery did not complete."
    assert run.batch_id == claim.batch_id, "Run batch does not match the consumed claim."
    assert run.fetched_count == _FAKE_POSTING_COUNT
    assert run.inserted_count == _FAKE_POSTING_COUNT
    assert run.execution_metadata.get("fencing_version", 0) > 0
    assert "claim_token" not in run.execution_metadata
    _assert_secret_absent(
        claim.claim_token,
        json.dumps(run.execution_metadata, sort_keys=True),
        "Persisted run metadata",
    )
    assert _posting_count(pg, source_id) == _FAKE_POSTING_COUNT
    assert _job_count_for_source(pg, source_id) == _FAKE_POSTING_COUNT
    last_checked_at, last_success_at, failure_count = _source_health(pg, source_id)
    assert last_checked_at is not None
    assert last_success_at is not None
    assert failure_count == 0


def _verify_worker_redaction(
    claim: _ClaimSnapshot,
    cli: subprocess.CompletedProcess[str],
    worker: WorkerHandle,
) -> str:
    _assert_secret_absent(
        claim.claim_token,
        (cli.stdout or "") + (cli.stderr or ""),
        "Dispatcher CLI output",
    )
    logs = worker.logs()
    _assert_secret_absent(claim.claim_token, logs, "Celery worker logs")
    assert _TASK_NAME in logs
    _assert_fake_factory_before_runtime(logs)
    _assert_sanitized_text(
        (cli.stdout or "") + (cli.stderr or "") + logs,
        "CLI and worker output",
    )
    return logs


def _cli_environment(
    config: IntegrationTestConfig,
    queue_name: str,
    *,
    extra: Optional[Mapping[str, str]] = None,
    database_url: Optional[str] = None,
    broker_url: Optional[str] = None,
) -> dict[str, str]:
    env = config.build_cli_env(queue_name, extra=extra, for_container=False)
    if database_url is not None:
        env["DATABASE_URL"] = database_url
    if broker_url is not None:
        env["CELERY_BROKER_URL"] = broker_url
    return env


def _run_dispatch_cli(
    config: IntegrationTestConfig,
    queue_name: str,
    *,
    extra: Optional[Mapping[str, str]] = None,
    broker_url: Optional[str] = None,
    timeout: float = 30.0,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "app.cli.dispatch_sources",
            "--limit",
            "1",
        ],
        cwd=str(config.backend_dir),
        env=_cli_environment(
            config,
            queue_name,
            extra=extra,
            broker_url=broker_url,
        ),
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


@contextmanager
def _lease_row_lock(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> Iterator[Any]:
    """Hold only a fixture-owned lease row while a prefork child acquires it."""
    connection = pg.engine.connect()
    transaction = connection.begin()
    lock: Optional[Any] = None
    try:
        row = connection.execute(
            text(
                "SELECT source_id FROM source_execution_leases "
                "WHERE source_id = CAST(:source_id AS uuid) FOR UPDATE"
            ),
            {"source_id": str(source_id)},
        ).first()
        if row is None:
            raise AssertionError("Fixture-owned lease row was not found.")
        backend_pid = int(
            connection.execute(text("SELECT pg_backend_pid()")).scalar_one()
        )

        class _Lock:
            def __init__(self) -> None:
                self.backend_pid = backend_pid

        lock = _Lock()
        yield lock
    finally:
        try:
            transaction.rollback()
        finally:
            connection.close()


def _ensure_released_lease_row(
    pg: PgAlembicIntegrationFixture,
    source_id: uuid.UUID,
) -> int:
    from app.services.source_execution_lease_service import (
        SourceExecutionLeaseService,
    )

    service = SourceExecutionLeaseService(
        pg.session_factory,
        worker_id=f"wp3c-lease-seed-{uuid.uuid4().hex[:8]}",
        lease_ttl_seconds=120,
    )
    acquired = service.acquire(source_id)
    assert acquired.status == "acquired"
    assert acquired.grant is not None
    released = service.release(acquired.grant)
    assert released.status == "released"
    snapshot = _lease_snapshot(pg, source_id)
    assert snapshot is not None
    assert snapshot[0] is None
    return snapshot[2]


def _wait_for_lock_wait(
    pg: PgAlembicIntegrationFixture,
    redis_harness: RedisQueueHarness,
    worker: WorkerHandle,
    source_id: uuid.UUID,
    blocker_pid: int,
    wait_until: Any,
    *,
    timeout: float = 15.0,
) -> dict[str, Any]:
    try:
        return pg.wait_for_lock_wait(
            blocker_pid,
            timeout=timeout,
            interval=_POLL_INTERVAL_SECONDS,
        )
    except TimeoutError as exc:
        raise AssertionError(
            "Worker did not block on the fixture-owned PostgreSQL row lock; "
            f"diagnostics={_diagnostics(pg, redis_harness, worker, source_id, blocker_pid)!r}"
        ) from exc


def _assert_isolated_publisher_write_broker(
    celery_app: Any,
    config: IntegrationTestConfig,
) -> None:
    """Prove the effective Celery write connection targets only test Redis.

    Celery's ``Settings.broker_url`` property consults ambient
    ``CELERY_BROKER_URL`` before configured values, and
    ``Settings.broker_write_url`` consults ``CELERY_BROKER_WRITE_URL`` first.
    Resolve the actual connection object Celery would use for publication
    without connecting, then compare its logical Redis target with the
    validated isolated test URL.  Errors intentionally expose no URL,
    credentials, or raw environment values.
    """
    expected = _parse_redis_target(config.redis_url)
    try:
        connection = celery_app.connection_for_write()
        effective_uri = connection.as_uri(include_password=False)
        actual = _parse_redis_target(effective_uri)
    except Exception:
        raise AssertionError(
            "Isolated publisher could not prove an isolated Redis write target."
        ) from None
    if actual != expected:
        raise AssertionError(
            "Isolated publisher effective write broker does not match the "
            "configured isolated test Redis target."
        )


def _make_isolated_publisher(config: IntegrationTestConfig, queue_name: str) -> Any:
    from celery import Celery

    from app.worker.dispatch_publisher import CeleryDispatchPublisher

    class _IsolatedPublisherCelery(Celery):
        def send_task(self, *args: Any, **kwargs: Any) -> Any:
            # Fail closed before every publication attempt if ambient
            # environment or later mutation redirects the write connection.
            _assert_isolated_publisher_write_broker(self, config)
            return super().send_task(*args, **kwargs)

    celery_app = _IsolatedPublisherCelery(
        "jobsprint.wp3c.publisher",
        broker=config.redis_url,
    )
    celery_app.conf.update(
        broker_url=config.redis_url,
        # Explicit write/read URLs take precedence over CELERY_BROKER_URL in
        # Celery's Settings properties; the pre-publish validation also
        # rejects ambient CELERY_BROKER_WRITE_URL mismatches fail-closed.
        broker_write_url=config.redis_url,
        broker_read_url=config.redis_url,
        task_always_eager=False,
        task_default_queue=queue_name,
        task_publish_retry=False,
        task_ignore_result=True,
        result_backend=None,
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        event_serializer="json",
    )
    _assert_isolated_publisher_write_broker(celery_app, config)
    return CeleryDispatchPublisher(celery_app, queue_name=queue_name)


def _readiness_old_schema_database_url(
    config: IntegrationTestConfig,
    *,
    env_var: str,
    expected_database: str,
    label: str,
) -> str:
    raw = os.getenv(env_var, "").strip()
    if not raw:
        pytest.fail(
            f"{env_var} is required for the read-only {label} readiness case; "
            f"provision an isolated pre-migrated {expected_database} database.",
            pytrace=False,
        )
    try:
        parsed = make_url(raw)
        current = make_url(config.database_url)
    except Exception:
        pytest.fail(
            f"{env_var} is not a valid SQLAlchemy URL.",
            pytrace=False,
        )
    if parsed.drivername not in {
        "postgresql",
        "postgresql+psycopg",
        "postgresql+psycopg2",
        "postgresql+pg8000",
    }:
        pytest.fail(
            f"The {label} readiness target must use a synchronous PostgreSQL driver.",
            pytrace=False,
        )
    if parsed.database != expected_database:
        pytest.fail(
            f"The {label} readiness target must be the isolated "
            f"'{expected_database}' database.",
            pytrace=False,
        )
    if parsed.host == current.host and parsed.port == current.port and parsed.database == current.database:
        pytest.fail(
            f"The {label} readiness target must be separate from jobsprint_test.",
            pytrace=False,
        )
    return raw


def _old_schema_database_url(
    config: IntegrationTestConfig,
) -> str:
    return _readiness_old_schema_database_url(
        config,
        env_var="JOBSPRINT_TEST_OLD_SCHEMA_DATABASE_URL",
        expected_database="jobsprint_test_pre_0008",
        label="old-schema",
    )


def _pre_0009_database_url(
    config: IntegrationTestConfig,
) -> str:
    return _readiness_old_schema_database_url(
        config,
        env_var="JOBSPRINT_TEST_PRE_0009_DATABASE_URL",
        expected_database="jobsprint_test_pre_0009",
        label="pre-0009",
    )


def _readiness_startup_command(queue_name: str) -> tuple[str, ...]:
    pool = "solo" if sys.platform == "win32" else "prefork"
    worker = _worker_command(queue_name, pool)
    celery_argv = [sys.executable, "-m", "celery", *worker[1:]]
    wrapper = (
        "import os, subprocess, sys\n"
        "readiness_code = subprocess.call("
        "[sys.executable, '-m', 'app.cli.check_worker_readiness'])\n"
        "if readiness_code != 0:\n"
        "    raise SystemExit(readiness_code)\n"
        "print('WP3C_CELERY_PARENT_STARTED', flush=True)\n"
        f"os.execv({sys.executable!r}, {celery_argv!r})\n"
    )
    return sys.executable, "-c", wrapper


def _run_readiness_gated_worker(
    config: IntegrationTestConfig,
    queue_name: str,
    database_url: str,
    worker_lifecycle: WorkerLifecycle,
    pg: PgAlembicIntegrationFixture,
    redis_harness: RedisQueueHarness,
    source_id: uuid.UUID,
    wait_until: Any,
) -> tuple[int, str]:
    previous_config = worker_lifecycle.config
    worker_lifecycle.config = replace(config, database_url=database_url)
    handle: Optional[WorkerHandle] = None
    try:
        handle = worker_lifecycle.start_process(
            command=_readiness_startup_command(queue_name),
            extra_env={
                "WORKER_READINESS_TIMEOUT_SECONDS": "5",
                "WORKER_READINESS_RETRY_INTERVAL_SECONDS": "0.1",
                "WP3C_ACK_LOSS_LEASE_LOCK_TIMEOUT_MS": "",
                "WP3C_ACK_LOSS_LEASE_STATEMENT_TIMEOUT_MS": "",
            },
            cwd=config.backend_dir,
            timeout_seconds=20.0,
            name=f"jobsprint-wp3c-readiness-gate-{uuid.uuid4().hex[:8]}",
        )

        def process_exit_state() -> Optional[tuple[str, Optional[int]]]:
            exit_code = handle.exit_code()
            return ("exited", exit_code) if exit_code is not None else None

        try:
            exit_state = wait_until(
                process_exit_state,
                timeout=15.0,
                interval=_POLL_INTERVAL_SECONDS,
                description="readiness-gated worker process to exit before Celery startup",
                diagnostics=lambda: _diagnostics(
                    pg,
                    redis_harness,
                    handle,
                    source_id,
                ),
            )
        finally:
            handle.stop()
        return int(exit_state[1]), handle.logs()
    finally:
        worker_lifecycle.config = previous_config


def _assert_readiness_stopped_startup(exit_code: int, output: str, label: str) -> None:
    assert exit_code != 0, f"{label} readiness unexpectedly succeeded."
    assert "WP3C_CELERY_PARENT_STARTED" not in output
    for startup_marker in (
        "starting celery",
        "celery@",
        "connected to redis",
        "mingle: searching",
        " ready.",
    ):
        assert startup_marker not in output.lower(), (
            f"{label} started Celery before readiness failed."
        )


def test_one_shot_dispatch_executes_once_in_real_worker_and_redacts(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    assert not worker_lifecycle.handles, "The one-shot test must begin with the worker stopped."
    source_id = pg.seed_source()
    _set_source_first_in_rotation(pg, source_id)

    cli = worker_lifecycle.run_dispatch_cli(limit=1)
    assert cli.returncode == 0, "One-shot dispatch CLI did not report success."
    claim = _claim_snapshot(pg, source_id)
    assert claim is not None, "The one-shot CLI did not claim the synthetic source."
    assert claim.state == "active"
    assert claim.dispatch_version == 1
    assert claim.published_at is not None
    assert claim.consumed_at is None
    assert redis_harness.queue_depth() == 1
    _assert_secret_absent(
        claim.claim_token,
        (cli.stdout or "") + (cli.stderr or ""),
        "Dispatcher CLI output",
    )

    prior_fencing_version = _ensure_released_lease_row(pg, source_id)
    worker = _start_worker(
        worker_lifecycle,
        integration_test_config,
        diagnostics=lambda: _diagnostics(pg, redis_harness, None, source_id),
    )

    runs = _wait_for_terminal_run(
        pg,
        redis_harness,
        worker,
        source_id,
        wait_until,
    )
    consumed_claim = _claim_snapshot(pg, source_id)
    assert consumed_claim is not None
    assert consumed_claim.state == "consumed"
    assert consumed_claim.claim_token == claim.claim_token
    assert consumed_claim.dispatch_version == claim.dispatch_version
    assert consumed_claim.consumed_at is not None
    assert len(runs) == 1
    _verify_successful_run(pg, source_id, consumed_claim, runs[0])
    assert runs[0].execution_metadata["fencing_version"] == prior_fencing_version + 1
    logs = _verify_worker_redaction(claim, cli, worker)
    assert _task_log_count(logs, "received") == 1
    assert _task_log_count(logs, "succeeded") == 1
    assert _fake_fetch_count(logs) == 1

    if worker.kind == "container":
        shutdown_logs = _graceful_stop_and_capture_logs(
            worker,
            diagnostics=lambda: _diagnostics(
                pg, redis_harness, worker, source_id
            ),
        )
        assert (
            "DiscoveryWorkerShutdownDisposed" in shutdown_logs
            or "DiscoveryWorkerShutdownGateClosed" in shutdown_logs
        ), "Graceful worker shutdown did not report the disposal-gate outcome."


def test_duplicate_broker_delivery_has_one_run_and_no_duplicate_ingestion(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    source_id = pg.seed_source()
    _set_source_first_in_rotation(pg, source_id)
    cli = worker_lifecycle.run_dispatch_cli(limit=1)
    assert cli.returncode == 0, "The initial dispatch did not publish."
    claim = _claim_snapshot(pg, source_id)
    assert claim is not None
    assert redis_harness.queue_depth() == 1

    publisher = _make_isolated_publisher(
        integration_test_config,
        integration_queue_name,
    )
    duplicate = type(
        "_ClaimEnvelope",
        (),
        {
            "source_id": source_id,
            "claim_token": claim.claim_token,
            "dispatch_version": claim.dispatch_version,
        },
    )()
    first_duplicate = publisher.publish(duplicate)
    second_duplicate = publisher.publish(duplicate)
    assert first_duplicate.status.value == "accepted"
    assert second_duplicate.status.value == "accepted"
    assert redis_harness.queue_depth() == 3

    worker = _start_worker(
        worker_lifecycle,
        integration_test_config,
        diagnostics=lambda: _diagnostics(pg, redis_harness, None, source_id),
    )
    runs = _wait_for_terminal_run(
        pg,
        redis_harness,
        worker,
        source_id,
        wait_until,
        expected_runs=1,
    )
    claim_after_first = _claim_snapshot(pg, source_id)
    assert claim_after_first is not None
    assert claim_after_first.state == "consumed"
    first_success_health = _source_health(pg, source_id)
    logs = wait_until(
        lambda: (
            worker.logs()
            if _task_log_count(worker.logs(), "succeeded") >= 3
            else None
        ),
        timeout=60.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="all three original/duplicate deliveries to finish",
        diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
    )

    runs = _run_snapshots(pg, source_id)
    claim_after = _claim_snapshot(pg, source_id)
    assert claim_after is not None
    assert claim_after.state == "consumed"
    assert claim_after.consumed_at is not None
    assert claim_after.dispatch_version == claim.dispatch_version
    assert claim_after.consumed_at == claim_after_first.consumed_at
    assert len(runs) == 1
    assert runs[0].status == "completed"
    assert runs[0].fetched_count == _FAKE_POSTING_COUNT
    assert runs[0].inserted_count == _FAKE_POSTING_COUNT
    assert _posting_count(pg, source_id) == _FAKE_POSTING_COUNT
    assert _job_count_for_source(pg, source_id) == _FAKE_POSTING_COUNT
    assert _source_health(pg, source_id) == first_success_health
    assert (
        "DispatchConsumed" in logs
        or "AlreadyLeased" in logs
        or "DispatchClaimLost" in logs
    ), "Duplicate deliveries did not expose an established safe duplicate outcome."
    _assert_fake_factory_before_runtime(logs)
    assert _fake_fetch_count(logs) == 1, (
        "Original and duplicate claim deliveries must invoke the fake connector once."
    )
    _assert_secret_absent(
        claim.claim_token,
        (cli.stdout or "") + (cli.stderr or "") + logs,
        "CLI and worker logs",
    )
    _assert_sanitized_text(
        (cli.stdout or "") + (cli.stderr or "") + logs,
        "Duplicate-delivery CLI and worker output",
    )


def test_acknowledgement_loss_expires_and_reclaims_claim(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    short_ttl_env: Mapping[str, str],
    wait_until: Any,
) -> None:
    if not sys.platform.startswith("linux"):
        pytest.fail(
            "Acknowledgement-loss and fork-safety assertions require the "
            "Linux prefork worker container.",
            pytrace=False,
        )

    pg = pg_alembic_integration_fixture
    redis_harness = integration_redis_fixture
    assert not worker_lifecycle.handles, "Acknowledgement-loss test starts with no worker."
    source_id = pg.seed_source()
    _set_source_first_in_rotation(pg, source_id)

    first_cli = _run_dispatch_cli(
        integration_test_config,
        integration_queue_name,
        extra=short_ttl_env,
    )
    assert first_cli.returncode == 0, "Short-TTL dispatch did not publish."
    old_claim = _claim_snapshot(pg, source_id)
    assert old_claim is not None
    assert old_claim.state == "active"
    assert old_claim.published_at is not None
    assert old_claim.authorization_expires_at > old_claim.claimed_at
    assert old_claim.reservation_expires_at > old_claim.claimed_at
    assert 0 < (
        old_claim.reservation_expires_at - old_claim.claimed_at
    ).total_seconds() <= 10.1
    assert 0 < (
        old_claim.authorization_expires_at - old_claim.published_at
    ).total_seconds() <= 30.1
    assert 0 < _ACK_LOCK_TIMEOUT_MS < _ACK_STATEMENT_TIMEOUT_MS <= 22000
    ack_worker_env = dict(short_ttl_env)
    ack_worker_env.update(
        {
            "WP3C_ACK_LOSS_LEASE_LOCK_TIMEOUT_MS": str(_ACK_LOCK_TIMEOUT_MS),
            "WP3C_ACK_LOSS_LEASE_STATEMENT_TIMEOUT_MS": str(
                _ACK_STATEMENT_TIMEOUT_MS
            ),
        }
    )
    # 15s lock / 22s statement timeouts; observe for at most 12s and retain
    # at least an 8s margin before the 30s claim authorization expiry.
    assert redis_harness.queue_depth() == 1
    _assert_secret_absent(
        old_claim.claim_token,
        (first_cli.stdout or "") + (first_cli.stderr or ""),
        "Short-TTL dispatcher output",
    )

    worker: Optional[WorkerHandle] = None
    unacked_index_before = _unacked_index_members(redis_harness)
    killed_child_pid: Optional[int] = None
    original_worker_container_id: Optional[str] = None
    with pg.source_row_lock(source_id) as source_lock:
        remaining_authorization = _claim_expiry_remaining_seconds(pg, source_id)
        assert (
            remaining_authorization is not None
            and remaining_authorization
            > _ACK_OBSERVATION_SECONDS + _ACK_EXPIRY_MARGIN_SECONDS
        )
        observation_window = min(
            _ACK_OBSERVATION_SECONDS,
            remaining_authorization - _ACK_EXPIRY_MARGIN_SECONDS,
        )
        observation_deadline = time.monotonic() + observation_window
        worker = worker_lifecycle.start_container(
            command=_worker_command(integration_queue_name, "prefork"),
            extra_env=ack_worker_env,
            network="host",
            timeout_seconds=observation_window,
        )
        original_worker_container_id = worker.container_id
        assert original_worker_container_id, (
            "Initial acknowledgement-loss worker did not report its container ID."
        )
        remaining = observation_deadline - time.monotonic()
        assert remaining > 0, "Worker startup exceeded the acknowledgement observation window."
        _wait_worker_ready(
            worker,
            timeout=remaining,
            test_diagnostics=lambda: _diagnostics(
                pg, redis_harness, worker, source_id, source_lock.backend_pid
            ),
        )
        remaining = observation_deadline - time.monotonic()
        assert remaining > 0, "Worker readiness left no bounded child-observation time."
        killed_child_pid = _worker_execution_pid(
            worker,
            wait_until,
            diagnostics=lambda: _diagnostics(
                pg, redis_harness, worker, source_id, source_lock.backend_pid
            ),
            timeout=remaining,
        )
        remaining = observation_deadline - time.monotonic()
        assert remaining > 0, "Worker startup left no bounded lock-observation time."
        lock_wait = _wait_for_lock_wait(
            pg,
            redis_harness,
            worker,
            source_id,
            source_lock.backend_pid,
            wait_until,
            timeout=remaining,
        )
        assert lock_wait["wait_event_type"] == "Lock"
        remaining_authorization = _claim_expiry_remaining_seconds(pg, source_id)
        assert (
            remaining_authorization is not None
            and remaining_authorization > _ACK_EXPIRY_MARGIN_SECONDS
        ), (
            "Acknowledgement-loss window exhausted its authorization-expiry "
            f"margin; diagnostics={_diagnostics(pg, redis_harness, worker, source_id)!r}"
        )
        remaining = min(
            observation_deadline - time.monotonic(),
            remaining_authorization - _ACK_EXPIRY_MARGIN_SECONDS,
        )
        assert remaining > 0, "The acknowledgement observation window expired before ack."
        wait_until(
            lambda: redis_harness.queue_depth() == 0
            and _queue_unacked_count(redis_harness, integration_queue_name) == 0
            and _unacked_index_members(redis_harness) == unacked_index_before,
            timeout=remaining,
            interval=_POLL_INTERVAL_SECONDS,
            description="early acknowledgement before the delivery TTL",
            diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
        )
        assert _run_snapshots(pg, source_id) == []
        current_lock_waits = pg.find_lock_waits(source_lock.backend_pid)
        assert any(
            wait["pid"] == lock_wait["pid"]
            and wait["wait_event_type"] == "Lock"
            for wait in current_lock_waits
        ), (
            "Blocked task left the PostgreSQL lock-wait state before child "
            "termination; "
            f"diagnostics={_diagnostics(pg, redis_harness, worker, source_id, source_lock.backend_pid)!r}"
        )
        assert killed_child_pid in worker.child_pids(), (
            "Tracked prefork child exited before the acknowledgement-loss kill; "
            f"diagnostics={_diagnostics(pg, redis_harness, worker, source_id, source_lock.backend_pid)!r}"
        )
        remaining_authorization = _claim_expiry_remaining_seconds(pg, source_id)
        assert (
            remaining_authorization is not None
            and remaining_authorization > _ACK_EXPIRY_MARGIN_SECONDS
        ), (
            "Blocked child remained past the authorization-expiry safety margin; "
            f"diagnostics={_diagnostics(pg, redis_harness, worker, source_id)!r}"
        )
        worker.force_kill_child(killed_child_pid)
        wait_until(
            lambda: killed_child_pid not in worker.child_pids(),
            timeout=15.0,
            interval=_POLL_INTERVAL_SECONDS,
            description="tracked blocked prefork child to terminate",
            diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
        )

    wait_until(
        lambda: redis_harness.queue_depth() == 0
        and _queue_unacked_count(redis_harness, integration_queue_name) == 0
        and _run_snapshots(pg, source_id) == [],
        timeout=10.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="early-acknowledged delivery not to be redelivered",
        diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
    )
    claim_before_expiry = _claim_snapshot(pg, source_id)
    assert claim_before_expiry is not None
    assert claim_before_expiry.state == "active"
    assert claim_before_expiry.consumed_at is None

    first_worker_logs = _graceful_stop_and_capture_logs(
        worker,
        diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
    )
    _assert_secret_absent(
        old_claim.claim_token,
        first_worker_logs,
        "Abandoned-task worker logs",
    )
    assert (
        "WP3C_ACK_LOSS_LEASE_TIMEOUTS lock_ms=15000 statement_ms=22000"
        in first_worker_logs
    ), "Test-only lease lock/statement timeouts were not applied to the blocked attempt."
    assert _fake_fetch_count(first_worker_logs) == 0, (
        "The killed, unconsumed claim invoked the fake connector."
    )

    def expired_without_redelivery() -> bool:
        current_claim = _claim_snapshot(pg, source_id)
        return bool(
            current_claim is not None
            and current_claim.state == "active"
            and current_claim.consumed_at is None
            and _claim_is_expired(pg, source_id)
            and redis_harness.queue_depth() == 0
            and _queue_unacked_count(redis_harness, integration_queue_name) == 0
            and _unacked_index_members(redis_harness) == unacked_index_before
            and _run_snapshots(pg, source_id) == []
        )

    wait_until(
        expired_without_redelivery,
        timeout=45.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="database authorization expiry for the abandoned claim",
        diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
    )
    second_cli = _run_dispatch_cli(
        integration_test_config,
        integration_queue_name,
        extra=short_ttl_env,
    )
    assert second_cli.returncode == 0, "Expired claim was not reclaimed."
    new_claim = _claim_snapshot(pg, source_id)
    assert new_claim is not None
    assert new_claim.state == "active"
    assert new_claim.dispatch_version == old_claim.dispatch_version + 1
    assert new_claim.claim_token != old_claim.claim_token
    assert new_claim.published_at is not None
    assert redis_harness.queue_depth() == 1

    from app.worker.dispatch_publisher import build_source_dispatch_service

    stale_consume = build_source_dispatch_service(
        session_factory=pg.session_factory,
        dispatcher_id="wp3c-stale-envelope-check",
    ).consume_claim_for_run(
        source_id,
        old_claim.claim_token,
        old_claim.dispatch_version,
        fencing_version=0,
    )
    assert stale_consume.status == "superseded"
    unchanged_claim = _claim_snapshot(pg, source_id)
    assert unchanged_claim is not None
    assert unchanged_claim.claim_token == new_claim.claim_token
    assert unchanged_claim.dispatch_version == new_claim.dispatch_version
    assert unchanged_claim.state == "active"

    worker = _start_worker(
        worker_lifecycle,
        integration_test_config,
        extra_env=ack_worker_env,
        diagnostics=lambda: _diagnostics(pg, redis_harness, None, source_id),
    )
    assert worker.container_id, "Replacement worker did not report its container ID."
    assert worker.container_id != original_worker_container_id, (
        "Replacement worker unexpectedly reused the original container ID."
    )
    wait_until(
        lambda: worker.is_running() and bool(worker.child_pids()),
        timeout=20.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="fresh prefork child after child loss",
        diagnostics=lambda: _diagnostics(pg, redis_harness, worker, source_id),
    )
    runs = _wait_for_terminal_run(
        pg,
        redis_harness,
        worker,
        source_id,
        wait_until,
    )
    final_claim = _claim_snapshot(pg, source_id)
    assert final_claim is not None
    assert final_claim.state == "consumed"
    assert final_claim.dispatch_version == new_claim.dispatch_version
    assert final_claim.consumed_at is not None
    assert final_claim.claim_token == new_claim.claim_token
    assert len(runs) == 1
    assert runs[0].batch_id == new_claim.batch_id
    _verify_successful_run(pg, source_id, final_claim, runs[0])
    _assert_secret_absent(
        old_claim.claim_token,
        json.dumps(runs[0].execution_metadata, sort_keys=True),
        "Persisted run metadata",
    )

    logs = worker.logs()
    _assert_fake_factory_before_runtime(logs)
    assert _fake_fetch_count(logs) == 1, (
        "The reclaimed claim must invoke the fake connector exactly once."
    )
    _assert_secret_absent(
        old_claim.claim_token,
        first_worker_logs,
        "Abandoned-task worker logs",
    )
    _assert_secret_absent(old_claim.claim_token, logs, "Acknowledgement-loss worker logs")
    _assert_secret_absent(new_claim.claim_token, logs, "Reclaimed worker logs")
    dispatcher_output = (
        (first_cli.stdout or "")
        + (first_cli.stderr or "")
        + (second_cli.stdout or "")
        + (second_cli.stderr or "")
    )
    _assert_secret_absent(
        old_claim.claim_token,
        dispatcher_output,
        "Acknowledgement-loss dispatcher output",
    )
    _assert_secret_absent(
        new_claim.claim_token,
        dispatcher_output,
        "Acknowledgement-loss dispatcher output",
    )
    first_worker_logs_without_expected_loss = (
        _without_expected_billiard_worker_lost_traceback(first_worker_logs)
    )
    _assert_sanitized_text(
        (first_cli.stdout or "")
        + (first_cli.stderr or "")
        + (second_cli.stdout or "")
        + (second_cli.stderr or "")
        + first_worker_logs_without_expected_loss
        + logs,
        "Acknowledgement-loss CLI and worker output",
    )


def test_reconciliation_defers_active_lease_then_fails_expired_run(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    del integration_test_config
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
        worker_id=f"wp3c-reconcile-{uuid.uuid4().hex[:8]}",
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
        dispatcher_id="wp3c-reconcile",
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

    reconciler = DiscoveryRunReconciliationService(pg.session_factory)
    stale_before = datetime.now(timezone.utc) + timedelta(days=1)
    first = reconciler.reconcile_stale_runs(
        stale_before=stale_before,
        source_id=source_id,
    )
    assert first.deferred_count == 1
    assert first.items[0].reason == "active_matching_lease"
    assert _run_snapshots(pg, source_id)[0].status == "running"

    wait_until(
        lambda: _lease_is_expired(pg, source_id),
        timeout=15.0,
        interval=_POLL_INTERVAL_SECONDS,
        description="real PostgreSQL execution lease to expire",
        diagnostics=lambda: _diagnostics(
            pg,
            integration_redis_fixture,
            None,
            source_id,
        ),
    )
    second = reconciler.reconcile_stale_runs(
        stale_before=stale_before,
        source_id=source_id,
    )
    assert second.reconciled_count == 1
    assert second.items[0].reason == "matching_lease_expired"
    failed_run = _run_snapshots(pg, source_id)[0]
    assert failed_run.status == "failed"
    assert failed_run.execution_metadata["reconciled"] is True
    assert "claim_token" not in failed_run.execution_metadata
    with pg.session_factory() as session:
        persisted = session.get(DiscoveryRun, consumed.run_id)
        assert persisted is not None
        assert persisted.error_message == "ReconciledStaleRun"
        finished_at = persisted.finished_at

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
    assert _posting_count(pg, source_id) == 0


def test_task_prerun_injects_fake_factory_before_runtime_construction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import inspect

    import app.services.discovery_runtime as runtime_module
    from tests.integration import worker_bootstrap
    from tests.integration.fake_connector import fake_connector_factory

    observed_factories: list[Any] = []

    def construction_probe(*args: Any, **kwargs: Any) -> Any:
        del args
        observed_factories.append(kwargs.get("connector_factory"))
        return SimpleNamespace()

    monkeypatch.setattr(runtime_module, "build_discovery_runtime", construction_probe)
    monkeypatch.setenv("WP3C_ACK_LOSS_LEASE_LOCK_TIMEOUT_MS", "")
    monkeypatch.setenv("WP3C_ACK_LOSS_LEASE_STATEMENT_TIMEOUT_MS", "")

    worker_bootstrap._handle_test_task_prerun()
    worker_bootstrap._handle_test_task_prerun()
    runtime_module.build_discovery_runtime()

    assert observed_factories == [fake_connector_factory]
    source = inspect.getsource(worker_bootstrap)
    assert source.count("signals.task_prerun.connect(") == 1
    assert "signals.worker_process_init.connect(" not in source
    assert "_worker_process_kind" not in source


def test_publisher_redacts_task_repr_and_disables_result_storage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from celery import Celery

    from app.worker.dispatch_publisher import CeleryDispatchPublisher
    from app.worker.discovery_tasks import execute_claimed_source

    app = Celery("jobsprint.wp3c.redaction", broker="memory://")
    app.conf.update(task_ignore_result=True, result_backend=None)
    captured: dict[str, Any] = {}
    claim_token = "test-only-claim-token"

    def capture_send_task(name: str, *args: Any, **kwargs: Any) -> Any:
        captured["name"] = name
        captured["positional"] = args
        captured.update(kwargs)
        return SimpleNamespace(id="safe-test-task-id")

    monkeypatch.setattr(app, "send_task", capture_send_task)
    publisher = CeleryDispatchPublisher(app, queue_name="discovery.dispatch.wp3c")
    outcome = publisher.publish(
        SimpleNamespace(
            source_id=uuid.uuid4(),
            claim_token=claim_token,
            dispatch_version=1,
        )
    )

    assert outcome.status.value == "accepted"
    assert captured["argsrepr"] == "<redacted>"
    assert claim_token not in captured["argsrepr"]
    assert captured["kwargsrepr"] == "{}"
    assert captured["ignore_result"] is True
    assert app.conf.task_ignore_result is True
    assert app.conf.result_backend is None
    assert execute_claimed_source.ignore_result is True


def test_isolated_publisher_cannot_be_redirected_by_ambient_broker_env(
    monkeypatch: pytest.MonkeyPatch,
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
) -> None:
    from app.worker.dispatch_publisher import CeleryDispatchPublisher

    poison_url = "redis://127.0.0.1:1/1"
    expected_target = _parse_redis_target(integration_test_config.redis_url)
    poison_target = _parse_redis_target(poison_url)
    assert expected_target != poison_target, (
        "Isolated test Redis must not share the poison endpoint target."
    )

    connection_attempts: list[Any] = []

    def forbidden_connect(sock: Any, address: Any, *args: Any, **kwargs: Any) -> None:
        del sock, args, kwargs
        connection_attempts.append(address)
        raise AssertionError(
            "Isolated publisher test attempted an unexpected network connection."
        )

    def forbidden_create_connection(address: Any, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        connection_attempts.append(address)
        raise AssertionError(
            "Isolated publisher test attempted an unexpected network connection."
        )

    monkeypatch.setattr(socket.socket, "connect", forbidden_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden_connect)
    monkeypatch.setattr(socket, "create_connection", forbidden_create_connection)
    monkeypatch.delenv("CELERY_BROKER_WRITE_URL", raising=False)
    monkeypatch.delenv("CELERY_BROKER_READ_URL", raising=False)
    # Set the poison variable before helper construction so constructor-time
    # resolution is exercised, not merely a later publish call.
    monkeypatch.setenv("CELERY_BROKER_URL", poison_url)

    publisher = _make_isolated_publisher(
        integration_test_config,
        integration_queue_name,
    )
    assert isinstance(publisher, CeleryDispatchPublisher)
    effective_uri = publisher._celery_app.connection_for_write().as_uri(
        include_password=False
    )
    effective_target = _parse_redis_target(effective_uri)
    assert effective_target == expected_target
    assert effective_target != poison_target
    assert connection_attempts == []

    publication_attempted = False
    original_producer_or_acquire = publisher._celery_app.producer_or_acquire

    def guarded_producer_or_acquire(*args: Any, **kwargs: Any) -> Any:
        nonlocal publication_attempted
        publication_attempted = True
        return original_producer_or_acquire(*args, **kwargs)

    monkeypatch.setattr(
        publisher._celery_app,
        "producer_or_acquire",
        guarded_producer_or_acquire,
    )
    # A mismatched effective write broker must fail closed before the real
    # Celery send path (and therefore before any publication or connection).
    monkeypatch.setenv("CELERY_BROKER_WRITE_URL", poison_url)
    with pytest.raises(AssertionError, match="Isolated publisher"):
        _assert_isolated_publisher_write_broker(
            publisher._celery_app,
            integration_test_config,
        )
    outcome = publisher.publish(
        SimpleNamespace(
            source_id=uuid.uuid4(),
            claim_token="test-only-claim-token",
            dispatch_version=1,
        )
    )
    assert outcome.status.value == "ambiguous"
    assert publication_attempted is False
    assert connection_attempts == []
    poison_address = (poison_target[0], poison_target[2])
    assert poison_address not in connection_attempts


def test_unreachable_broker_is_ambiguous_without_republish(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
) -> None:
    pg = pg_alembic_integration_fixture
    source_id = pg.seed_source()
    _set_source_first_in_rotation(pg, source_id)
    unreachable_broker = "redis://127.0.0.1:1/14"
    cli = _run_dispatch_cli(
        integration_test_config,
        integration_queue_name,
        broker_url=unreachable_broker,
        timeout=25.0,
    )
    assert cli.returncode == 1, "Ambiguous broker publication must use CLI exit code 1."
    claim = _claim_snapshot(pg, source_id)
    assert claim is not None
    assert claim.state == "active"
    assert claim.consumed_at is None
    assert integration_redis_fixture.queue_depth() == 0
    _assert_secret_absent(
        claim.claim_token,
        (cli.stdout or "") + (cli.stderr or ""),
        "Ambiguous-publication CLI output",
    )
    _assert_sanitized_text(
        (cli.stdout or "") + (cli.stderr or ""),
        "Ambiguous-publication CLI output",
    )

    from app.worker.celery_app import create_celery_app

    app = create_celery_app()
    assert app.conf.task_publish_retry is False
    assert app.conf.task_always_eager is False
    assert app.conf.task_ignore_result is True
    assert app.conf.result_backend is None


def test_readiness_failure_does_not_start_worker_or_consume_queued_task(
    integration_test_config: IntegrationTestConfig,
    integration_queue_name: str,
    pg_alembic_integration_fixture: PgAlembicIntegrationFixture,
    integration_redis_fixture: RedisQueueHarness,
    worker_lifecycle: WorkerLifecycle,
    wait_until: Any,
) -> None:
    pg = pg_alembic_integration_fixture
    source_id = pg.seed_source()
    _set_source_first_in_rotation(pg, source_id)
    dispatched = worker_lifecycle.run_dispatch_cli(limit=1)
    assert dispatched.returncode == 0
    claim = _claim_snapshot(pg, source_id)
    assert claim is not None
    assert integration_redis_fixture.queue_depth() == 1

    current_url = make_url(integration_test_config.database_url)
    unreachable_url = current_url.set(
        host="127.0.0.1",
        port=1,
    ).render_as_string(hide_password=False)
    unreachable_code, unreachable_output = _run_readiness_gated_worker(
        integration_test_config,
        integration_queue_name,
        unreachable_url,
        worker_lifecycle,
        pg,
        integration_redis_fixture,
        source_id,
        wait_until,
    )
    _assert_readiness_stopped_startup(
        unreachable_code,
        unreachable_output,
        "Unreachable PostgreSQL",
    )
    assert all(not handle.is_running() for handle in worker_lifecycle.handles)
    assert integration_redis_fixture.queue_depth() == 1
    unreachable_claim = _claim_snapshot(pg, source_id)
    assert unreachable_claim is not None
    assert unreachable_claim.state == "active"
    assert unreachable_claim.consumed_at is None
    assert _run_snapshots(pg, source_id) == []

    old_schema_outputs = [unreachable_output]
    for label, old_schema_url in (
        ("Pre-0008 PostgreSQL (revision 0007)", _old_schema_database_url(integration_test_config)),
        ("Pre-0009 PostgreSQL (revision 0008)", _pre_0009_database_url(integration_test_config)),
    ):
        old_schema_code, old_schema_output = _run_readiness_gated_worker(
            integration_test_config,
            integration_queue_name,
            old_schema_url,
            worker_lifecycle,
            pg,
            integration_redis_fixture,
            source_id,
            wait_until,
        )
        _assert_readiness_stopped_startup(
            old_schema_code,
            old_schema_output,
            label,
        )
        assert "older than revision 0009" in old_schema_output.lower()
        assert all(not handle.is_running() for handle in worker_lifecycle.handles)
        assert integration_redis_fixture.queue_depth() == 1
        assert _run_snapshots(pg, source_id) == []
        final_claim = _claim_snapshot(pg, source_id)
        assert final_claim is not None
        assert final_claim.state == "active"
        assert final_claim.consumed_at is None
        old_schema_outputs.append(old_schema_output)
    _assert_secret_absent(
        claim.claim_token,
        "".join(old_schema_outputs),
        "Readiness failure output",
    )
    _assert_sanitized_text(
        "".join(old_schema_outputs),
        "Readiness failure output",
    )


def test_container_child_termination_uses_container_pid_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from . import conftest as integration_conftest

    missing_id = WorkerHandle(
        kind="container",
        name="wp3c-container-without-id",
    )
    with pytest.raises(RuntimeError, match="container ID"):
        missing_id.force_kill_child(2468)

    stopped = WorkerHandle(
        kind="container",
        name="wp3c-stopped-container",
        container_id="stopped-container-id",
    )
    monkeypatch.setattr(stopped, "_container_state", lambda: {"Running": False})
    with pytest.raises(RuntimeError, match="not running"):
        stopped.force_kill_child(2468)

    worker = WorkerHandle(
        kind="container",
        name="wp3c-live-container",
        container_id="live-container-id",
    )
    monkeypatch.setattr(worker, "_container_state", lambda: {"Running": True})
    killed = False
    executed: list[list[str]] = []
    timeouts: list[float] = []

    def fake_run_docker(
        args: Any,
        *,
        timeout: float,
    ) -> subprocess.CompletedProcess:
        nonlocal killed
        command = list(args)
        executed.append(command)
        timeouts.append(timeout)
        assert command[:2] == ["exec", "live-container-id"]
        assert command[2:4] == ["python", "-c"]
        script = command[4]
        compile(script, "<container-worker-process-probe>", "exec")
        if "os.scandir('/proc')" in script:
            stdout = "" if killed else "2468\n"
            return subprocess.CompletedProcess(command, 0, stdout, "")
        if "os.kill(int(sys.argv[1]), signal.SIGKILL)" in script:
            assert command[-1] == "2468"
            killed = True
            return subprocess.CompletedProcess(command, 0, "", "")
        raise AssertionError("Unexpected docker exec operation.")

    monkeypatch.setattr(integration_conftest, "_run_docker", fake_run_docker)
    with pytest.raises(RuntimeError, match="not a tracked child"):
        worker.force_kill_child(9999)
    assert not killed

    worker.force_kill_child(2468)

    assert killed
    assert worker.is_running()
    assert sum(
        "os.kill(int(sys.argv[1]), signal.SIGKILL)" in args[4]
        for args in executed
    ) == 1
    assert timeouts == [10.0, 10.0, 15.0, 10.0]


def test_process_child_termination_keeps_host_signal_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from . import conftest as integration_conftest

    target = 2468
    worker = WorkerHandle(
        kind="process",
        name="wp3c-local-process",
        process=SimpleNamespace(pid=1357),
    )
    monkeypatch.setattr(worker, "child_pids", lambda: [target])

    if integration_conftest.os.name == "posix":
        signals_sent: list[tuple[int, int]] = []
        monkeypatch.setattr(
            integration_conftest.os,
            "kill",
            lambda pid, sig: signals_sent.append((pid, sig)),
        )
        worker.force_kill_child(target)
        assert signals_sent == [(target, integration_conftest.signal.SIGKILL)]
    else:
        commands: list[list[str]] = []

        def fake_run(args: Any, **kwargs: Any) -> subprocess.CompletedProcess:
            commands.append(list(args))
            return subprocess.CompletedProcess(args, 0, "", "")

        monkeypatch.setattr(integration_conftest.subprocess, "run", fake_run)
        worker.force_kill_child(target)
        assert commands == [["taskkill", "/PID", str(target), "/F", "/T"]]


__all__ = [
    "test_acknowledgement_loss_expires_and_reclaims_claim",
    "test_billiard_worker_lost_traceback_allowance_is_narrow",
    "test_container_child_termination_uses_container_pid_namespace",
    "test_duplicate_broker_delivery_has_one_run_and_no_duplicate_ingestion",
    "test_one_shot_dispatch_executes_once_in_real_worker_and_redacts",
    "test_publisher_redacts_task_repr_and_disables_result_storage",
    "test_process_child_termination_keeps_host_signal_path",
    "test_readiness_failure_does_not_start_worker_or_consume_queued_task",
    "test_task_prerun_injects_fake_factory_before_runtime_construction",
    "test_reconciliation_defers_active_lease_then_fails_expired_run",
    "test_unreachable_broker_is_ambiguous_without_republish",
]
