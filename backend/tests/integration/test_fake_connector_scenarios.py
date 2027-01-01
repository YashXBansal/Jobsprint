"""Focused U0/U1 safety and deterministic fake connector scenario tests.

These tests are network-free and need no PostgreSQL/Redis services: Mode B is
exercised with an in-memory Redis-compatible client, and production schedule
contracts are exercised with the existing SQLite unit-test fixture.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import os
import threading
import time
import uuid

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from app.models.job import (
    DiscoveryRun,
    JobSource,
    JobSourcePosting,
    SourceExecutionLease,
)
from app.services.board_discovery_service import BoardDiscoveryService
from app.services.connectors.base import (
    ConnectorError,
    ConnectorRateLimitError,
    ConnectorSourceConfig,
    ConnectorValidationError,
)
from app.services.discovery_schedule_policy import DiscoverySchedulePolicy
from app.services.job_ingestion_service import JobIngestionService
from app.services.source_execution_lease_service import SourceExecutionLeaseService

from tests.integration import fake_connector as fake_connector_module
from tests.integration.conftest import IntegrationTestConfig, RedisQueueHarness
from tests.integration.fake_connector import (
    DEFAULT_POSTING_COUNT,
    FakeConnector,
    INVALID_RETRY_AFTER_HEADER,
    SCENARIO_BLOCKING,
    SCENARIO_INVALID_RETRY_AFTER,
    SCENARIO_PARTIAL,
    SCENARIO_PROVIDER_FAILURE,
    SCENARIO_SUCCESS,
    SCENARIO_VALID_RETRY_AFTER,
    VALID_RETRY_AFTER_SECONDS,
    fake_connector_factory,
    resolve_scenario,
)
from tests.integration.fake_connector_barrier import (
    BARRIER_NAMESPACE_ENV,
    BLOCK_TIMEOUT_ENV,
    ENTERED_MARKER,
    RELEASED_MARKER,
    RELEASE_ACK_SCRIPT,
    RELEASE_TRANSITION_SCRIPT,
    STATE_ENTERED,
    STATE_RELEASED,
    STATE_RELEASE_REQUESTED,
    STATE_TIMED_OUT,
    TEST_REDIS_URL_ENV,
    TIMEOUT_TRANSITION_SCRIPT,
    FakeConnectorBarrier,
    FakeConnectorBarrierTimeout,
    parse_block_timeout,
    validate_barrier_namespace,
    validate_barrier_redis_url,
    wait_at_worker_barrier,
)
from tests.integration.fake_connector_barrier import FakeConnectorBarrierError


_TEST_REDIS_URL = "redis://127.0.0.1:16379/15"


class _MemoryRedis:
    """Small bounded TTL Redis-compatible double for barrier tests."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: dict[str, tuple[str, float | None]] = {}
        self.close_calls = 0

    def _purge_expired_locked(self, now: float) -> None:
        expired = [
            key
            for key, (_value, expiry) in self._values.items()
            if expiry is not None and expiry <= now
        ]
        for key in expired:
            self._values.pop(key, None)

    def get(self, key: str) -> str | None:
        with self._lock:
            now = time.monotonic()
            self._purge_expired_locked(now)
            entry = self._values.get(key)
            return entry[0] if entry is not None else None

    def set(
        self,
        key: str,
        value: str,
        *,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool:
        with self._lock:
            now = time.monotonic()
            self._purge_expired_locked(now)
            if nx and key in self._values:
                return False
            expiry = now + float(ex) if ex is not None else None
            self._values[key] = (str(value), expiry)
            return True

    def eval(self, script: str, numkeys: int, *keys_and_args):
        """Atomic Redis Lua transition double keyed by the exact scripts."""
        if numkeys != 1 or len(keys_and_args) != 2:
            raise ValueError("Barrier test scripts expect one key and one TTL.")
        key = str(keys_and_args[0])
        ttl = int(keys_and_args[1])
        if ttl <= 0:
            raise ValueError("Barrier test script TTL must be positive.")
        with self._lock:
            now = time.monotonic()
            self._purge_expired_locked(now)
            entry = self._values.get(key)
            current = entry[0] if entry is not None else None

            def write(value: str) -> str:
                self._values[key] = (value, now + float(ttl))
                return value

            if script == RELEASE_TRANSITION_SCRIPT:
                if current is None or current == STATE_ENTERED:
                    return write(STATE_RELEASE_REQUESTED)
                return current
            if script == TIMEOUT_TRANSITION_SCRIPT:
                if current == STATE_ENTERED:
                    return write(STATE_TIMED_OUT)
                return current
            if script == RELEASE_ACK_SCRIPT:
                if current == STATE_TIMED_OUT:
                    return current
                if current in (STATE_RELEASE_REQUESTED, STATE_RELEASED):
                    return write(STATE_RELEASED)
                return current
            raise AssertionError("Unsupported barrier Lua script in test double.")

    def delete(self, key: str) -> int:
        with self._lock:
            self._purge_expired_locked(time.monotonic())
            return 1 if self._values.pop(key, None) is not None else 0

    def ttl(self, key: str) -> int:
        with self._lock:
            now = time.monotonic()
            self._purge_expired_locked(now)
            entry = self._values.get(key)
            if entry is None:
                return -2
            expiry = entry[1]
            if expiry is None:
                return -1
            return max(1, int(expiry - now + 0.999))

    def close(self) -> None:
        self.close_calls += 1


@pytest.fixture(scope="function")
def session_factory(db_session):
    return sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _config(
    board_identifier: str,
    *,
    provider: str = "greenhouse",
    region: str = "global",
) -> ConnectorSourceConfig:
    return ConnectorSourceConfig(
        ats_provider=provider,
        company_name="WP4 Synthetic Corp",
        board_identifier=board_identifier,
        api_region=region,
    )


def _seed_source(
    db_session,
    *,
    board_identifier: str,
    provider: str = "greenhouse",
) -> JobSource:
    source = JobSource(
        company_name="WP4 Synthetic Corp",
        ats_provider=provider,
        board_identifier=board_identifier,
        api_region="global",
        is_active=True,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()
    return source


def _policy() -> DiscoverySchedulePolicy:
    return DiscoverySchedulePolicy(
        success_interval_seconds=600,
        provider_success_intervals={},
        minimum_interval_seconds=1,
        maximum_interval_seconds=3600,
        retry_base_seconds=10,
        retry_max_seconds=30,
    )


def _make_board(session_factory) -> BoardDiscoveryService:
    lease_service = SourceExecutionLeaseService(
        session_factory=session_factory,
        lease_ttl_seconds=300,
    )
    ingestion = JobIngestionService(
        session_factory=session_factory,
        connector_factory=fake_connector_factory,
        lease_service=lease_service,
    )
    return BoardDiscoveryService(
        session_factory=session_factory,
        ingestion_service=ingestion,
        lease_service=lease_service,
        heartbeat_interval_seconds=100.0,
        schedule_policy=_policy(),
    )


def _configure_memory_barrier(
    monkeypatch: pytest.MonkeyPatch,
    *,
    timeout: str = "2",
    redis_url: str = _TEST_REDIS_URL,
):
    redis_client = _MemoryRedis()
    created_urls: list[str] = []

    def create_client(url: str):
        created_urls.append(url)
        return redis_client

    monkeypatch.setattr(
        fake_connector_module,
        "_create_barrier_redis_client",
        create_client,
    )
    namespace = f"wp4{uuid.uuid4().hex[:16]}"
    monkeypatch.setenv(TEST_REDIS_URL_ENV, redis_url)
    monkeypatch.setenv(BARRIER_NAMESPACE_ENV, namespace)
    monkeypatch.setenv(BLOCK_TIMEOUT_ENV, timeout)
    return redis_client, created_urls, namespace


# ---------------------------------------------------------------------------
# Mode selection and compatibility
# ---------------------------------------------------------------------------


def test_mode_a_default_and_explicit_success_behavior_is_unchanged():
    connector = FakeConnector()
    assert resolve_scenario("wp3b-legacy-board") == SCENARIO_SUCCESS
    assert resolve_scenario("wp4-a-success") == SCENARIO_SUCCESS

    legacy = connector.fetch_postings(_config("wp3b-legacy-board"))
    explicit = connector.fetch_postings(_config("wp4-a-success"))
    for postings in (legacy, explicit):
        assert len(postings) == DEFAULT_POSTING_COUNT
        assert postings[0].title == "Fake Greenhouse Entry Level Role 1"
        assert postings[1].title == "Fake Greenhouse Entry Level Role 2"
        assert all(posting.raw_payload["synthetic"] is True for posting in postings)
    assert legacy[0].external_job_id != explicit[0].external_job_id


def test_each_scenario_is_selected_deterministically_from_source_board():
    expected = {
        "wp4-a-x": SCENARIO_SUCCESS,
        "wp4-b-x": SCENARIO_BLOCKING,
        "wp4-c-x": SCENARIO_PROVIDER_FAILURE,
        "wp4-d-x": SCENARIO_VALID_RETRY_AFTER,
        "wp4-e-x": SCENARIO_INVALID_RETRY_AFTER,
        "wp4-f-x": SCENARIO_PARTIAL,
        "ordinary-board": SCENARIO_SUCCESS,
        "wp3b-random": SCENARIO_SUCCESS,
    }
    for board_identifier, scenario in expected.items():
        assert resolve_scenario(board_identifier) == scenario


@pytest.mark.parametrize(
    "board_identifier",
    [
        "wp4-x-unknown",
        "wp4-",
        "wp4-a",
        "wp4-a-",
        "wp4--suffix",
        "WP4-Z-suffix",
    ],
)
def test_unknown_or_malformed_scenario_fails_closed(board_identifier: str):
    with pytest.raises(ConnectorValidationError) as exc_info:
        FakeConnector().fetch_postings(_config(board_identifier))
    assert str(exc_info.value) == "Unknown or invalid FakeConnector scenario."
    assert board_identifier not in str(exc_info.value)


# ---------------------------------------------------------------------------
# Mode B: cross-process barrier behavior
# ---------------------------------------------------------------------------


def test_mode_b_exposes_entry_release_and_cleanup(monkeypatch, caplog):
    redis_client, created_urls, namespace = _configure_memory_barrier(
        monkeypatch,
        timeout="2",
    )
    board_identifier = "wp4-b-release"
    barrier = FakeConnectorBarrier(
        client=redis_client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
    )
    result: dict[str, object] = {}

    def run_fetch() -> None:
        try:
            result["postings"] = FakeConnector().fetch_postings(
                _config(board_identifier)
            )
        except BaseException as exc:  # pragma: no cover - asserted below
            result["error"] = exc

    with caplog.at_level("INFO"):
        thread = threading.Thread(target=run_fetch, daemon=True)
        thread.start()
        try:
            assert barrier.wait_entered(timeout=2.0) == STATE_ENTERED
            assert thread.is_alive()
            barrier.release()
            thread.join(timeout=2.0)
            assert not thread.is_alive()
            assert "error" not in result
            assert len(result["postings"]) == DEFAULT_POSTING_COUNT
            assert barrier.wait_released(timeout=2.0) == STATE_RELEASED
        finally:
            barrier.cleanup()
            thread.join(timeout=2.0)

    assert barrier.state() is None
    assert created_urls == [_TEST_REDIS_URL]
    assert redis_client.close_calls == 1
    assert ENTERED_MARKER in caplog.text
    assert RELEASED_MARKER in caplog.text


def test_mode_b_times_out_finitely_with_sanitized_error(monkeypatch, caplog):
    redis_client, created_urls, namespace = _configure_memory_barrier(
        monkeypatch,
        timeout="0.4",
    )
    board_identifier = "wp4-b-timeout"
    barrier = FakeConnectorBarrier(
        client=redis_client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
    )
    result: dict[str, object] = {}

    def run_fetch() -> None:
        try:
            result["postings"] = FakeConnector().fetch_postings(
                _config(board_identifier)
            )
        except BaseException as exc:
            result["error"] = exc

    thread = threading.Thread(target=run_fetch, daemon=True)
    thread.start()
    try:
        barrier.wait_entered(timeout=2.0)
        thread.join(timeout=2.0)
        assert not thread.is_alive()
        error = result.get("error")
        assert isinstance(error, ConnectorError)
        assert type(error) is ConnectorError
        assert str(error) == "FakeConnectorBlockingTimeout"
        assert board_identifier not in str(error)
        assert namespace not in str(error)
        assert _TEST_REDIS_URL not in str(error)
        assert barrier.state() == STATE_TIMED_OUT
    finally:
        barrier.cleanup()
        thread.join(timeout=2.0)

    assert barrier.state() is None
    assert created_urls == [_TEST_REDIS_URL]
    assert redis_client.close_calls == 1


def test_release_wins_race_with_timeout_transition_and_worker_succeeds():
    client = _MemoryRedis()
    namespace = f"wp4{uuid.uuid4().hex[:16]}"
    board_identifier = "wp4-b-release-wins"
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
    )
    client.set(barrier.key, STATE_ENTERED, ex=60)
    timeout_waiting = threading.Event()
    allow_timeout = threading.Event()
    original_eval = client.eval

    def gated_eval(script, numkeys, *keys_and_args):
        if script == TIMEOUT_TRANSITION_SCRIPT and not allow_timeout.is_set():
            timeout_waiting.set()
            assert allow_timeout.wait(2.0)
        return original_eval(script, numkeys, *keys_and_args)

    client.eval = gated_eval
    result: dict[str, object] = {}

    def run_worker() -> None:
        try:
            result["value"] = wait_at_worker_barrier(
                client,
                namespace=namespace,
                provider="greenhouse",
                board_identifier=board_identifier,
                timeout_seconds=0.05,
                poll_interval=0.01,
                state_ttl_seconds=60,
            )
        except BaseException as exc:  # pragma: no cover - asserted below
            result["error"] = exc

    thread = threading.Thread(target=run_worker, daemon=True)
    thread.start()
    try:
        assert timeout_waiting.wait(2.0)
        barrier.release()
        assert barrier.state() == STATE_RELEASE_REQUESTED
        allow_timeout.set()
        thread.join(timeout=2.0)
        assert not thread.is_alive()
        assert "error" not in result
        assert result["value"].state == STATE_RELEASED
        assert barrier.state() == STATE_RELEASED
    finally:
        allow_timeout.set()
        thread.join(timeout=2.0)
        barrier.cleanup()


def test_timeout_wins_race_with_release_transition_and_stays_terminal():
    client = _MemoryRedis()
    namespace = f"wp4{uuid.uuid4().hex[:16]}"
    board_identifier = "wp4-b-timeout-wins"
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
    )
    client.set(barrier.key, STATE_ENTERED, ex=60)
    release_waiting = threading.Event()
    allow_release = threading.Event()
    original_eval = client.eval

    def gated_eval(script, numkeys, *keys_and_args):
        if script == RELEASE_TRANSITION_SCRIPT and not allow_release.is_set():
            release_waiting.set()
            assert allow_release.wait(2.0)
        return original_eval(script, numkeys, *keys_and_args)

    client.eval = gated_eval
    release_result: dict[str, object] = {}

    def run_release() -> None:
        try:
            barrier.release()
        except BaseException as exc:  # pragma: no cover - asserted below
            release_result["error"] = exc

    thread = threading.Thread(target=run_release, daemon=True)
    thread.start()
    try:
        assert release_waiting.wait(2.0)
        with pytest.raises(FakeConnectorBarrierTimeout):
            wait_at_worker_barrier(
                client,
                namespace=namespace,
                provider="greenhouse",
                board_identifier=board_identifier,
                timeout_seconds=0.05,
                poll_interval=0.01,
                state_ttl_seconds=60,
            )
        assert barrier.state() == STATE_TIMED_OUT
        allow_release.set()
        thread.join(timeout=2.0)
        assert not thread.is_alive()
        assert "error" not in release_result
        assert barrier.state() == STATE_TIMED_OUT
    finally:
        allow_release.set()
        thread.join(timeout=2.0)
        barrier.cleanup()


@pytest.mark.parametrize("terminal_state", [STATE_RELEASED, STATE_TIMED_OUT])
def test_barrier_terminal_states_cannot_be_overwritten(terminal_state: str):
    from tests.integration.fake_connector_barrier import (
        _release_ack_transition,
        _release_transition,
        _timeout_transition,
    )

    client = _MemoryRedis()
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=f"wp4{uuid.uuid4().hex[:16]}",
        provider="greenhouse",
        board_identifier=f"wp4-b-terminal-{terminal_state}",
    )
    client.set(barrier.key, terminal_state, ex=60)

    barrier.release()
    assert barrier.state() == terminal_state
    assert _release_transition(client, barrier.key, 60) == terminal_state
    assert _timeout_transition(client, barrier.key, 60) == terminal_state
    assert _release_ack_transition(client, barrier.key, 60) == terminal_state
    assert barrier.state() == terminal_state

    if terminal_state == STATE_RELEASED:
        result = wait_at_worker_barrier(
            client,
            namespace=barrier.namespace,
            provider="greenhouse",
            board_identifier=barrier.board_identifier,
            timeout_seconds=0.1,
            poll_interval=0.01,
            state_ttl_seconds=60,
        )
        assert result.state == STATE_RELEASED
    else:
        with pytest.raises(FakeConnectorBarrierTimeout):
            wait_at_worker_barrier(
                client,
                namespace=barrier.namespace,
                provider="greenhouse",
                board_identifier=barrier.board_identifier,
                timeout_seconds=0.1,
                poll_interval=0.01,
                state_ttl_seconds=60,
            )
    assert barrier.state() == terminal_state
    barrier.cleanup()


def test_barrier_pre_release_before_worker_entry_is_acknowledged():
    client = _MemoryRedis()
    namespace = f"wp4{uuid.uuid4().hex[:16]}"
    board_identifier = "wp4-b-pre-release"
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
    )

    barrier.release()
    assert barrier.state() == STATE_RELEASE_REQUESTED
    barrier.release()
    assert barrier.state() == STATE_RELEASE_REQUESTED

    result = wait_at_worker_barrier(
        client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
        timeout_seconds=0.5,
        poll_interval=0.01,
        state_ttl_seconds=60,
    )
    assert result.state == STATE_RELEASED
    assert result.entered is False
    assert barrier.state() == STATE_RELEASED
    barrier.cleanup()
    assert barrier.state() is None


def test_barrier_repeated_release_is_safe_across_states():
    client = _MemoryRedis()
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=f"wp4{uuid.uuid4().hex[:16]}",
        provider="greenhouse",
        board_identifier="wp4-b-repeated-release",
    )

    barrier.release()
    barrier.release()
    assert barrier.state() == STATE_RELEASE_REQUESTED

    client.delete(barrier.key)
    client.set(barrier.key, STATE_ENTERED, ex=60)
    barrier.release()
    barrier.release()
    assert barrier.state() == STATE_RELEASE_REQUESTED

    client.set(barrier.key, STATE_RELEASED, ex=60)
    barrier.release()
    barrier.release()
    assert barrier.state() == STATE_RELEASED

    client.set(barrier.key, STATE_TIMED_OUT, ex=60)
    barrier.release()
    barrier.release()
    assert barrier.state() == STATE_TIMED_OUT
    barrier.cleanup()


def test_cleanup_before_worker_entry_creates_pre_release_marker():
    client = _MemoryRedis()
    namespace = f"wp4{uuid.uuid4().hex[:16]}"
    board_identifier = "wp4-b-cleanup-before-entry"
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
        state_ttl_seconds=60,
    )

    barrier.cleanup(timeout=0.05, interval=0.01)
    assert barrier.state() == STATE_RELEASE_REQUESTED
    assert 0 < client.ttl(barrier.key) <= 60

    result = wait_at_worker_barrier(
        client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
        timeout_seconds=0.5,
        poll_interval=0.01,
        state_ttl_seconds=60,
    )
    assert result.state == STATE_RELEASED
    assert result.entered is False
    assert barrier.state() == STATE_RELEASED

    barrier.cleanup(timeout=0.5, interval=0.01)
    assert barrier.state() is None


def test_cleanup_while_worker_delayed_before_entry_does_not_strand_it():
    client = _MemoryRedis()
    namespace = f"wp4{uuid.uuid4().hex[:16]}"
    board_identifier = "wp4-b-cleanup-delayed-worker"
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
        state_ttl_seconds=60,
    )
    marker_created = threading.Event()
    allow_worker_entry = threading.Event()
    original_eval = client.eval

    def tracking_eval(script, numkeys, *keys_and_args):
        result = original_eval(script, numkeys, *keys_and_args)
        if script == RELEASE_TRANSITION_SCRIPT:
            marker_created.set()
        return result

    client.eval = tracking_eval
    worker_result: dict[str, object] = {}
    cleanup_result: dict[str, object] = {}

    def run_worker() -> None:
        assert allow_worker_entry.wait(2.0)
        try:
            worker_result["value"] = wait_at_worker_barrier(
                client,
                namespace=namespace,
                provider="greenhouse",
                board_identifier=board_identifier,
                timeout_seconds=0.5,
                poll_interval=0.01,
                state_ttl_seconds=60,
            )
        except BaseException as exc:  # pragma: no cover - asserted below
            worker_result["error"] = exc

    def run_cleanup() -> None:
        try:
            barrier.cleanup(timeout=1.0, interval=0.01)
        except BaseException as exc:  # pragma: no cover - asserted below
            cleanup_result["error"] = exc

    worker_thread = threading.Thread(target=run_worker, daemon=True)
    cleanup_thread = threading.Thread(target=run_cleanup, daemon=True)
    try:
        worker_thread.start()
        cleanup_thread.start()
        assert marker_created.wait(2.0)
        assert barrier.state() == STATE_RELEASE_REQUESTED
        assert cleanup_thread.is_alive()
        allow_worker_entry.set()
        worker_thread.join(timeout=2.0)
        cleanup_thread.join(timeout=2.0)
        assert not worker_thread.is_alive()
        assert not cleanup_thread.is_alive()
        assert "error" not in worker_result
        assert worker_result["value"].state == STATE_RELEASED
        assert worker_result["value"].entered is False
        assert "error" not in cleanup_result
        assert barrier.state() is None
    finally:
        allow_worker_entry.set()
        worker_thread.join(timeout=2.0)
        cleanup_thread.join(timeout=2.0)


@pytest.mark.parametrize(
    "initial_state",
    [STATE_ENTERED, STATE_RELEASE_REQUESTED],
)
def test_cleanup_ack_timeout_preserves_pending_release_marker_and_ttl(
    initial_state: str,
):
    client = _MemoryRedis()
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=f"wp4{uuid.uuid4().hex[:16]}",
        provider="greenhouse",
        board_identifier=f"wp4-b-cleanup-timeout-{initial_state}",
        state_ttl_seconds=60,
    )
    client.set(barrier.key, initial_state, ex=60)

    barrier.cleanup(timeout=0.05, interval=0.01)

    assert barrier.state() == STATE_RELEASE_REQUESTED
    assert 0 < client.ttl(barrier.key) <= 60


def test_worker_entering_after_cleanup_ack_timeout_observes_release_and_proceeds():
    client = _MemoryRedis()
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=f"wp4{uuid.uuid4().hex[:16]}",
        provider="greenhouse",
        board_identifier="wp4-b-late-worker-after-cleanup",
        state_ttl_seconds=60,
    )
    client.set(barrier.key, STATE_RELEASE_REQUESTED, ex=60)

    barrier.cleanup(timeout=0.05, interval=0.01)
    assert barrier.state() == STATE_RELEASE_REQUESTED

    result = wait_at_worker_barrier(
        client,
        namespace=barrier.namespace,
        provider="greenhouse",
        board_identifier=barrier.board_identifier,
        timeout_seconds=0.5,
        poll_interval=0.01,
        state_ttl_seconds=60,
    )
    assert result.state == STATE_RELEASED
    assert result.entered is False
    assert barrier.state() == STATE_RELEASED

    barrier.cleanup(timeout=0.5, interval=0.01)
    assert barrier.state() is None


@pytest.mark.skipif(
    not os.getenv(TEST_REDIS_URL_ENV, "").strip(),
    reason=(
        "Real Redis Lua verification requires an isolated "
        "JOBSPRINT_TEST_REDIS_URL."
    ),
)
def test_real_isolated_redis_lua_transitions_are_compatible():
    import redis

    from tests.integration.conftest import (
        _load_app_config_snapshot,
        _validate_redis_url,
    )

    raw_url = os.environ[TEST_REDIS_URL_ENV]
    (
        _database_url,
        app_redis_url,
        app_broker_url,
        _queue,
    ) = _load_app_config_snapshot()
    isolated_url = validate_barrier_redis_url(
        _validate_redis_url(raw_url, (app_redis_url, app_broker_url))
    )
    client = redis.Redis.from_url(
        isolated_url,
        socket_connect_timeout=2,
        socket_timeout=2,
        decode_responses=True,
    )
    barrier = FakeConnectorBarrier(
        client=client,
        namespace=f"wp4realredis{uuid.uuid4().hex}",
        provider="greenhouse",
        board_identifier="wp4-b-real-redis",
    )
    try:
        # Absent cleanup pre-release survives ack timeout, repeated release,
        # worker acknowledgement, and terminal cleanup deletion.
        barrier.cleanup(timeout=0.05, interval=0.01)
        assert barrier.state() == STATE_RELEASE_REQUESTED
        barrier.release()
        assert barrier.state() == STATE_RELEASE_REQUESTED
        result = wait_at_worker_barrier(
            client,
            namespace=barrier.namespace,
            provider="greenhouse",
            board_identifier=barrier.board_identifier,
            timeout_seconds=0.5,
            poll_interval=0.01,
            state_ttl_seconds=60,
        )
        assert result.state == STATE_RELEASED
        assert result.entered is False
        assert barrier.state() == STATE_RELEASED
        barrier.cleanup(timeout=0.5, interval=0.01)
        assert barrier.state() is None

        # Entered -> release before timeout -> released.
        client.delete(barrier.key)
        client.set(barrier.key, STATE_ENTERED, ex=60)
        barrier.release()
        assert barrier.state() == STATE_RELEASE_REQUESTED
        ack = wait_at_worker_barrier(
            client,
            namespace=barrier.namespace,
            provider="greenhouse",
            board_identifier=barrier.board_identifier,
            timeout_seconds=0.5,
            poll_interval=0.01,
            state_ttl_seconds=60,
        )
        assert ack.state == STATE_RELEASED
        assert barrier.state() == STATE_RELEASED

        # Entered -> timeout -> timed_out; a late release cannot overwrite it.
        client.delete(barrier.key)
        client.set(barrier.key, STATE_ENTERED, ex=60)
        with pytest.raises(FakeConnectorBarrierTimeout):
            wait_at_worker_barrier(
                client,
                namespace=barrier.namespace,
                provider="greenhouse",
                board_identifier=barrier.board_identifier,
                timeout_seconds=0.05,
                poll_interval=0.01,
                state_ttl_seconds=60,
            )
        assert barrier.state() == STATE_TIMED_OUT
        barrier.release()
        assert barrier.state() == STATE_TIMED_OUT
    finally:
        try:
            client.delete(barrier.key)
        finally:
            client.close()


def test_harness_barrier_context_releases_waiting_worker_after_assertion_failure(
    monkeypatch,
):
    redis_client, created_urls, namespace = _configure_memory_barrier(
        monkeypatch,
        timeout="2",
    )
    config = IntegrationTestConfig(
        database_url="postgresql://test:test@127.0.0.1:5432/jobsprint_test",
        redis_url=_TEST_REDIS_URL,
        queue_base="discovery.dispatch.wp4test",
    )
    harness = RedisQueueHarness(
        config=config,
        queue_name=config.make_queue_name(),
        client=redis_client,
    )
    board_identifier = "wp4-b-context-cleanup"
    result: dict[str, object] = {}

    def run_fetch() -> None:
        try:
            result["postings"] = FakeConnector().fetch_postings(
                _config(board_identifier)
            )
        except BaseException as exc:  # pragma: no cover - asserted below
            result["error"] = exc

    thread = threading.Thread(target=run_fetch, daemon=True)
    try:
        with pytest.raises(RuntimeError, match="simulated assertion failure"):
            with harness.fake_connector_barrier(
                provider="greenhouse",
                board_identifier=board_identifier,
            ) as barrier:
                monkeypatch.setenv(BARRIER_NAMESPACE_ENV, barrier.namespace)
                thread.start()
                barrier.wait_entered(timeout=2.0)
                raise RuntimeError("simulated assertion failure")
        thread.join(timeout=2.0)
        assert not thread.is_alive()
        assert "error" not in result
        assert len(result["postings"]) == DEFAULT_POSTING_COUNT
        assert barrier.state() is None
    finally:
        harness.release_all_fake_connector_barriers()
        thread.join(timeout=2.0)

    assert created_urls == [_TEST_REDIS_URL]
    assert redis_client.close_calls == 1


def test_harness_release_all_tracked_barriers_unblocks_worker(monkeypatch):
    redis_client, _created_urls, namespace = _configure_memory_barrier(
        monkeypatch,
        timeout="2",
    )
    config = IntegrationTestConfig(
        database_url="postgresql://test:test@127.0.0.1:5432/jobsprint_test",
        redis_url=_TEST_REDIS_URL,
        queue_base="discovery.dispatch.wp4test",
    )
    harness = RedisQueueHarness(
        config=config,
        queue_name=config.make_queue_name(),
        client=redis_client,
    )
    board_identifier = "wp4-b-release-all"
    barrier = harness.create_fake_connector_barrier(
        provider="greenhouse",
        board_identifier=board_identifier,
        namespace=namespace,
    )
    result: dict[str, object] = {}

    def run_fetch() -> None:
        try:
            result["postings"] = FakeConnector().fetch_postings(
                _config(board_identifier)
            )
        except BaseException as exc:  # pragma: no cover - asserted below
            result["error"] = exc

    thread = threading.Thread(target=run_fetch, daemon=True)
    thread.start()
    try:
        barrier.wait_entered(timeout=2.0)
        harness.release_all_fake_connector_barriers()
        thread.join(timeout=2.0)
        assert not thread.is_alive()
        assert "error" not in result
        assert barrier.state() is None
    finally:
        harness.release_all_fake_connector_barriers()
        thread.join(timeout=2.0)


def test_invalid_mode_b_configuration_fails_before_redis_client_creation(
    monkeypatch,
):
    created: list[str] = []
    monkeypatch.setattr(
        fake_connector_module,
        "_create_barrier_redis_client",
        lambda url: created.append(url) or _MemoryRedis(),
    )
    base_env = {
        BARRIER_NAMESPACE_ENV: "wp4validnamespace",
        BLOCK_TIMEOUT_ENV: "1",
        TEST_REDIS_URL_ENV: _TEST_REDIS_URL,
    }

    cases = [
        (BARRIER_NAMESPACE_ENV, ""),
        (BARRIER_NAMESPACE_ENV, "invalid namespace!"),
        (BLOCK_TIMEOUT_ENV, "0"),
        (BLOCK_TIMEOUT_ENV, "-5"),
        (BLOCK_TIMEOUT_ENV, "nan"),
        (BLOCK_TIMEOUT_ENV, "inf"),
        (BLOCK_TIMEOUT_ENV, "abc"),
        (BLOCK_TIMEOUT_ENV, "301"),
        (TEST_REDIS_URL_ENV, ""),
        (TEST_REDIS_URL_ENV, "http://127.0.0.1:6379/15"),
        (TEST_REDIS_URL_ENV, "redis://127.0.0.1:6379"),
        (TEST_REDIS_URL_ENV, "redis://127.0.0.1:6379/not-a-db"),
    ]
    for key, bad_value in cases:
        for env_key, env_value in base_env.items():
            monkeypatch.setenv(env_key, env_value)
        monkeypatch.setenv(key, bad_value)
        with pytest.raises(ConnectorValidationError) as exc_info:
            FakeConnector().fetch_postings(_config("wp4-b-invalid"))
        assert str(exc_info.value) == (
            "Invalid FakeConnector blocking configuration."
        )
        if bad_value:
            assert bad_value not in str(exc_info.value)
    assert created == []


def test_barrier_helper_validation_is_bounded_and_sanitized():
    assert parse_block_timeout("") == 30.0
    assert parse_block_timeout("0.25") == 0.25
    for invalid_timeout in ("0", "-1", "nan", "inf", "301", "x", True):
        with pytest.raises(FakeConnectorBarrierError) as exc_info:
            parse_block_timeout(invalid_timeout)
        assert str(exc_info.value) == "Invalid fake connector block timeout."
        assert str(invalid_timeout) not in str(exc_info.value)
    for invalid_namespace in ("", "bad namespace", "x" * 129, "a/b"):
        with pytest.raises(FakeConnectorBarrierError):
            validate_barrier_namespace(invalid_namespace)
    for invalid_url in (
        "",
        "http://127.0.0.1:6379/15",
        "redis://127.0.0.1:6379",
        "redis://127.0.0.1:6379/abc",
    ):
        with pytest.raises(FakeConnectorBarrierError):
            validate_barrier_redis_url(invalid_url)


# ---------------------------------------------------------------------------
# Failure/retry-after/partial mode contracts
# ---------------------------------------------------------------------------


def test_mode_c_uses_production_connector_error_without_retry_after():
    with pytest.raises(ConnectorError) as exc_info:
        FakeConnector().fetch_postings(_config("wp4-c-failure"))
    assert type(exc_info.value) is ConnectorError
    assert str(exc_info.value) == "Synthetic provider failure."
    assert not hasattr(exc_info.value, "retry_after")


def test_mode_d_uses_production_retry_after_parser_and_exception_contract():
    expected_parsed = FakeConnector()._parse_retry_after_value(
        str(VALID_RETRY_AFTER_SECONDS)
    )
    assert expected_parsed is not None
    assert expected_parsed.delay_seconds == float(VALID_RETRY_AFTER_SECONDS)
    assert expected_parsed.not_before_at is None

    with pytest.raises(ConnectorRateLimitError) as exc_info:
        FakeConnector().fetch_postings(_config("wp4-d-rate-limit"))
    error = exc_info.value
    assert error.retry_after == float(VALID_RETRY_AFTER_SECONDS)
    assert error.retry_after_at is None
    assert str(error) == (
        "Provider rate limit requires deferring this connector attempt."
    )
    assert "wp4-d-rate-limit" not in str(error)


def test_mode_e_uses_production_invalid_retry_after_fallback():
    assert FakeConnector()._parse_retry_after_value(
        INVALID_RETRY_AFTER_HEADER
    ) is None
    with pytest.raises(ConnectorRateLimitError) as exc_info:
        FakeConnector().fetch_postings(_config("wp4-e-invalid-retry"))
    error = exc_info.value
    assert error.retry_after is None
    assert error.retry_after_at is None
    assert str(error) == "Rate limit exceeded (HTTP 429) after max retries."
    assert "wp4-e-invalid-retry" not in str(error)


def test_mode_f_returns_valid_and_invalid_synthetic_postings():
    postings = FakeConnector().fetch_postings(_config("wp4-f-partial"))
    assert len(postings) == 2
    assert postings[0].title == "Fake Greenhouse Entry Level Role 1"
    assert postings[1].title == ""
    assert postings[1].raw_payload["scenario"] == SCENARIO_PARTIAL


def test_mode_f_greenhouse_identity_uses_actual_board_and_is_deterministic():
    board_identifier = "wp4-f-greenhouse-board"
    config = _config(
        board_identifier,
        provider="greenhouse",
        region="eu",
    )
    postings = FakeConnector().fetch_postings(config)
    repeated = FakeConnector().fetch_postings(config)
    expected = FakeConnector()._success_postings(
        config=config,
        provider="greenhouse",
        region="eu",
        board_identifier=board_identifier,
    )

    assert len(postings) == 2
    for posting in postings:
        assert posting.source_url == (
            "https://job-boards.greenhouse.io/"
            f"{board_identifier}/jobs/{posting.external_job_id}"
        )
    assert postings[1].external_job_id == expected[1].external_job_id
    assert postings[1].source_url == expected[1].source_url
    assert [p.external_job_id for p in postings] == [
        p.external_job_id for p in repeated
    ]
    assert postings[1].title == ""


@pytest.mark.parametrize(
    ("region", "expected_host"),
    [
        ("eu", "jobs.eu.lever.co"),
        ("global", "jobs.lever.co"),
    ],
)
def test_mode_f_lever_identity_uses_region_host_board_and_source_identity(
    region: str,
    expected_host: str,
):
    board_identifier = f"wp4-f-lever-{region}-board"
    config = _config(board_identifier, provider="lever", region=region)
    postings = FakeConnector().fetch_postings(config)
    repeated = FakeConnector().fetch_postings(config)
    expected = FakeConnector()._success_postings(
        config=config,
        provider="lever",
        region=region,
        board_identifier=board_identifier,
    )

    assert len(postings) == 2
    for posting in postings:
        assert posting.source_url == (
            f"https://{expected_host}/{board_identifier}/"
            f"{posting.external_job_id}"
        )
    assert postings[1].external_job_id == expected[1].external_job_id
    assert postings[1].source_url == expected[1].source_url
    assert [p.external_job_id for p in postings] == [
        p.external_job_id for p in repeated
    ]
    assert postings[1].title == ""


def test_mode_f_ashby_identity_uses_actual_board_and_source_identity():
    board_identifier = "wp4-f-ashby-board"
    config = _config(
        board_identifier,
        provider="ashby",
        region="global",
    )
    postings = FakeConnector().fetch_postings(config)
    repeated = FakeConnector().fetch_postings(config)
    expected = FakeConnector()._success_postings(
        config=config,
        provider="ashby",
        region="global",
        board_identifier=board_identifier,
    )

    assert len(postings) == 2
    for posting in postings:
        digest = posting.external_job_id.removeprefix("ashby-")
        assert posting.external_job_id.startswith("ashby-")
        assert posting.source_url == (
            f"https://jobs.ashbyhq.com/{board_identifier}/fake-job-{digest}"
        )
    assert postings[1].external_job_id == expected[1].external_job_id
    assert postings[1].source_url == expected[1].source_url
    assert [p.external_job_id for p in postings] == [
        p.external_job_id for p in repeated
    ]
    assert postings[1].title == ""


@pytest.mark.parametrize(
    "board_identifier",
    [
        "wp4-a-ok",
        "wp4-c-err",
        "wp4-d-429",
        "wp4-e-bad-429",
        "wp4-f-partial",
    ],
)
def test_no_fake_connector_mode_opens_a_network_socket(
    monkeypatch,
    board_identifier: str,
):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("FakeConnector attempted network access")

    import socket

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    connector = FakeConnector()
    if board_identifier.startswith("wp4-c"):
        with pytest.raises(ConnectorError):
            connector.fetch_postings(_config(board_identifier))
    elif board_identifier.startswith(("wp4-d", "wp4-e")):
        with pytest.raises(ConnectorRateLimitError):
            connector.fetch_postings(_config(board_identifier))
    else:
        postings = connector.fetch_postings(_config(board_identifier))
        assert len(postings) == 2


def test_mode_b_is_network_free_with_injected_isolated_barrier(
    monkeypatch,
):
    redis_client, _created_urls, _namespace = _configure_memory_barrier(
        monkeypatch,
        timeout="1",
    )
    board_identifier = "wp4-b-network-free"
    # Pre-release so the worker path completes synchronously without sockets.
    barrier = FakeConnectorBarrier(
        client=redis_client,
        namespace=_namespace,
        provider="greenhouse",
        board_identifier=board_identifier,
    )
    barrier.release()

    def forbidden(*_args, **_kwargs):
        raise AssertionError("FakeConnector attempted network access")

    import socket

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    postings = FakeConnector().fetch_postings(_config(board_identifier))
    assert len(postings) == DEFAULT_POSTING_COUNT
    assert redis_client.close_calls == 1
    barrier.cleanup()


# ---------------------------------------------------------------------------
# Production discovery lifecycle + schedule policy integration (SQLite)
# ---------------------------------------------------------------------------


def test_mode_c_provider_failure_uses_production_backoff(
    db_session,
    session_factory,
):
    source = _seed_source(db_session, board_identifier="wp4-c-provider")
    db_session.commit()
    result = _make_board(session_factory).discover_source(source.id)

    assert result.status == "failed"
    assert result.error == "ConnectorError"
    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.status == "failed"
    assert run.error_message == "ConnectorError"
    source_row = db_session.get(JobSource, source.id)
    assert source_row.schedule_failure_count == 1
    now = _as_utc(
        db_session.execute(select(func.current_timestamp())).scalar_one()
    )
    delay = (
        _as_utc(source_row.next_discovery_at) - now
    ).total_seconds()
    assert 9 <= delay <= 15


def test_mode_d_valid_retry_after_propagates_through_schedule_policy(
    db_session,
    session_factory,
):
    source = _seed_source(db_session, board_identifier="wp4-d-valid-retry")
    db_session.commit()
    result = _make_board(session_factory).discover_source(source.id)

    assert result.status == "failed"
    assert result.error == "ConnectorRateLimitError"
    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.error_message == "ConnectorRateLimitError"
    source_row = db_session.get(JobSource, source.id)
    assert source_row.schedule_failure_count == 1
    now = _as_utc(
        db_session.execute(select(func.current_timestamp())).scalar_one()
    )
    delay = (
        _as_utc(source_row.next_discovery_at) - now
    ).total_seconds()
    assert (
        VALID_RETRY_AFTER_SECONDS - 1
        <= delay
        <= VALID_RETRY_AFTER_SECONDS + 5
    )


def test_mode_e_invalid_retry_after_uses_exponential_fallback(
    db_session,
    session_factory,
):
    source = _seed_source(db_session, board_identifier="wp4-e-invalid-retry")
    db_session.commit()
    result = _make_board(session_factory).discover_source(source.id)

    assert result.status == "failed"
    assert result.error == "ConnectorRateLimitError"
    db_session.expire_all()
    source_row = db_session.get(JobSource, source.id)
    assert source_row.schedule_failure_count == 1
    now = _as_utc(
        db_session.execute(select(func.current_timestamp())).scalar_one()
    )
    delay = (
        _as_utc(source_row.next_discovery_at) - now
    ).total_seconds()
    assert 9 <= delay <= 15
    assert delay < VALID_RETRY_AFTER_SECONDS


def test_mode_f_partial_result_uses_production_partial_contract(
    db_session,
    session_factory,
):
    source = _seed_source(db_session, board_identifier="wp4-f-partial")
    source.schedule_failure_count = 2
    db_session.commit()
    result = _make_board(session_factory).discover_source(source.id)

    assert result.status == "partial"
    assert result.error == "PostingProcessingError"
    assert result.fetched == 2
    assert result.inserted == 1
    assert result.failed == 1
    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.status == "partial"
    assert run.error_message == "PostingProcessingError"
    source_row = db_session.get(JobSource, source.id)
    assert source_row.failure_count == 0
    assert source_row.schedule_failure_count == 0
    now = _as_utc(
        db_session.execute(select(func.current_timestamp())).scalar_one()
    )
    delay = (
        _as_utc(source_row.next_discovery_at) - now
    ).total_seconds()
    assert 599 <= delay <= 605
    posting_count = db_session.execute(
        select(func.count())
        .select_from(JobSourcePosting)
        .where(JobSourcePosting.source_id == source.id)
    ).scalar_one()
    assert posting_count == 1


def test_different_sources_use_different_modes_in_same_run(
    db_session,
    session_factory,
):
    success_source = _seed_source(db_session, board_identifier="wp4-a-mixed")
    failure_source = _seed_source(db_session, board_identifier="wp4-c-mixed")
    partial_source = _seed_source(db_session, board_identifier="wp4-f-mixed")
    db_session.commit()

    summary = _make_board(session_factory).discover_active_sources()

    by_board = {
        result.board_identifier: result for result in summary.results
    }
    assert by_board[success_source.board_identifier].status == "completed"
    assert by_board[failure_source.board_identifier].status == "failed"
    assert by_board[failure_source.board_identifier].error == "ConnectorError"
    assert by_board[partial_source.board_identifier].status == "partial"
    assert (
        by_board[partial_source.board_identifier].error
        == "PostingProcessingError"
    )
    assert summary.sources_processed == 3
    # Existing production summary semantics count completed + partial as
    # succeeded and failed as failed.
    assert summary.sources_succeeded == 2
    assert summary.sources_failed == 1
    db_session.expire_all()
    for source in (success_source, failure_source, partial_source):
        lease = db_session.get(SourceExecutionLease, source.id)
        assert lease is None or (
            lease.worker_id is None and lease.lease_token is None
        )


# ---------------------------------------------------------------------------
# U0 harness safety helper tests
# ---------------------------------------------------------------------------


def test_worker_env_scrubs_and_protects_isolated_barrier_configuration(
    monkeypatch,
):
    config = IntegrationTestConfig(
        database_url="postgresql://test:test@127.0.0.1:5432/jobsprint_test",
        redis_url=_TEST_REDIS_URL,
        queue_base="discovery.dispatch.wp4test",
    )
    queue_name = config.make_queue_name()
    monkeypatch.setenv("JOBSPRINT_TEST_REDIS_URL", "redis://prod.example:6379/0")
    monkeypatch.setenv(BARRIER_NAMESPACE_ENV, "ambient-namespace")
    monkeypatch.setenv(BLOCK_TIMEOUT_ENV, "999")

    env = config.build_worker_env(
        queue_name,
        extra={
            "WP4_FAKE_CONNECTOR_BARRIER_NAMESPACE": "explicit-namespace",
            "JOBSPRINT_TEST_REDIS_URL": "redis://evil.example:6379/0",
            "DATABASE_URL": "postgresql://evil.example:5432/jobsprint_db",
            "REDIS_URL": "redis://evil.example:6379/0",
        },
    )

    assert env["JOBSPRINT_TEST_REDIS_URL"] == _TEST_REDIS_URL
    assert env["DATABASE_URL"] == config.database_url
    assert env["REDIS_URL"] == _TEST_REDIS_URL
    assert env["CELERY_BROKER_URL"] == _TEST_REDIS_URL
    assert env["CELERY_DISCOVERY_QUEUE"] == queue_name
    assert env["WP4_FAKE_CONNECTOR_BARRIER_NAMESPACE"] == "explicit-namespace"
    assert BLOCK_TIMEOUT_ENV not in env


def test_barrier_key_is_scoped_to_namespace_provider_and_board():
    from tests.integration.fake_connector_barrier import barrier_key

    key_one = barrier_key("namespace1", "greenhouse", "wp4-b-one")
    key_two = barrier_key("namespace2", "greenhouse", "wp4-b-one")
    key_three = barrier_key("namespace1", "lever", "wp4-b-one")
    key_four = barrier_key("namespace1", "greenhouse", "wp4-b-two")
    digest = hashlib.sha256(b"greenhouse:wp4-b-one").hexdigest()
    assert key_one == (
        f"jobsprint:wp4:fake-connector:barrier:namespace1:{digest}"
    )
    assert len({key_one, key_two, key_three, key_four}) == 4
