"""Deterministic cross-process barrier primitives for the test fake connector.

This module is test-only (it lives under ``tests/integration`` and imports only
the standard library).  It provides a small, bounded, Redis-backed state
machine used by ``FakeConnector`` mode B:

    (absent) --worker--> entered --test release--> release_requested
                                  --worker--> released
                                  --timeout--> timed_out

The state key is scoped by an explicit test namespace and a deterministic hash
of ``(provider, board_identifier)``.  No global scenario state is used and the
helper never flushes or scans the Redis database.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import logging
import math
import re
import time
from typing import Any, Callable, Optional
import urllib.parse


BARRIER_NAMESPACE_ENV = "WP4_FAKE_CONNECTOR_BARRIER_NAMESPACE"
BLOCK_TIMEOUT_ENV = "WP4_FAKE_CONNECTOR_BLOCK_TIMEOUT_SECONDS"
TEST_REDIS_URL_ENV = "JOBSPRINT_TEST_REDIS_URL"

DEFAULT_BLOCK_TIMEOUT_SECONDS = 30.0
MAX_BLOCK_TIMEOUT_SECONDS = 300.0
DEFAULT_POLL_INTERVAL_SECONDS = 0.05
DEFAULT_BARRIER_TTL_SECONDS = 60

BARRIER_KEY_PREFIX = "jobsprint:wp4:fake-connector:barrier"

STATE_ENTERED = "entered"
STATE_RELEASE_REQUESTED = "release_requested"
STATE_RELEASED = "released"
STATE_TIMED_OUT = "timed_out"
_TERMINAL_STATES = frozenset({STATE_RELEASED, STATE_TIMED_OUT})

# Atomic Redis Lua transitions.  Each script is the single source of truth for
# its state edge so a controller release can never overwrite a worker timeout
# (or vice versa).  ARGV[1] is always the bounded state TTL in seconds.
RELEASE_TRANSITION_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if not current then
    redis.call('SET', KEYS[1], 'release_requested', 'EX', ARGV[1])
    return 'release_requested'
end
if current == 'entered' then
    redis.call('SET', KEYS[1], 'release_requested', 'EX', ARGV[1])
    return 'release_requested'
end
return current
"""

TIMEOUT_TRANSITION_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if current == 'entered' then
    redis.call('SET', KEYS[1], 'timed_out', 'EX', ARGV[1])
    return 'timed_out'
end
if not current then
    return ''
end
return current
"""

RELEASE_ACK_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if current == 'timed_out' then
    return 'timed_out'
end
if current == 'release_requested' or current == 'released' then
    redis.call('SET', KEYS[1], 'released', 'EX', ARGV[1])
    return 'released'
end
if not current then
    return ''
end
return current
"""

ENTERED_MARKER = "WP4_FAKE_CONNECTOR_BLOCK_ENTERED"
RELEASED_MARKER = "WP4_FAKE_CONNECTOR_BLOCK_RELEASED"
TIMEOUT_MARKER = "WP4_FAKE_CONNECTOR_BLOCK_TIMEOUT"

_NAMESPACE_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
_BOARD_TOKEN_RE = re.compile(r"^[a-zA-Z0-9_-]+$")


class FakeConnectorBarrierError(RuntimeError):
    """Sanitized, fixed-message barrier protocol/configuration failure."""


class FakeConnectorBarrierTimeout(FakeConnectorBarrierError):
    """The worker waited longer than its configured finite barrier timeout."""


def validate_barrier_namespace(namespace: Any) -> str:
    if not isinstance(namespace, str):
        raise FakeConnectorBarrierError("Invalid fake connector barrier namespace.")
    cleaned = namespace.strip()
    if not _NAMESPACE_RE.fullmatch(cleaned):
        raise FakeConnectorBarrierError("Invalid fake connector barrier namespace.")
    return cleaned


def parse_block_timeout(raw_value: Any) -> float:
    """Parse the finite Mode B timeout; invalid values fail closed."""
    if raw_value is None or (isinstance(raw_value, str) and not raw_value.strip()):
        return DEFAULT_BLOCK_TIMEOUT_SECONDS
    if isinstance(raw_value, bool):
        raise FakeConnectorBarrierError("Invalid fake connector block timeout.")
    try:
        timeout = float(str(raw_value).strip())
    except (TypeError, ValueError):
        raise FakeConnectorBarrierError(
            "Invalid fake connector block timeout."
        ) from None
    if (
        not math.isfinite(timeout)
        or timeout <= 0
        or timeout > MAX_BLOCK_TIMEOUT_SECONDS
    ):
        raise FakeConnectorBarrierError("Invalid fake connector block timeout.")
    return timeout


def validate_barrier_redis_url(raw_url: Any) -> str:
    """Require an explicit isolated test Redis URL with a numeric DB index."""
    if not isinstance(raw_url, str) or not raw_url.strip():
        raise FakeConnectorBarrierError(
            "Fake connector blocking barrier requires an isolated test Redis URL."
        )
    url = raw_url.strip()
    try:
        parts = urllib.parse.urlsplit(url)
        if (parts.scheme or "").strip().lower() not in {"redis", "rediss"}:
            raise ValueError("scheme")
        if not (parts.hostname or "").strip():
            raise ValueError("hostname")
        # Accessing .port validates the numeric port when present.
        _ = parts.port
    except (TypeError, ValueError):
        raise FakeConnectorBarrierError(
            "Fake connector blocking barrier requires an isolated test Redis URL."
        ) from None
    path = (parts.path or "").lstrip("/")
    if not path or not path.isdigit():
        raise FakeConnectorBarrierError(
            "Fake connector blocking barrier requires an isolated test Redis URL "
            "with an explicit numeric DB index."
        )
    return url


def _validate_provider_and_board(provider: Any, board_identifier: Any) -> tuple[str, str]:
    normalized_provider = (provider or "").strip().lower() if isinstance(provider, str) else ""
    board = board_identifier.strip() if isinstance(board_identifier, str) else ""
    if not normalized_provider or not board or not _BOARD_TOKEN_RE.fullmatch(board):
        raise FakeConnectorBarrierError("Invalid fake connector barrier scope.")
    return normalized_provider, board


def barrier_key(namespace: str, provider: str, board_identifier: str) -> str:
    cleaned_namespace = validate_barrier_namespace(namespace)
    normalized_provider, board = _validate_provider_and_board(
        provider, board_identifier
    )
    digest = hashlib.sha256(
        f"{normalized_provider}:{board}".encode("utf-8")
    ).hexdigest()
    return f"{BARRIER_KEY_PREFIX}:{cleaned_namespace}:{digest}"


@dataclass
class BarrierPollResult:
    state: str
    entered: bool
    deadline_seconds: float


def _bounded_poll(
    predicate: Callable[[], Any],
    *,
    timeout: float,
    interval: float,
) -> Any:
    if timeout <= 0 or interval <= 0:
        raise ValueError("Barrier poll timeout and interval must be positive.")
    deadline = time.monotonic() + float(timeout)
    while True:
        result = predicate()
        if result:
            return result
        now = time.monotonic()
        if now >= deadline:
            raise TimeoutError("Barrier condition was not observed before timeout.")
        time.sleep(min(interval, max(0.0, deadline - now)))


def _eval_transition(
    client: Any,
    script: str,
    key: str,
    ttl_seconds: int,
) -> Optional[str]:
    result = client.eval(script, 1, key, int(ttl_seconds))
    if isinstance(result, bytes):
        result = result.decode("utf-8")
    if result in (None, ""):
        return None
    return str(result)


def _release_transition(
    client: Any, key: str, ttl_seconds: int
) -> Optional[str]:
    return _eval_transition(
        client, RELEASE_TRANSITION_SCRIPT, key, ttl_seconds
    )


def _timeout_transition(
    client: Any, key: str, ttl_seconds: int
) -> Optional[str]:
    return _eval_transition(
        client, TIMEOUT_TRANSITION_SCRIPT, key, ttl_seconds
    )


def _release_ack_transition(
    client: Any, key: str, ttl_seconds: int
) -> Optional[str]:
    return _eval_transition(client, RELEASE_ACK_SCRIPT, key, ttl_seconds)


class FakeConnectorBarrier:
    """Test-process controller for one source's Mode B Redis barrier state."""

    def __init__(
        self,
        *,
        client: Any,
        namespace: str,
        provider: str,
        board_identifier: str,
        state_ttl_seconds: int = DEFAULT_BARRIER_TTL_SECONDS,
    ) -> None:
        if not isinstance(state_ttl_seconds, int) or isinstance(
            state_ttl_seconds, bool
        ) or state_ttl_seconds <= 0:
            raise ValueError("state_ttl_seconds must be a positive integer.")
        self.client = client
        self.namespace = validate_barrier_namespace(namespace)
        self.provider, self.board_identifier = _validate_provider_and_board(
            provider, board_identifier
        )
        self.key = barrier_key(
            self.namespace, self.provider, self.board_identifier
        )
        self.state_ttl_seconds = state_ttl_seconds

    def state(self) -> Optional[str]:
        value = self.client.get(self.key)
        if value is None:
            return None
        return str(value)

    def wait_entered(
        self,
        *,
        timeout: float = 5.0,
        interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
    ) -> str:
        try:
            return _bounded_poll(
                lambda: (
                    STATE_ENTERED
                    if self.state() == STATE_ENTERED
                    else None
                ),
                timeout=timeout,
                interval=interval,
            )
        except TimeoutError as exc:
            raise TimeoutError(
                "Worker did not enter fake connector blocking barrier in time; "
                f"observed_state={self.state()!r}"
            ) from exc

    def release(self) -> None:
        # Atomic: absent -> pre-release, entered -> release_requested; all
        # other states (including terminal released/timed_out) are preserved.
        _release_transition(
            self.client, self.key, self.state_ttl_seconds
        )

    def wait_released(
        self,
        *,
        timeout: float = 5.0,
        interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
    ) -> str:
        try:
            return _bounded_poll(
                lambda: (
                    STATE_RELEASED
                    if self.state() == STATE_RELEASED
                    else None
                ),
                timeout=timeout,
                interval=interval,
            )
        except TimeoutError as exc:
            raise TimeoutError(
                "Worker did not acknowledge fake connector barrier release in "
                f"time; observed_state={self.state()!r}"
            ) from exc

    def cleanup(
        self,
        *,
        timeout: float = 2.0,
        interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
    ) -> None:
        """Request release atomically and delete only acknowledged/terminal state.

        Cleanup is bounded even when the worker never entered or never
        acknowledges.  An absent key receives an atomic pre-release marker, an
        entered worker is atomically released, and an unacknowledged release
        marker is preserved with its bounded TTL so a late worker cannot block.
        Only this barrier's single scoped key can be deleted.
        """
        state_after_request = _release_transition(
            self.client, self.key, self.state_ttl_seconds
        )
        if state_after_request == STATE_RELEASE_REQUESTED:
            try:
                state_after_request = self.wait_released(
                    timeout=timeout, interval=interval
                )
            except TimeoutError:
                # Preserve the pending release marker with its TTL so a worker
                # arriving after cleanup still observes the release request.
                return
        if state_after_request in _TERMINAL_STATES:
            self.client.delete(self.key)


def wait_at_worker_barrier(
    client: Any,
    *,
    namespace: str,
    provider: str,
    board_identifier: str,
    timeout_seconds: float,
    poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
    state_ttl_seconds: Optional[int] = None,
    sleep_func: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
    log: Optional[logging.Logger] = None,
) -> BarrierPollResult:
    """Block a worker at the fake connector fetch boundary until released.

    Raises ``FakeConnectorBarrierTimeout`` after the configured finite timeout
    and records the terminal ``timed_out`` state with a bounded TTL.
    """
    validate_barrier_namespace(namespace)
    normalized_provider, board = _validate_provider_and_board(
        provider, board_identifier
    )
    if (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, (int, float))
        or not math.isfinite(float(timeout_seconds))
        or float(timeout_seconds) <= 0
        or float(timeout_seconds) > MAX_BLOCK_TIMEOUT_SECONDS
    ):
        raise FakeConnectorBarrierError("Invalid fake connector block timeout.")
    if (
        isinstance(poll_interval, bool)
        or not isinstance(poll_interval, (int, float))
        or not math.isfinite(float(poll_interval))
        or float(poll_interval) <= 0
    ):
        raise FakeConnectorBarrierError("Invalid fake connector barrier interval.")
    timeout = float(timeout_seconds)
    if state_ttl_seconds is None:
        ttl_seconds = max(1, int(math.ceil(timeout)) + 5)
    else:
        if not isinstance(state_ttl_seconds, int) or isinstance(
            state_ttl_seconds, bool
        ) or state_ttl_seconds <= 0:
            raise FakeConnectorBarrierError("Invalid fake connector barrier TTL.")
        ttl_seconds = state_ttl_seconds

    key = barrier_key(namespace, normalized_provider, board)

    def log_message(level: int, marker: str) -> None:
        if log is not None:
            log.log(level, marker)

    def finish_released() -> BarrierPollResult:
        state_after_ack = _release_ack_transition(
            client, key, ttl_seconds
        )
        if state_after_ack == STATE_TIMED_OUT:
            log_message(logging.WARNING, TIMEOUT_MARKER)
            raise FakeConnectorBarrierTimeout("FakeConnectorBlockingTimeout")
        if state_after_ack != STATE_RELEASED:
            raise FakeConnectorBarrierError(
                "Unexpected fake connector barrier state."
            )
        log_message(logging.INFO, RELEASED_MARKER)
        return BarrierPollResult(
            state=STATE_RELEASED,
            entered=entered_here,
            deadline_seconds=timeout,
        )

    entered_here = False
    current = client.get(key)
    if current is None:
        if client.set(key, STATE_ENTERED, nx=True, ex=ttl_seconds):
            current = STATE_ENTERED
            entered_here = True
            log_message(logging.INFO, ENTERED_MARKER)
        else:
            current = client.get(key)

    if current == STATE_RELEASED:
        log_message(logging.INFO, RELEASED_MARKER)
        return BarrierPollResult(
            state=STATE_RELEASED,
            entered=entered_here,
            deadline_seconds=timeout,
        )
    if current == STATE_RELEASE_REQUESTED:
        return finish_released()
    if current == STATE_TIMED_OUT:
        log_message(logging.WARNING, TIMEOUT_MARKER)
        raise FakeConnectorBarrierTimeout("FakeConnectorBlockingTimeout")
    if current != STATE_ENTERED:
        raise FakeConnectorBarrierError("Unexpected fake connector barrier state.")

    deadline = monotonic() + timeout
    while True:
        current = client.get(key)
        if current in (STATE_RELEASE_REQUESTED, STATE_RELEASED):
            return finish_released()
        if current == STATE_TIMED_OUT:
            log_message(logging.WARNING, TIMEOUT_MARKER)
            raise FakeConnectorBarrierTimeout("FakeConnectorBlockingTimeout")
        if current not in (STATE_ENTERED, None):
            raise FakeConnectorBarrierError(
                "Unexpected fake connector barrier state."
            )
        now = monotonic()
        if now >= deadline:
            # Atomic timeout transition.  If a release won the race, the
            # script leaves it intact and we acknowledge success; if timeout
            # wins, timed_out becomes terminal and a late release cannot
            # overwrite it.
            state_after_timeout = _timeout_transition(
                client, key, ttl_seconds
            )
            if state_after_timeout in (
                STATE_RELEASE_REQUESTED,
                STATE_RELEASED,
            ):
                return finish_released()
            if state_after_timeout == STATE_TIMED_OUT:
                log_message(logging.WARNING, TIMEOUT_MARKER)
                raise FakeConnectorBarrierTimeout(
                    "FakeConnectorBlockingTimeout"
                )
            raise FakeConnectorBarrierError(
                "Unexpected fake connector barrier state."
            )
        sleep_func(min(float(poll_interval), max(0.0, deadline - now)))


__all__ = [
    "BARRIER_NAMESPACE_ENV",
    "BARRIER_KEY_PREFIX",
    "BLOCK_TIMEOUT_ENV",
    "BarrierPollResult",
    "DEFAULT_BLOCK_TIMEOUT_SECONDS",
    "DEFAULT_BARRIER_TTL_SECONDS",
    "DEFAULT_POLL_INTERVAL_SECONDS",
    "ENTERED_MARKER",
    "FakeConnectorBarrier",
    "FakeConnectorBarrierError",
    "FakeConnectorBarrierTimeout",
    "MAX_BLOCK_TIMEOUT_SECONDS",
    "RELEASE_ACK_SCRIPT",
    "RELEASED_MARKER",
    "RELEASE_TRANSITION_SCRIPT",
    "STATE_ENTERED",
    "STATE_RELEASED",
    "STATE_RELEASE_REQUESTED",
    "STATE_TIMED_OUT",
    "TEST_REDIS_URL_ENV",
    "TIMEOUT_MARKER",
    "TIMEOUT_TRANSITION_SCRIPT",
    "barrier_key",
    "parse_block_timeout",
    "validate_barrier_namespace",
    "validate_barrier_redis_url",
    "wait_at_worker_barrier",
]
