"""Phase 2.5.4 - bounded lease-heartbeat controller for board discovery.

The controller owns one daemon thread per acquired source lease. It exists for
the duration of the connector fetch and posting-persistence loop, renewing the
lease periodically. Its critical concurrency guarantees are:

- Renewal admission and ``stop()`` share one ``threading.Lock`` as their
  linearization point. Once ``stop()`` wins that lock, no renewal can be
  admitted. A renewal admitted before stop may run to completion.
- The lock is never held during database/network work, waits, joins, or calling
  ``lease_service.renew()``.
- Posting admission is closed as soon as any terminal state is recorded
  (confirmed lease loss, heartbeat failure, or stop). A posting admitted before
  the terminal state may finish.
- A confirmed ``lease_lost`` outcome is recorded as
  ``TerminalFailureReason.LEASE_LOST``. A raised exception or any unexpected
  outcome is recorded as ``TerminalFailureReason.HEARTBEAT_FAILED``.
- Any unexpected thread exit closes posting admission as ``HeartbeatFailed``.
"""

from __future__ import annotations

import threading
from typing import Optional

from app.services.source_execution_lease_service import (
    LeaseGrant,
    SourceExecutionLeaseService,
    TerminalFailureReason,
)


class SourceLeaseHeartbeat:
    """Bounded renewal loop plus posting-admission gate for one lease grant."""

    def __init__(
        self,
        lease_service: SourceExecutionLeaseService,
        grant: LeaseGrant,
        *,
        interval_seconds: float,
        join_timeout_seconds: float,
        thread_name: Optional[str] = None,
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive.")
        if join_timeout_seconds <= 0:
            raise ValueError("join_timeout_seconds must be positive.")

        self._lease_service = lease_service
        self._grant = grant
        self._interval_seconds = float(interval_seconds)
        self._join_timeout_seconds = float(join_timeout_seconds)
        self._thread_name = (
            thread_name
            if thread_name is not None
            else f"jobsprint-lease-heartbeat-{grant.source_id}"
        )

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._start_attempted = False
        self._stop_requested = False
        self._accepting = False
        self._terminal_reason: Optional[TerminalFailureReason] = None

    # -- read-only state ---------------------------------------------------

    @property
    def interval_seconds(self) -> float:
        return self._interval_seconds

    @property
    def join_timeout_seconds(self) -> float:
        return self._join_timeout_seconds

    @property
    def terminal_reason(self) -> Optional[TerminalFailureReason]:
        with self._lock:
            return self._terminal_reason

    def is_alive(self) -> bool:
        thread = self._thread
        return thread is not None and thread.is_alive()

    # -- lifecycle ---------------------------------------------------------

    def start(self) -> bool:
        """Start the heartbeat thread.

        Returns ``True`` only when the thread was started successfully. A
        thread-start failure records ``HeartbeatFailed`` and returns ``False``;
        the caller must not fetch and no live heartbeat thread remains.
        """
        with self._lock:
            if self._start_attempted:
                raise RuntimeError("SourceLeaseHeartbeat has already been started.")
            self._start_attempted = True
            if self._stop_requested:
                self._accepting = False
                self._terminal_reason = TerminalFailureReason.HEARTBEAT_FAILED
            else:
                self._accepting = True
            thread = threading.Thread(
                target=self._run,
                name=self._thread_name,
                daemon=True,
            )
            self._thread = thread

        try:
            thread.start()
        except Exception:
            self._record_terminal(TerminalFailureReason.HEARTBEAT_FAILED)
            return False
        return True

    def try_admit_posting(self) -> bool:
        """Return True only while this heartbeat is live and non-terminal."""
        with self._lock:
            return (
                self._accepting
                and not self._stop_requested
                and self._terminal_reason is None
            )

    def stop(self) -> None:
        """Linearize a stop against renewal admission and wake the waiter.

        Idempotent. Does not join and never holds the lock while waiting for
        database/network work.
        """
        with self._lock:
            self._stop_requested = True
            self._accepting = False
            self._stop_event.set()

    def stop_and_join(self) -> bool:
        """Stop admission, join up to the configured deadline, return alive."""
        self.stop()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=self._join_timeout_seconds)
        return self.is_alive()

    # -- background loop ---------------------------------------------------

    def _admit_renewal_locked(self) -> bool:
        return (
            self._accepting
            and not self._stop_requested
            and self._terminal_reason is None
        )

    def _record_terminal(self, reason: TerminalFailureReason) -> None:
        with self._lock:
            if self._terminal_reason is None:
                self._terminal_reason = reason
            self._accepting = False
            self._stop_event.set()

    def _run(self) -> None:
        try:
            self._renew_loop()
        except BaseException:
            self._record_terminal(TerminalFailureReason.HEARTBEAT_FAILED)
        finally:
            with self._lock:
                if self._terminal_reason is None and not self._stop_requested:
                    self._terminal_reason = TerminalFailureReason.HEARTBEAT_FAILED
                self._accepting = False

    def _renew_loop(self) -> None:
        while True:
            if self._stop_event.wait(timeout=self._interval_seconds):
                return

            # Linearization point: renewal is admitted here under the lock.
            # The lock is released before any database/network work.
            with self._lock:
                if not self._admit_renewal_locked():
                    return

            try:
                outcome = self._lease_service.renew(self._grant)
            except BaseException:
                self._record_terminal(TerminalFailureReason.HEARTBEAT_FAILED)
                return

            if outcome.status == "lease_lost":
                self._record_terminal(TerminalFailureReason.LEASE_LOST)
                return
            if outcome.status != "renewed":
                self._record_terminal(TerminalFailureReason.HEARTBEAT_FAILED)
                return
