"""Phase 2.5.4 - deterministic SourceLeaseHeartbeat controller tests."""

from __future__ import annotations

from datetime import datetime, timezone
import threading
import time
import uuid

import pytest

from app.services.source_execution_lease_service import (
    LeaseGrant,
    RenewOutcome,
    TerminalFailureReason,
)
from app.services.source_lease_heartbeat import SourceLeaseHeartbeat


def _grant() -> LeaseGrant:
    return LeaseGrant(
        source_id=uuid.uuid4(),
        worker_id="worker-1",
        lease_token="secret-lease-token",
        fencing_version=1,
        lease_expires_at=datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc),
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="acme",
        company_name="Acme Corp",
    )


class _FakeLeaseService:
    def __init__(self, renew_fn=None):
        self._renew_fn = renew_fn
        self.calls = 0
        self.entered = threading.Event()

    def renew(self, grant):
        self.calls += 1
        self.entered.set()
        if self._renew_fn is not None:
            return self._renew_fn(grant)
        return RenewOutcome(status="renewed", grant=grant)


def _wait_until(predicate, timeout=2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


def _make(fake, *, interval=60.0, join_timeout=0.5, name=None):
    return SourceLeaseHeartbeat(
        fake,
        _grant(),
        interval_seconds=interval,
        join_timeout_seconds=join_timeout,
        thread_name=name,
    )


def test_hb01_renews_each_interval():
    second_renew = threading.Event()

    def renew(grant):
        if fake.calls >= 2:
            second_renew.set()
        return RenewOutcome(status="renewed", grant=grant)

    fake = _FakeLeaseService(renew)
    hb = _make(fake, interval=0.01)
    try:
        assert hb.start() is True
        assert second_renew.wait(timeout=2.0)
        assert fake.calls >= 2
    finally:
        assert hb.stop_and_join() is False


def test_hb02_stop_prevents_new_renewal_but_admitted_renewal_finishes():
    release_renew = threading.Event()

    def renew(grant):
        release_renew.wait(timeout=2.0)
        return RenewOutcome(status="renewed", grant=grant)

    fake = _FakeLeaseService(renew)
    hb = _make(fake, interval=0.01)
    try:
        assert hb.start() is True
        assert fake.entered.wait(timeout=2.0)
        hb.stop()
        assert hb.try_admit_posting() is False
        release_renew.set()
        assert hb.stop_and_join() is False
        time.sleep(0.03)
        assert fake.calls == 1
    finally:
        release_renew.set()
        hb.stop()


def test_hb03_no_lock_held_during_renew():
    release_renew = threading.Event()
    entered = threading.Event()

    def renew(grant):
        entered.set()
        release_renew.wait(timeout=2.0)
        return RenewOutcome(status="renewed", grant=grant)

    fake = _FakeLeaseService(renew)
    hb = _make(fake, interval=0.01)
    try:
        assert hb.start() is True
        assert entered.wait(timeout=2.0)
        started = time.monotonic()
        hb.stop()  # Must acquire the admission lock and return promptly.
        elapsed = time.monotonic() - started
        assert elapsed < 0.5
    finally:
        release_renew.set()
        hb.stop()
        assert hb.stop_and_join() is False


def test_hb04_stop_and_join_returns_promptly_while_waiting_between_renewals():
    fake = _FakeLeaseService()
    hb = _make(fake, interval=60.0, join_timeout=0.2)
    assert hb.start() is True
    started = time.monotonic()
    alive = hb.stop_and_join()
    elapsed = time.monotonic() - started
    assert alive is False
    assert elapsed < 1.0
    assert fake.calls == 0


def test_hb05_bounded_join_times_out_while_renew_is_blocked():
    release_renew = threading.Event()

    def renew(grant):
        release_renew.wait(timeout=2.0)
        return RenewOutcome(status="renewed", grant=grant)

    fake = _FakeLeaseService(renew)
    hb = _make(fake, interval=0.01, join_timeout=0.1)
    try:
        assert hb.start() is True
        assert fake.entered.wait(timeout=2.0)
        started = time.monotonic()
        alive = hb.stop_and_join()
        elapsed = time.monotonic() - started
        assert alive is True
        assert elapsed >= 0.05
        assert elapsed < 1.0
    finally:
        release_renew.set()
        assert _wait_until(lambda: not hb.is_alive())


def test_hb06_confirmed_lease_lost_records_lease_lost_and_closes_admission():
    fake = _FakeLeaseService(
        lambda grant: RenewOutcome(status="lease_lost")
    )
    hb = _make(fake, interval=0.01)
    try:
        assert hb.start() is True
        assert _wait_until(
            lambda: hb.terminal_reason is TerminalFailureReason.LEASE_LOST
        )
        assert hb.try_admit_posting() is False
    finally:
        assert hb.stop_and_join() is False


def test_hb07_renew_exception_records_heartbeat_failed_not_lease_lost():
    def renew(_grant):
        raise RuntimeError("transient database failure")

    fake = _FakeLeaseService(renew)
    hb = _make(fake, interval=0.01)
    try:
        assert hb.start() is True
        assert _wait_until(
            lambda: hb.terminal_reason is TerminalFailureReason.HEARTBEAT_FAILED
        )
        assert hb.terminal_reason is not TerminalFailureReason.LEASE_LOST
        assert hb.try_admit_posting() is False
    finally:
        assert hb.stop_and_join() is False


def test_hb08_posting_admission_gate_closes_on_stop_and_terminal():
    hb = _make(_FakeLeaseService(), interval=60.0)
    assert hb.try_admit_posting() is False  # Not started yet.
    assert hb.start() is True
    assert hb.try_admit_posting() is True
    hb.stop()
    assert hb.try_admit_posting() is False
    assert hb.stop_and_join() is False


def test_hb09_stop_after_terminal_retains_terminal_reason():
    fake = _FakeLeaseService(
        lambda grant: RenewOutcome(status="lease_lost")
    )
    hb = _make(fake, interval=0.01)
    try:
        assert hb.start() is True
        assert _wait_until(
            lambda: hb.terminal_reason is TerminalFailureReason.LEASE_LOST
        )
    finally:
        hb.stop()
    assert hb.terminal_reason is TerminalFailureReason.LEASE_LOST
    assert hb.stop_and_join() is False


def test_hb10_stop_and_join_are_idempotent():
    hb = _make(_FakeLeaseService(), interval=60.0)
    assert hb.start() is True
    hb.stop()
    hb.stop()
    assert hb.stop_and_join() is False
    assert hb.stop_and_join() is False


def test_hb11_thread_start_failure_records_heartbeat_failed(monkeypatch):
    def failing_start(self):
        raise RuntimeError("cannot start thread")

    monkeypatch.setattr(threading.Thread, "start", failing_start)
    hb = _make(_FakeLeaseService(), interval=60.0)
    assert hb.start() is False
    assert hb.terminal_reason is TerminalFailureReason.HEARTBEAT_FAILED
    assert hb.try_admit_posting() is False
    assert hb.is_alive() is False
    assert hb.stop_and_join() is False


def test_hb12_bounded_join_uses_configured_deadline_and_metadata():
    hb = _make(_FakeLeaseService(), interval=60.0, join_timeout=0.25)
    assert hb.interval_seconds == 60.0
    assert hb.join_timeout_seconds == 0.25
    assert hb.start() is True
    started = time.monotonic()
    assert hb.stop_and_join() is False
    assert time.monotonic() - started < 1.0


def test_hb13_single_named_daemon_thread_per_started_heartbeat():
    name = f"jobsprint-lease-heartbeat-test-{uuid.uuid4().hex}"
    hb = _make(_FakeLeaseService(), interval=60.0, name=name)
    assert hb.start() is True
    try:
        matching = [t for t in threading.enumerate() if t.name == name]
        assert len(matching) == 1
        assert matching[0].daemon is True
        assert matching[0].is_alive() is True
    finally:
        assert hb.stop_and_join() is False
    assert not any(t.name == name and t.is_alive() for t in threading.enumerate())


def test_hb14_stress_no_posting_admission_after_stop():
    fake = _FakeLeaseService()
    hb = _make(fake, interval=0.001, join_timeout=0.5)
    try:
        assert hb.start() is True
        time.sleep(0.02)
        hb.stop()
        for _ in range(100):
            assert hb.try_admit_posting() is False
    finally:
        hb.stop()
        assert hb.stop_and_join() is False


def test_hb15_base_exception_in_renew_closes_admission_as_heartbeat_failed():
    def renew(_grant):
        raise KeyboardInterrupt()

    fake = _FakeLeaseService(renew)
    hb = _make(fake, interval=0.01)
    try:
        assert hb.start() is True
        assert _wait_until(
            lambda: hb.terminal_reason is TerminalFailureReason.HEARTBEAT_FAILED
        )
        assert hb.try_admit_posting() is False
    finally:
        assert hb.stop_and_join() is False


def test_hb16_no_renewal_is_admitted_after_stop_during_wait():
    fake = _FakeLeaseService()
    hb = _make(fake, interval=0.05)
    assert hb.start() is True
    hb.stop()
    time.sleep(0.12)
    assert fake.calls == 0
    assert hb.stop_and_join() is False


def test_hb17_unexpected_thread_exit_closes_admission(monkeypatch):
    hb = _make(_FakeLeaseService(), interval=60.0)
    monkeypatch.setattr(hb, "_renew_loop", lambda: None)
    assert hb.start() is True
    assert _wait_until(
        lambda: hb.terminal_reason is TerminalFailureReason.HEARTBEAT_FAILED
    )
    assert hb.try_admit_posting() is False
    assert hb.stop_and_join() is False
