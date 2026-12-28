"""Focused tests for the worker task wrapper and process-local context."""

from __future__ import annotations

import builtins
import inspect
import json
import logging
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import uuid

import pytest

import app.core.database as database_module
import app.services.discovery_worker_boundary as boundary_module
from app.services.discovery_worker_boundary import (
    DiscoveryExecutionSummary,
    DiscoveryWorkerBoundary,
    DiscoveryWorkerUnavailableError,
)
import app.worker.dispatch_publisher as publisher_module
import app.worker.process_context as process_context_module
from app.worker.discovery_tasks import execute_claimed_source


BACKEND_DIR = Path(__file__).resolve().parents[1]
SOURCE_ID = uuid.uuid4()
SOURCE_ID_STR = str(SOURCE_ID)
RUN_ID = uuid.uuid4()
DISPATCH_VERSION = 7
TOKEN = "secret-claim-token-wp1-0123456789abcdef"


def _run_backend_python(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", script],
        cwd=BACKEND_DIR,
        capture_output=True,
        text=True,
        timeout=30,
    )


@pytest.fixture(autouse=True)
def _clean_process_context():
    previous_hook = process_context_module.set_process_replacement_hook(None)
    process_context_module.reset_process_context()
    try:
        yield
    finally:
        process_context_module.reset_process_context()
        process_context_module.set_process_replacement_hook(previous_hook)


@pytest.fixture
def replacement_calls(monkeypatch):
    calls: list[str] = []
    monkeypatch.setattr(
        process_context_module,
        "request_process_replacement",
        lambda reason: calls.append(reason),
    )
    return calls


class _FakeBoundary:
    def __init__(
        self,
        *,
        summary=None,
        error=None,
        fail_closed=False,
        fail_closed_after=None,
    ):
        self.fail_closed = fail_closed
        self.summary = summary
        self.error = error
        self.fail_closed_after = fail_closed_after
        self.calls: list[tuple] = []

    def execute_dispatch(
        self,
        source_id,
        claim_token,
        dispatch_version,
        *,
        dispatch_service=None,
    ):
        self.calls.append(
            (source_id, claim_token, dispatch_version, dispatch_service)
        )
        if self.fail_closed_after is not None:
            self.fail_closed = self.fail_closed_after
        if self.error is not None:
            raise self.error
        return self.summary


def _summary(**overrides) -> DiscoveryExecutionSummary:
    values = dict(
        source_id=SOURCE_ID,
        run_id=RUN_ID,
        status="completed",
        fetched=5,
        inserted=2,
        updated=1,
        skipped=1,
        failed=0,
        error=None,
        cleanup_error=None,
    )
    values.update(overrides)
    return DiscoveryExecutionSummary(**values)


def _install_context(monkeypatch, boundary):
    service = object()
    context = process_context_module.ProcessContext(
        pid=os.getpid(),
        dispatch_service=service,
        boundary=boundary,
    )
    monkeypatch.setattr(
        process_context_module, "get_process_context", lambda: context
    )
    return context, service


class _RecordingEngine:
    def __init__(self, error=None):
        self.dispose_calls = 0
        self.error = error

    def dispose(self):
        self.dispose_calls += 1
        if self.error is not None:
            raise self.error


class _GateBoundary:
    def __init__(self, *, allowed=True, error=None):
        self.allowed = allowed
        self.error = error
        self.calls = 0

    def may_dispose_engine(self):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return self.allowed


def _install_shutdown_context(boundary, *, pid=None):
    resolved_pid = os.getpid() if pid is None else pid
    context = process_context_module.ProcessContext(
        pid=resolved_pid,
        dispatch_service=object(),
        boundary=boundary,
    )
    process_context_module._context = context
    process_context_module._context_pid = resolved_pid
    return context


# ---------------------------------------------------------------------------
# Task wrapper tests
# ---------------------------------------------------------------------------


def test_task_signature_and_registered_name():
    assert execute_claimed_source.name == "discovery.execute_claimed_source"
    assert list(inspect.signature(execute_claimed_source.run).parameters) == [
        "source_id",
        "claim_token",
        "dispatch_version",
    ]
    assert not getattr(execute_claimed_source, "autoretry_for", ())
    assert getattr(execute_claimed_source, "retry_policy", None) is None


@pytest.mark.parametrize(
    ("source_id", "claim_token", "dispatch_version"),
    [
        (None, TOKEN, 1),
        ("not-a-uuid", TOKEN, 1),
        ("", TOKEN, 1),
        (123, TOKEN, 1),
        (SOURCE_ID_STR, "", 1),
        (SOURCE_ID_STR, "   ", 1),
        (SOURCE_ID_STR, None, 1),
        (SOURCE_ID_STR, 123, 1),
        (SOURCE_ID_STR, TOKEN, 0),
        (SOURCE_ID_STR, TOKEN, -1),
        (SOURCE_ID_STR, TOKEN, True),
        (SOURCE_ID_STR, TOKEN, "1"),
        (SOURCE_ID_STR, TOKEN, 1.5),
        (SOURCE_ID_STR, TOKEN, None),
    ],
)
def test_task_rejects_invalid_payload_before_context_and_heavy_imports(
    monkeypatch,
    caplog,
    source_id,
    claim_token,
    dispatch_version,
):
    context_calls: list[bool] = []
    monkeypatch.setattr(
        process_context_module,
        "get_process_context",
        lambda: context_calls.append(True),
    )
    forbidden_modules = {
        "app.core.database",
        "app.models",
        "app.services.discovery_runtime",
        "app.services.source_dispatch_service",
        "app.services.discovery_worker_boundary",
    }
    real_import = builtins.__import__

    def guarded_import(name, *args, **kwargs):
        if name in forbidden_modules or any(
            name.startswith(module_name + ".")
            for module_name in forbidden_modules
        ):
            raise AssertionError(f"heavy import on invalid payload: {name}")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", guarded_import)
    caplog.set_level(logging.INFO)

    result = execute_claimed_source.run(
        source_id, claim_token, dispatch_version
    )

    assert result is None
    assert context_calls == []
    assert "DiscoveryDispatchInvalidPayload" in caplog.text
    assert TOKEN not in caplog.text


def test_task_delegates_exact_payload_and_returns_sanitized_summary(
    monkeypatch, replacement_calls, caplog
):
    boundary = _FakeBoundary(summary=_summary())
    context, service = _install_context(monkeypatch, boundary)
    caplog.set_level(logging.INFO)
    execute_claimed_source.push_request(
        args=(SOURCE_ID_STR, TOKEN, DISPATCH_VERSION),
        kwargs={},
        id="task-success-1",
        task=execute_claimed_source.name,
        retries=0,
        hostname="test@host",
    )
    try:
        result = execute_claimed_source.run(
            SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
        )
    finally:
        execute_claimed_source.pop_request()

    assert context.dispatch_service is service
    assert boundary.calls == [
        (SOURCE_ID_STR, TOKEN, DISPATCH_VERSION, service)
    ]
    assert result == {
        "source_id": SOURCE_ID_STR,
        "run_id": str(RUN_ID),
        "status": "completed",
        "fetched": 5,
        "inserted": 2,
        "updated": 1,
        "skipped": 1,
        "failed": 0,
        "error": None,
        "cleanup_error": None,
    }
    assert json.loads(json.dumps(result)) == result
    assert TOKEN not in repr(result)
    assert TOKEN not in caplog.text
    assert "Discovery dispatch summary" in caplog.text
    assert "status=completed" in caplog.text
    assert replacement_calls == []


def test_task_sanitizes_malformed_summary_and_hides_raw_text(
    monkeypatch, replacement_calls, caplog
):
    raw_error = "secret raw database detail " + TOKEN
    summary = SimpleNamespace(
        source_id="not-a-uuid",
        run_id="secret-run-id-value",
        status=["completed"],
        fetched=True,
        inserted=-1,
        updated="10",
        skipped=4,
        failed=None,
        error=f"{raw_error}; DispatchClaimLost; {raw_error}",
        cleanup_error=SimpleNamespace(text=raw_error),
    )
    boundary = _FakeBoundary(summary=summary)
    _install_context(monkeypatch, boundary)
    caplog.set_level(logging.INFO)

    result = execute_claimed_source.run(
        SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
    )

    assert result == {
        "source_id": SOURCE_ID_STR,
        "run_id": None,
        "status": "failed",
        "fetched": 0,
        "inserted": 0,
        "updated": 0,
        "skipped": 4,
        "failed": 0,
        "error": "DiscoveryError; DispatchClaimLost",
        "cleanup_error": "DiscoveryError",
    }
    assert TOKEN not in repr(result)
    assert "secret raw database detail" not in repr(result)
    assert "secret-run-id-value" not in repr(result)
    assert TOKEN not in caplog.text
    assert "secret raw database detail" not in caplog.text
    assert "secret-run-id-value" not in caplog.text
    assert replacement_calls == []


def test_task_ordinary_failure_logs_fixed_token_without_retry_or_replacement(
    monkeypatch, replacement_calls, caplog
):
    raw_error = "raw database failure " + TOKEN
    boundary = _FakeBoundary(error=RuntimeError(raw_error))
    _install_context(monkeypatch, boundary)

    def forbidden_retry(*args, **kwargs):
        raise AssertionError("task must never call retry()")

    monkeypatch.setattr(
        execute_claimed_source, "retry", forbidden_retry, raising=False
    )
    caplog.set_level(logging.INFO)

    result = execute_claimed_source.run(
        SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
    )

    assert result is None
    assert len(boundary.calls) == 1
    assert "DiscoveryDispatchFailed" in caplog.text
    assert TOKEN not in caplog.text
    assert "raw database failure" not in caplog.text
    assert replacement_calls == []


def test_task_replacement_when_boundary_already_fail_closed(
    monkeypatch, replacement_calls, caplog
):
    boundary = _FakeBoundary(summary=_summary(), fail_closed=True)
    _install_context(monkeypatch, boundary)
    caplog.set_level(logging.WARNING)

    result = execute_claimed_source.run(
        SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
    )

    assert result is None
    assert boundary.calls == []
    assert len(replacement_calls) == 1
    assert TOKEN not in caplog.text


def test_task_replacement_on_discovery_worker_unavailable_error(
    monkeypatch, replacement_calls, caplog
):
    raw_error = "worker unavailable secret " + TOKEN
    boundary = _FakeBoundary(
        error=DiscoveryWorkerUnavailableError(raw_error)
    )
    _install_context(monkeypatch, boundary)
    caplog.set_level(logging.INFO)

    result = execute_claimed_source.run(
        SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
    )

    assert result is None
    assert len(boundary.calls) == 1
    assert len(replacement_calls) == 1
    assert TOKEN not in caplog.text
    assert "worker unavailable secret" not in caplog.text


def test_task_replacement_when_failure_leaves_boundary_fail_closed(
    monkeypatch, replacement_calls, caplog
):
    raw_error = "poisoned boundary secret " + TOKEN
    boundary = _FakeBoundary(
        error=RuntimeError(raw_error),
        fail_closed_after=True,
    )
    _install_context(monkeypatch, boundary)
    caplog.set_level(logging.INFO)

    result = execute_claimed_source.run(
        SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
    )

    assert result is None
    assert len(boundary.calls) == 1
    assert len(replacement_calls) == 1
    assert TOKEN not in caplog.text
    assert "poisoned boundary secret" not in caplog.text


@pytest.mark.parametrize("fail_closed_after", [False, True])
def test_task_base_exception_propagates_and_replaces_only_when_fail_closed(
    monkeypatch, replacement_calls, caplog, fail_closed_after
):
    class _FatalSignal(BaseException):
        pass

    boundary = _FakeBoundary(
        error=_FatalSignal("fatal secret " + TOKEN),
        fail_closed_after=fail_closed_after,
    )
    _install_context(monkeypatch, boundary)
    caplog.set_level(logging.INFO)

    with pytest.raises(_FatalSignal):
        execute_claimed_source.run(
            SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
        )

    assert len(boundary.calls) == 1
    assert len(replacement_calls) == (1 if fail_closed_after else 0)
    assert TOKEN not in caplog.text
    assert "fatal secret" not in caplog.text


def test_task_replacement_after_normal_return_with_poisoned_boundary(
    monkeypatch, replacement_calls, caplog
):
    boundary = _FakeBoundary(
        summary=_summary(),
        fail_closed_after=True,
    )
    _install_context(monkeypatch, boundary)
    caplog.set_level(logging.INFO)

    result = execute_claimed_source.run(
        SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
    )

    assert result is not None
    assert result["status"] == "completed"
    assert TOKEN not in repr(result)
    assert len(replacement_calls) == 1
    assert TOKEN not in caplog.text


def test_task_replacement_unavailable_in_solo_logs_fixed_token(
    monkeypatch, caplog
):
    boundary = _FakeBoundary(summary=_summary(), fail_closed=True)
    _install_context(monkeypatch, boundary)
    monkeypatch.setattr(
        process_context_module, "_is_celery_prefork_child", lambda: False
    )
    caplog.set_level(logging.INFO)

    result = execute_claimed_source.run(
        SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
    )

    assert result is None
    assert boundary.calls == []
    assert "DiscoveryWorkerReplacementUnavailable" in caplog.text
    assert TOKEN not in caplog.text


def test_task_context_failure_logs_fixed_token_without_raw_exception(
    monkeypatch, replacement_calls, caplog
):
    raw_error = "context construction secret " + TOKEN

    def failing_context():
        raise RuntimeError(raw_error)

    monkeypatch.setattr(
        process_context_module, "get_process_context", failing_context
    )
    caplog.set_level(logging.INFO)

    result = execute_claimed_source.run(
        SOURCE_ID_STR, TOKEN, DISPATCH_VERSION
    )

    assert result is None
    assert "DiscoveryDispatchContextFailed" in caplog.text
    assert TOKEN not in caplog.text
    assert "context construction secret" not in caplog.text
    assert replacement_calls == []


# ---------------------------------------------------------------------------
# Process context tests
# ---------------------------------------------------------------------------


def test_importing_process_context_is_lazy_and_does_not_register_signals():
    script = (
        "import sys\n"
        "import app.worker.process_context as pc\n"
        "assert 'celery' not in sys.modules\n"
        "assert 'app.worker.signals' not in sys.modules\n"
        "assert 'app.worker.celery_app' not in sys.modules\n"
        "assert 'app.core.database' not in sys.modules\n"
        "assert 'app.services.discovery_runtime' not in sys.modules\n"
        "assert 'app.services.source_dispatch_service' not in sys.modules\n"
        "assert 'app.services.discovery_worker_boundary' not in sys.modules\n"
        "assert 'app.models' not in sys.modules\n"
        "assert pc._context is None\n"
        "print('ok')\n"
    )
    completed = _run_backend_python(script)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "ok"


def test_process_context_builds_one_lazy_service_and_boundary_per_pid(
    monkeypatch,
):
    service = object()
    factory_calls: list[bool] = []

    def fake_factory():
        factory_calls.append(True)
        return service

    monkeypatch.setattr(
        publisher_module, "build_source_dispatch_service", fake_factory
    )

    first = process_context_module.get_process_context()
    second = process_context_module.get_process_context()

    assert first is second
    assert factory_calls == [True]
    assert first.pid == os.getpid()
    assert first.dispatch_service is service
    assert isinstance(first.boundary, DiscoveryWorkerBoundary)
    assert first.boundary.has_runtime is False


def test_inherited_pid_context_is_invalidated_without_disposal(monkeypatch):
    class _InheritedBoundary:
        def may_dispose_engine(self):
            raise AssertionError(
                "inherited boundary must not be disposed or queried"
            )

    inherited = process_context_module.ProcessContext(
        pid=os.getpid() + 10000,
        dispatch_service=object(),
        boundary=_InheritedBoundary(),
    )
    process_context_module._context = inherited
    process_context_module._context_pid = inherited.pid
    new_context = process_context_module.ProcessContext(
        pid=os.getpid(),
        dispatch_service=object(),
        boundary=SimpleNamespace(),
    )
    build_pids: list[int] = []
    monkeypatch.setattr(
        process_context_module,
        "_build_context",
        lambda pid: build_pids.append(pid) or new_context,
    )

    result = process_context_module.get_process_context()

    assert result is new_context
    assert build_pids == [os.getpid()]
    assert process_context_module._context is new_context
    assert process_context_module._context_pid == os.getpid()


def test_reset_process_context_clears_cache_without_building_or_disposing():
    context = process_context_module.ProcessContext(
        pid=os.getpid(),
        dispatch_service=object(),
        boundary=SimpleNamespace(),
    )
    process_context_module._context = context
    process_context_module._context_pid = os.getpid()

    process_context_module.reset_process_context()

    assert process_context_module._context is None
    assert process_context_module._context_pid is None


def test_shutdown_without_context_skips_database_import():
    real_import = builtins.__import__

    def guarded_import(name, *args, **kwargs):
        if name == "app.core.database" or name.startswith(
            "app.core.database."
        ):
            raise AssertionError(
                "shutdown with no context must not import database"
            )
        return real_import(name, *args, **kwargs)

    original = builtins.__import__
    builtins.__import__ = guarded_import
    try:
        process_context_module.shutdown_process_context()
    finally:
        builtins.__import__ = original


def test_shutdown_gate_false_skips_engine_disposal(monkeypatch, caplog):
    engine = _RecordingEngine()
    boundary = _GateBoundary(allowed=False)
    _install_shutdown_context(boundary)
    monkeypatch.setattr(database_module, "engine", engine)
    caplog.set_level(logging.INFO)

    process_context_module.shutdown_process_context()

    assert boundary.calls == 1
    assert engine.dispose_calls == 0
    assert "DiscoveryWorkerShutdownGateClosed" in caplog.text
    assert "DiscoveryWorkerShutdownDisposed" not in caplog.text


def test_shutdown_runtime_absent_real_boundary_skips_disposal(
    monkeypatch, caplog
):
    engine = _RecordingEngine()
    boundary = DiscoveryWorkerBoundary(dispatch_service=object())
    _install_shutdown_context(boundary)
    monkeypatch.setattr(database_module, "engine", engine)
    caplog.set_level(logging.INFO)

    process_context_module.shutdown_process_context()

    assert boundary.has_runtime is False
    assert engine.dispose_calls == 0
    assert "DiscoveryWorkerShutdownGateClosed" in caplog.text
    assert "DiscoveryWorkerShutdownDisposed" not in caplog.text


def test_shutdown_gate_true_disposes_engine_once_and_clears_context(
    monkeypatch, caplog
):
    engine = _RecordingEngine()
    boundary = _GateBoundary(allowed=True)
    _install_shutdown_context(boundary)
    monkeypatch.setattr(database_module, "engine", engine)
    caplog.set_level(logging.INFO)

    process_context_module.shutdown_process_context()

    assert boundary.calls == 1
    assert engine.dispose_calls == 1
    assert process_context_module._context is None
    assert process_context_module._context_pid is None
    assert "DiscoveryWorkerShutdownDisposed" in caplog.text


def test_shutdown_gate_exception_is_swallowed_without_disposal_claim(
    monkeypatch, caplog
):
    engine = _RecordingEngine()
    boundary = _GateBoundary(
        error=RuntimeError("secret gate failure " + TOKEN)
    )
    _install_shutdown_context(boundary)
    monkeypatch.setattr(database_module, "engine", engine)
    caplog.set_level(logging.INFO)

    process_context_module.shutdown_process_context()

    assert boundary.calls == 1
    assert engine.dispose_calls == 0
    assert "DiscoveryWorkerShutdownFailed" in caplog.text
    assert "DiscoveryWorkerShutdownDisposed" not in caplog.text
    assert TOKEN not in caplog.text
    assert "secret gate failure" not in caplog.text


def test_shutdown_engine_exception_is_swallowed_without_disposal_claim(
    monkeypatch, caplog
):
    engine = _RecordingEngine(
        error=RuntimeError("secret dispose failure " + TOKEN)
    )
    boundary = _GateBoundary(allowed=True)
    _install_shutdown_context(boundary)
    monkeypatch.setattr(database_module, "engine", engine)
    caplog.set_level(logging.INFO)

    process_context_module.shutdown_process_context()

    assert boundary.calls == 1
    assert engine.dispose_calls == 1
    assert process_context_module._context is None
    assert "DiscoveryWorkerShutdownFailed" in caplog.text
    assert "DiscoveryWorkerShutdownDisposed" not in caplog.text
    assert TOKEN not in caplog.text
    assert "secret dispose failure" not in caplog.text


def test_shutdown_inherited_pid_does_not_query_gate_or_dispose(
    monkeypatch,
):
    engine = _RecordingEngine()
    boundary = _GateBoundary(allowed=True)
    _install_shutdown_context(boundary, pid=os.getpid() + 10000)
    monkeypatch.setattr(database_module, "engine", engine)

    process_context_module.shutdown_process_context()

    assert boundary.calls == 0
    assert engine.dispose_calls == 0
    assert process_context_module._context is None
    assert process_context_module._context_pid is None


# ---------------------------------------------------------------------------
# Replacement hook tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("process_name", "expected"),
    [
        ("PoolWorker-1", True),
        ("PoolWorker-12", True),
        ("ForkPoolWorker-1", True),
        ("SpawnPoolWorker-2", True),
        ("ForkServerPoolWorker-3", True),
        ("MainProcess", False),
        ("Solo", False),
        (None, False),
    ],
)
def test_prefork_child_detection_uses_process_name(
    monkeypatch, process_name, expected
):
    monkeypatch.setattr(
        multiprocessing,
        "current_process",
        lambda: SimpleNamespace(name=process_name),
    )

    assert process_context_module._is_celery_prefork_child() is expected


def test_prefork_child_detection_checks_billiard_current_process(monkeypatch):
    import billiard

    monkeypatch.setattr(
        billiard,
        "current_process",
        lambda: SimpleNamespace(name="ForkPoolWorker-1"),
    )
    monkeypatch.setattr(
        multiprocessing,
        "current_process",
        lambda: SimpleNamespace(name="MainProcess"),
    )

    assert process_context_module._is_celery_prefork_child() is True


def test_default_replacement_hard_exits_prefork_child_without_disposal(
    monkeypatch, caplog
):
    monkeypatch.setattr(
        process_context_module, "_is_celery_prefork_child", lambda: True
    )
    exit_codes: list[int] = []

    class ExitCalled(BaseException):
        def __init__(self, code: int) -> None:
            self.code = code

    def fake_os_exit(code: int) -> None:
        exit_codes.append(code)
        # os._exit never returns. Raise a sentinel so the test models that
        # control-flow boundary without terminating the pytest process.
        raise ExitCalled(code)

    monkeypatch.setattr(
        process_context_module.os,
        "_exit",
        fake_os_exit,
    )
    real_import = builtins.__import__

    def guarded_import(name, *args, **kwargs):
        if name == "app.core.database" or name.startswith(
            "app.core.database."
        ):
            raise AssertionError(
                "replacement must not import or dispose the database engine"
            )
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", guarded_import)
    caplog.set_level(logging.ERROR)

    with pytest.raises(ExitCalled) as exit_info:
        process_context_module.default_process_replacement(
            "secret reason " + TOKEN
        )

    assert exit_codes == [1]
    assert exit_info.value.code == 1
    assert "DiscoveryWorkerReplacementRequired" in caplog.text
    assert "DiscoveryWorkerParentReplacementRejected" not in caplog.text
    assert TOKEN not in caplog.text
    assert "secret reason" not in caplog.text


def test_default_replacement_refuses_outside_prefork_child(
    monkeypatch, caplog
):
    monkeypatch.setattr(
        process_context_module, "_is_celery_prefork_child", lambda: False
    )
    exit_codes: list[int] = []
    monkeypatch.setattr(
        process_context_module.os,
        "_exit",
        lambda code: exit_codes.append(code),
    )
    caplog.set_level(logging.ERROR)

    with pytest.raises(
        process_context_module.ProcessReplacementUnavailableError
    ) as exc_info:
        process_context_module.default_process_replacement(
            "secret reason " + TOKEN
        )

    assert exit_codes == []
    assert TOKEN not in str(exc_info.value)
    assert "secret reason" not in str(exc_info.value)
    assert "DiscoveryWorkerParentReplacementRejected" in caplog.text
    assert TOKEN not in caplog.text


def test_process_replacement_hook_is_injectable_and_restorable():
    calls: list[str] = []

    def hook(reason: str) -> None:
        calls.append(reason)

    previous = process_context_module.set_process_replacement_hook(hook)
    assert previous is None

    process_context_module.request_process_replacement("SyntheticReason")
    assert calls == ["SyntheticReason"]

    restored = process_context_module.set_process_replacement_hook(previous)
    assert restored is hook
