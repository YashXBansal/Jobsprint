"""Focused tests for the Celery worker application and configuration."""

from __future__ import annotations

import builtins
import logging
import subprocess
import sys
import time
from pathlib import Path

import pytest
from celery import signals

import app.worker.celery_app as celery_app_module
import app.worker.process_context as process_context_module
import app.worker.signals as worker_signals
from app.core.config import Settings, settings


BACKEND_DIR = Path(__file__).resolve().parents[1]


def _run_backend_python(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", script],
        cwd=BACKEND_DIR,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_worker_module_imports_are_lightweight_and_isolated():
    script = (
        "import sys\n"
        "import app.worker.celery_app as worker_app\n"
        "from celery import signals\n"
        "assert len(signals.task_prerun.receivers) == 0\n"
        "init_receivers = [r for _, r in signals.worker_process_init.receivers]\n"
        "shutdown_receivers = [r for _, r in signals.worker_process_shutdown.receivers]\n"
        "assert init_receivers\n"
        "assert shutdown_receivers\n"
        "assert all(\n"
        "    getattr(r, '__module__', '') == 'app.worker.signals'\n"
        "    for r in init_receivers + shutdown_receivers\n"
        ")\n"
        "assert 'app.worker.process_context' not in sys.modules\n"
        "import app.worker.signals as worker_signals\n"
        "import app.worker.discovery_tasks as tasks\n"
        "forbidden = [\n"
        "    'app.core.database',\n"
        "    'app.models',\n"
        "    'app.main',\n"
        "    'app.worker.process_context',\n"
        "    'app.services.discovery_runtime',\n"
        "    'app.services.source_dispatch_service',\n"
        "    'app.services.discovery_worker_boundary',\n"
        "    'fastapi',\n"
        "]\n"
        "for name in forbidden:\n"
        "    assert name not in sys.modules, name\n"
        "assert worker_app.DISCOVERY_DISPATCH_TASK_NAME in worker_app.celery_app.tasks\n"
        "print('ok')\n"
    )
    completed = _run_backend_python(script)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "ok"


def test_worker_config_and_dispatch_defaults_match_design():
    fields = Settings.model_fields
    expected_new_defaults = {
        "CELERY_BROKER_URL": "",
        "CELERY_DISCOVERY_QUEUE": "discovery.dispatch",
        "CELERY_WORKER_CONCURRENCY": 1,
        "DISCOVERY_DISPATCH_BATCH_LIMIT": 1,
        "DISCOVERY_DISPATCH_RESERVATION_TTL_SECONDS": 300.0,
        "DISCOVERY_DISPATCH_DELIVERY_TTL_SECONDS": 600.0,
        "DISCOVERY_DISPATCH_PUBLISH_ATTEMPT_BUDGET_SECONDS": 30.0,
        "DISCOVERY_DISPATCH_MAX_LIMIT": 10,
        "DISCOVERY_DISPATCH_STATEMENT_TIMEOUT_MS": 5000,
        "DISCOVERY_DISPATCH_LOCK_TIMEOUT_MS": 5000,
        "WORKER_READINESS_TIMEOUT_SECONDS": 60.0,
        "WORKER_READINESS_RETRY_INTERVAL_SECONDS": 2.0,
    }
    for name, expected in expected_new_defaults.items():
        assert name in fields, name
        assert fields[name].default == expected, name

    # Existing settings/defaults remain present and unchanged.
    assert fields["REDIS_URL"].default == "redis://redis:6379/0"
    assert fields["DB_POOL_TIMEOUT_SECONDS"].default == 30
    assert fields["DB_CONNECT_TIMEOUT_SECONDS"].default == 10
    assert fields["CORS_ORIGINS"].default == ["http://localhost:3000"]


def test_publisher_and_celery_app_share_task_name_constant():
    from app.worker.dispatch_publisher import (
        DISCOVERY_DISPATCH_TASK_NAME as publisher_task_name,
    )

    assert publisher_task_name == celery_app_module.DISCOVERY_DISPATCH_TASK_NAME
    assert publisher_task_name == "discovery.execute_claimed_source"


def test_importing_api_does_not_import_worker_or_celery():
    script = (
        "import sys\n"
        "import app.main\n"
        "assert 'celery' not in sys.modules\n"
        "assert 'app.worker' not in sys.modules\n"
        "assert 'app.worker.celery_app' not in sys.modules\n"
        "print('ok')\n"
    )
    completed = _run_backend_python(script)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "ok"


@pytest.mark.parametrize(
    ("configured", "redis_url", "expected"),
    [
        ("", "redis://fallback:6379/0", "redis://fallback:6379/0"),
        ("   ", "redis://fallback:6379/0", "redis://fallback:6379/0"),
        ("redis://explicit:6379/2", "redis://fallback:6379/0", "redis://explicit:6379/2"),
        ("  redis://trimmed:6379/3  ", "redis://fallback:6379/0", "redis://trimmed:6379/3"),
    ],
)
def test_broker_url_uses_explicit_value_or_redis_fallback(
    monkeypatch, configured, redis_url, expected
):
    monkeypatch.delenv("CELERY_BROKER_URL", raising=False)
    monkeypatch.delenv("CELERY_RESULT_BACKEND", raising=False)
    monkeypatch.setattr(settings, "CELERY_BROKER_URL", configured)
    monkeypatch.setattr(settings, "REDIS_URL", redis_url)

    app = celery_app_module.create_celery_app()

    assert app.conf.broker_url == expected
    assert app.conf.result_backend in (None, "")


def test_serialization_queue_routing_and_no_beat_schedule(monkeypatch):
    monkeypatch.setattr(settings, "CELERY_DISCOVERY_QUEUE", "custom.dispatch")

    app = celery_app_module.create_celery_app()

    assert app.conf.task_serializer == "json"
    assert list(app.conf.accept_content) == ["json"]
    assert app.conf.result_serializer == "json"
    assert app.conf.event_serializer == "json"
    assert app.conf.task_default_queue == "custom.dispatch"
    route = app.conf.task_routes[celery_app_module.DISCOVERY_DISPATCH_TASK_NAME]
    assert route["queue"] == "custom.dispatch"
    assert list(app.conf.include) == ["app.worker.discovery_tasks"]
    assert not app.conf.beat_schedule


def test_configured_queue_is_shared_by_app_and_publisher(monkeypatch):
    from app.worker.dispatch_publisher import CeleryDispatchPublisher

    monkeypatch.setattr(settings, "CELERY_DISCOVERY_QUEUE", "shared.dispatch")

    app = celery_app_module.create_celery_app()
    publisher = CeleryDispatchPublisher(object())

    assert app.conf.task_default_queue == "shared.dispatch"
    assert (
        app.conf.task_routes[celery_app_module.DISCOVERY_DISPATCH_TASK_NAME][
            "queue"
        ]
        == "shared.dispatch"
    )
    assert publisher.queue_name == "shared.dispatch"


def test_worker_ack_prefetch_concurrency_and_retry_policy(monkeypatch):
    monkeypatch.setattr(settings, "CELERY_WORKER_CONCURRENCY", 3)

    app = celery_app_module.create_celery_app()

    assert app.conf.task_always_eager is False
    assert app.conf.task_acks_late is False
    assert app.conf.task_reject_on_worker_lost is False
    assert app.conf.task_publish_retry is False
    assert app.conf.task_ignore_result is True
    assert app.conf.broker_connection_retry_on_startup is True
    assert app.conf.worker_prefetch_multiplier == 1
    assert app.conf.worker_concurrency == 3
    assert not app.conf.task_time_limit
    assert not app.conf.task_soft_time_limit


def test_registered_task_configuration_has_no_autoretry_or_limits():
    import app.worker.discovery_tasks  # noqa: F401

    task = celery_app_module.celery_app.tasks[
        celery_app_module.DISCOVERY_DISPATCH_TASK_NAME
    ]

    assert celery_app_module.DISCOVERY_DISPATCH_TASK_NAME == (
        "discovery.execute_claimed_source"
    )
    assert task.ignore_result is True
    assert task.acks_late is False
    assert task.reject_on_worker_lost is False
    assert not getattr(task, "autoretry_for", ())
    assert getattr(task, "retry_policy", None) is None
    assert getattr(task, "time_limit", None) is None
    assert getattr(task, "soft_time_limit", None) is None
    assert not getattr(task, "expires", None)


def test_signal_registration_is_idempotent_and_has_no_test_hook():
    before_init = len(signals.worker_process_init.receivers)
    before_shutdown = len(signals.worker_process_shutdown.receivers)
    before_prerun = len(signals.task_prerun.receivers)

    celery_app_module.create_celery_app()
    celery_app_module.create_celery_app()
    worker_signals.register_signal_handlers()

    assert len(signals.worker_process_init.receivers) == before_init
    assert len(signals.worker_process_shutdown.receivers) == before_shutdown
    assert len(signals.task_prerun.receivers) == before_prerun
    init_functions = [r for _, r in signals.worker_process_init.receivers]
    shutdown_functions = [r for _, r in signals.worker_process_shutdown.receivers]
    assert worker_signals._handle_worker_process_init in init_functions
    assert worker_signals._handle_worker_process_shutdown in shutdown_functions
    assert all(
        not getattr(receiver, "__module__", "").startswith("tests")
        for receiver in init_functions + shutdown_functions
    )


def test_worker_process_init_performs_only_lightweight_memory_reset(monkeypatch):
    reset_calls: list[bool] = []
    monkeypatch.setattr(
        process_context_module,
        "reset_process_context",
        lambda: reset_calls.append(True),
    )

    def forbidden_build():
        raise AssertionError("worker_process_init must not build context")

    monkeypatch.setattr(process_context_module, "get_process_context", forbidden_build)
    real_import = builtins.__import__
    forbidden_modules = {
        "app.core.database",
        "app.models",
        "app.main",
        "app.services.discovery_runtime",
        "app.services.source_dispatch_service",
        "app.services.discovery_worker_boundary",
    }

    def guarded_import(name, *args, **kwargs):
        if (
            name in forbidden_modules
            or any(
                name.startswith(module_name + ".")
                for module_name in forbidden_modules
            )
            or name == "tests"
            or name.startswith("tests.")
            or "fake_connector" in name
        ):
            raise AssertionError(f"heavy import during worker init: {name}")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", guarded_import)

    started = time.monotonic()
    signals.worker_process_init.send(sender=None)
    elapsed = time.monotonic() - started

    assert reset_calls == [True]
    assert elapsed < 4.0


def test_worker_process_init_reset_failure_is_caught_with_fixed_token(
    monkeypatch, caplog
):
    def failing_reset():
        raise RuntimeError("secret-reset-error")

    monkeypatch.setattr(
        process_context_module, "reset_process_context", failing_reset
    )
    caplog.set_level(logging.WARNING)

    signals.worker_process_init.send(sender=None)

    assert "DiscoveryWorkerProcessInitFailed" in caplog.text
    assert "secret-reset-error" not in caplog.text


def test_worker_process_shutdown_handler_catches_and_logs_fixed_token(
    monkeypatch, caplog
):
    def failing_shutdown():
        raise RuntimeError("secret-raw-shutdown-text")

    monkeypatch.setattr(
        process_context_module, "shutdown_process_context", failing_shutdown
    )
    caplog.set_level(logging.WARNING)

    signals.worker_process_shutdown.send(sender=None)

    assert "DiscoveryWorkerShutdownFailed" in caplog.text
    assert "secret-raw-shutdown-text" not in caplog.text
