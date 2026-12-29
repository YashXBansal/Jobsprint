"""Test-only Celery worker bootstrap for mandatory broker integration tests.

The module exposes the real production ``celery_app`` so production worker
configuration, queue routing, serializers, early acknowledgement, the task,
and production signal handlers are exercised unchanged.  Importing
``app.worker.celery_app`` registers the production ``worker_process_init``
context-reset receiver; this test module adds no receiver to that signal.

One test-only ``task_prerun`` receiver lazily installs the same fake connector
factory in both prefork children and solo workers, before the task body can
obtain process context or construct a runtime.  It creates no engine, runtime,
database connection, or network client.  The runtime wrapper accepts optional
bounded lease timeout overrides only from the dedicated WP3-C
acknowledgement-loss test settings.  If injection cannot be installed it
fails closed so integration tasks never fall back to public ATS connectors.

Module top-level imports are limited to stdlib, Celery signals, and the real
production Celery app.
"""

from __future__ import annotations

import logging
import os
import sys
import types
from typing import Any, Callable, Optional

from celery import signals

from app.worker.celery_app import celery_app


logger = logging.getLogger(__name__)

_TASK_PRERUN_DISPATCH_UID = "jobsprint.wp3c.integration.task_prerun"
_FIXED_INJECTION_FAILED_TOKEN = "IntegrationWorkerBootstrapInjectionFailed"
_UNAVAILABLE_MESSAGE = "Integration worker bootstrap injection unavailable."
_DISCOVERY_RUNTIME_MODULE = "app.services.discovery_runtime"
_FAKE_FACTORY_INSTALLED_MARKER = "WP3C_FAKE_CONNECTOR_FACTORY_INSTALLED"
_FAKE_RUNTIME_BUILD_MARKER = "WP3C_DISCOVERY_RUNTIME_BUILD_WITH_FAKE_CONNECTOR"
_LOCK_TIMEOUT_ENV = "WP3C_ACK_LOSS_LEASE_LOCK_TIMEOUT_MS"
_STATEMENT_TIMEOUT_ENV = "WP3C_ACK_LOSS_LEASE_STATEMENT_TIMEOUT_MS"


def _unavailable_build_discovery_runtime(*args: Any, **kwargs: Any) -> Any:
    raise RuntimeError(_UNAVAILABLE_MESSAGE)


def _make_unavailable_factory(original: Any = None) -> Callable[..., Any]:
    factory = _unavailable_build_discovery_runtime
    factory.__name__ = "build_discovery_runtime"
    factory.__qualname__ = "build_discovery_runtime"
    factory.__jobsprint_fake_original__ = original
    return factory


def _install_fail_closed_factory() -> None:
    """Replace the runtime factory with a raising fail-closed stub."""
    runtime_module = sys.modules.get(_DISCOVERY_RUNTIME_MODULE)
    if runtime_module is None:
        runtime_module = types.ModuleType(_DISCOVERY_RUNTIME_MODULE)
        sys.modules[_DISCOVERY_RUNTIME_MODULE] = runtime_module
    current = getattr(runtime_module, "build_discovery_runtime", None)
    original = getattr(current, "__jobsprint_fake_original__", current)
    runtime_module.build_discovery_runtime = _make_unavailable_factory(original)


def _install_fake_runtime_factory() -> None:
    """Install the child-local runtime-factory wrapper idempotently."""
    import app.services.discovery_runtime as runtime_module
    from tests.integration.fake_connector import fake_connector_factory

    current = getattr(runtime_module, "build_discovery_runtime", None)
    if current is None:
        raise RuntimeError("Discovery runtime factory is unavailable.")
    if (
        getattr(current, "__jobsprint_fake_connector_factory__", None)
        is fake_connector_factory
    ):
        logger.info(_FAKE_FACTORY_INSTALLED_MARKER)
        return

    base_build = getattr(current, "__jobsprint_fake_original__", current)

    def _build_with_fake_connector(*args: Any, **kwargs: Any) -> Any:
        kwargs["connector_factory"] = fake_connector_factory
        lock_timeout_ms, statement_timeout_ms = _lease_timeout_overrides()
        original_lease_service = runtime_module.SourceExecutionLeaseService
        if lock_timeout_ms is not None and statement_timeout_ms is not None:

            class _AckLossLeaseService(original_lease_service):
                def __init__(
                    self,
                    *service_args: Any,
                    **service_kwargs: Any,
                ) -> None:
                    service_kwargs["renewal_lock_timeout_ms"] = lock_timeout_ms
                    service_kwargs["renewal_statement_timeout_ms"] = (
                        statement_timeout_ms
                    )
                    super().__init__(*service_args, **service_kwargs)

            runtime_module.SourceExecutionLeaseService = _AckLossLeaseService
        try:
            if lock_timeout_ms is not None and statement_timeout_ms is not None:
                logger.info(
                    "WP3C_ACK_LOSS_LEASE_TIMEOUTS lock_ms=%s statement_ms=%s",
                    lock_timeout_ms,
                    statement_timeout_ms,
                )
            logger.info(_FAKE_RUNTIME_BUILD_MARKER)
            return base_build(*args, **kwargs)
        finally:
            runtime_module.SourceExecutionLeaseService = original_lease_service

    _build_with_fake_connector.__name__ = getattr(
        base_build, "__name__", "build_discovery_runtime"
    )
    _build_with_fake_connector.__qualname__ = getattr(
        base_build, "__qualname__", "build_discovery_runtime"
    )
    _build_with_fake_connector.__doc__ = getattr(base_build, "__doc__", None)
    _build_with_fake_connector.__jobsprint_fake_original__ = base_build
    _build_with_fake_connector.__jobsprint_fake_connector_factory__ = (
        fake_connector_factory
    )
    runtime_module.build_discovery_runtime = _build_with_fake_connector
    logger.info(_FAKE_FACTORY_INSTALLED_MARKER)


def _lease_timeout_overrides() -> tuple[Optional[int], Optional[int]]:
    lock_raw = os.getenv(_LOCK_TIMEOUT_ENV, "").strip()
    statement_raw = os.getenv(_STATEMENT_TIMEOUT_ENV, "").strip()
    if not lock_raw and not statement_raw:
        return None, None
    try:
        lock_timeout_ms = int(lock_raw)
        statement_timeout_ms = int(statement_raw)
    except ValueError as exc:
        raise RuntimeError("Invalid WP3-C lease timeout configuration.") from exc
    if not (0 < lock_timeout_ms < statement_timeout_ms <= 22000):
        raise RuntimeError("Invalid WP3-C lease timeout configuration.")
    return lock_timeout_ms, statement_timeout_ms


def _handle_test_task_prerun(sender=None, **kwargs) -> None:
    """Install fake connectors before task code accesses process context."""
    del sender, kwargs
    try:
        _install_fake_runtime_factory()
    except BaseException:
        try:
            _install_fail_closed_factory()
        except BaseException:
            pass
        logger.error(
            "Integration worker bootstrap injection failed: %s",
            _FIXED_INJECTION_FAILED_TOKEN,
        )
        raise


signals.task_prerun.connect(
    _handle_test_task_prerun,
    weak=False,
    dispatch_uid=_TASK_PRERUN_DISPATCH_UID,
)


__all__ = [
    "celery_app",
]
