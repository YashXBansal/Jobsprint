"""Celery worker lifecycle signal registration and receivers.

Top-level imports are limited to stdlib and Celery signal objects.  The
process-context module and all database/domain modules are imported lazily
inside receiver bodies so importing this module in the Celery parent creates
no engine, runtime, or service graph.
"""

from __future__ import annotations

import logging

from celery import signals


logger = logging.getLogger(__name__)

_INIT_DISPATCH_UID = "jobsprint.discovery_worker.worker_process_init"
_SHUTDOWN_DISPATCH_UID = "jobsprint.discovery_worker.worker_process_shutdown"

_FIXED_INIT_FAILURE_TOKEN = "DiscoveryWorkerProcessInitFailed"
_FIXED_SHUTDOWN_FAILURE_TOKEN = "DiscoveryWorkerShutdownFailed"


def _handle_worker_process_init(sender=None, **kwargs) -> None:
    """Reset inherited in-memory process context in a fresh worker child.

    This handler performs only a lightweight in-memory reset.  It must not
    import heavy service/database/runtime modules, create an engine/runtime,
    access PostgreSQL, perform network I/O, or install test-only hooks.
    """
    try:
        from app.worker import process_context

        process_context.reset_process_context()
    except BaseException:
        logger.warning(
            "Discovery worker process init reset failed: %s",
            _FIXED_INIT_FAILURE_TOKEN,
        )


def _handle_worker_process_shutdown(sender=None, **kwargs) -> None:
    """Best-effort child shutdown hook; never a correctness dependency."""
    try:
        from app.worker import process_context

        process_context.shutdown_process_context()
    except BaseException:
        logger.warning(
            "Discovery worker process shutdown hook failed: %s",
            _FIXED_SHUTDOWN_FAILURE_TOKEN,
        )


def register_signal_handlers() -> None:
    """Connect production worker lifecycle receivers idempotently.

    Fixed ``dispatch_uid`` values make repeated application creation and
    module reloads safe without attaching duplicate receivers.  This function
    is called during Celery application creation, before prefork children are
    spawned, and is also safe to call when the module is imported directly.
    """
    signals.worker_process_init.connect(
        _handle_worker_process_init,
        weak=False,
        dispatch_uid=_INIT_DISPATCH_UID,
    )
    signals.worker_process_shutdown.connect(
        _handle_worker_process_shutdown,
        weak=False,
        dispatch_uid=_SHUTDOWN_DISPATCH_UID,
    )


register_signal_handlers()


__all__ = [
    "register_signal_handlers",
]
