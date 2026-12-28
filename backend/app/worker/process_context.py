"""Process-local worker context ownership and lifecycle helpers.

This module deliberately imports only stdlib modules at module import time.
The configured ``SourceDispatchService`` and ``DiscoveryWorkerBoundary`` are
constructed lazily on first access in the current PID.  A PID guard clears
any inherited context without using or disposing inherited resources.

This module does not register Celery signals; registration lives in
``app.worker.signals`` and ``app.worker.celery_app``.  The replacement hook is
only for fail-closed/unavailable worker states: production behavior is a hard
exit of a Celery prefork pool child so the parent can replace it.  Solo mode
has no parent-managed replacement and reports that fact rather than pretending
otherwise.
"""

from __future__ import annotations

from dataclasses import dataclass
import logging
import os
import threading
from typing import Any, Callable, Optional


logger = logging.getLogger(__name__)

_REPLACEMENT_CALLABLE = Callable[[str], None]

_FIXED_SHUTDOWN_GATE_TOKEN = "DiscoveryWorkerShutdownGateClosed"
_FIXED_SHUTDOWN_DISPOSED_TOKEN = "DiscoveryWorkerShutdownDisposed"
_FIXED_SHUTDOWN_FAILURE_TOKEN = "DiscoveryWorkerShutdownFailed"
_FIXED_REPLACEMENT_REQUIRED_TOKEN = "DiscoveryWorkerReplacementRequired"
_FIXED_PARENT_REJECTED_TOKEN = "DiscoveryWorkerParentReplacementRejected"


class ProcessReplacementUnavailableError(RuntimeError):
    """Raised when fail-closed replacement is unavailable (e.g. solo mode)."""


@dataclass(frozen=True)
class ProcessContext:
    """One process/PID-owned dispatch service and discovery boundary."""

    pid: int
    dispatch_service: Any
    boundary: Any


_context_lock = threading.Lock()
_context: Optional[ProcessContext] = None
_context_pid: Optional[int] = None
_replacement_hook: Optional[_REPLACEMENT_CALLABLE] = None


def _is_celery_prefork_child() -> bool:
    """Return True only for a Celery/billiard prefork pool child process.

    Celery's prefork pool uses billiard pool workers.  Billiard derives the
    worker name from its process class and rewrites ``Process`` to
    ``PoolWorker`` (for example ``ForkPoolWorker-1`` under fork, or
    ``SpawnPoolWorker-1`` under spawn).  The Celery parent and solo-mode
    process are both ``MainProcess``.  The check is intentionally
    conservative so production replacement never terminates the Celery parent
    or a solo worker process.
    """
    prefixes = (
        "PoolWorker",
        "ForkPoolWorker",
        "SpawnPoolWorker",
        "ForkServerPoolWorker",
    )
    try:
        try:
            import billiard

            billiard_process = billiard.current_process()
            billiard_name = getattr(billiard_process, "name", "") or ""
            if isinstance(billiard_name, str) and billiard_name.startswith(prefixes):
                return True
        except Exception:
            pass

        import multiprocessing

        process = multiprocessing.current_process()
        name = getattr(process, "name", "") or ""
        if not isinstance(name, str):
            return False
        return name.startswith(prefixes)
    except Exception:
        return False


def default_process_replacement(reason: str) -> None:
    """Production fail-closed replacement behavior.

    In a Celery prefork child this logs a fixed safe token and hard-exits the
    child with a non-zero status without disposing uncertain resources or
    flushing parent state.  Outside a prefork child (including solo mode and
    the Celery parent), it raises instead of terminating the process and
    pretending that parent-managed replacement exists.
    """
    if _is_celery_prefork_child():
        logger.error(
            "Discovery worker child requires replacement: %s",
            _FIXED_REPLACEMENT_REQUIRED_TOKEN,
        )
        os._exit(1)
    logger.error(
        "Discovery worker replacement unavailable outside prefork child: %s",
        _FIXED_PARENT_REJECTED_TOKEN,
    )
    raise ProcessReplacementUnavailableError(
        "Discovery worker replacement requires a Celery prefork child; "
        "restart the solo worker process manually."
    )


def set_process_replacement_hook(
    hook: Optional[_REPLACEMENT_CALLABLE],
) -> Optional[_REPLACEMENT_CALLABLE]:
    """Install/clear the process-replacement hook and return the old hook.

    Passing ``None`` restores the production behavior.  This narrow seam is
    for fail-closed/unavailable worker state tests, not a runtime test flag.
    """
    global _replacement_hook
    previous = _replacement_hook
    _replacement_hook = hook
    return previous


def request_process_replacement(
    reason: str = "DiscoveryWorkerUnavailable",
) -> None:
    """Invoke the configured replacement hook or production replacement."""
    hook = _replacement_hook
    if hook is None:
        default_process_replacement(reason)
        return
    hook(reason)


def _build_context(pid: int) -> ProcessContext:
    """Build one child-owned dispatch service and discovery boundary."""
    from app.services.discovery_worker_boundary import DiscoveryWorkerBoundary
    from app.worker.dispatch_publisher import build_source_dispatch_service

    dispatch_service = build_source_dispatch_service()
    boundary = DiscoveryWorkerBoundary(dispatch_service=dispatch_service)
    return ProcessContext(
        pid=pid,
        dispatch_service=dispatch_service,
        boundary=boundary,
    )


def get_process_context() -> ProcessContext:
    """Return the current PID's lazy process context.

    A cached context inherited from a different PID (e.g. after fork) is
    invalidated without disposal or use, then a fresh context is created for
    the current PID.  The boundary still constructs its runtime lazily on the
    first execution via ``build_discovery_runtime()``.
    """
    global _context, _context_pid

    pid = os.getpid()
    with _context_lock:
        if _context is not None:
            cached_pid = (
                _context_pid
                if _context_pid is not None
                else getattr(_context, "pid", None)
            )
            context_pid = getattr(_context, "pid", cached_pid)
            if cached_pid != pid or context_pid != pid:
                # Inherited parent/other-PID resources must never be used or
                # disposed from this process.
                _context = None
                _context_pid = None
        if _context is None:
            _context = _build_context(pid)
            _context_pid = pid
        return _context


def reset_process_context() -> None:
    """Clear the in-memory context without using or disposing resources.

    This is intentionally safe for Celery's ``worker_process_init`` handler:
    it imports no database/service/runtime code and only clears module-local
    references.
    """
    global _context, _context_pid

    with _context_lock:
        _context = None
        _context_pid = None


def shutdown_process_context() -> None:
    """Best-effort child engine disposal guarded by ``may_dispose_engine``.

    Disposal is attempted only when a current-PID context exists and its
    boundary confirms disposal safety.  Inherited contexts are ignored, and
    all shutdown failures are caught and logged with fixed safe tokens.
    """
    global _context, _context_pid

    try:
        pid = os.getpid()
        with _context_lock:
            if _context is None:
                return
            if _context_pid != pid:
                # Never dispose a context inherited from another process.
                _context = None
                _context_pid = None
                return
            context = _context

        gate = getattr(context.boundary, "may_dispose_engine", None)
        allowed = bool(callable(gate) and gate())
        if not allowed:
            logger.info(
                "Discovery worker shutdown engine disposal skipped: %s",
                _FIXED_SHUTDOWN_GATE_TOKEN,
            )
            return

        try:
            from app.core.database import engine

            engine.dispose()
        finally:
            with _context_lock:
                _context = None
                _context_pid = None
        logger.info(
            "Discovery worker shutdown engine disposal completed: %s",
            _FIXED_SHUTDOWN_DISPOSED_TOKEN,
        )
    except BaseException:
        logger.warning(
            "Discovery worker shutdown engine disposal failed: %s",
            _FIXED_SHUTDOWN_FAILURE_TOKEN,
        )


__all__ = [
    "ProcessContext",
    "ProcessReplacementUnavailableError",
    "default_process_replacement",
    "get_process_context",
    "request_process_replacement",
    "reset_process_context",
    "set_process_replacement_hook",
    "shutdown_process_context",
]
