"""Dedicated discovery scheduler process CLI.

Usage:
    python -m app.cli.run_scheduler

Runs the singleton scheduler loop in the foreground until SIGTERM/SIGINT.
Configuration and schema readiness are validated before any scheduling work.
The process holds a PostgreSQL session-level advisory lock for its lifetime and
exits fail-closed if ownership is lost or shutdown cannot complete safely.

Exit codes:
    0    clean shutdown after signal
    1    startup failure, lock ownership loss, shutdown failure, or unexpected error
    2    invalid arguments or scheduler configuration
    130  interrupted before the runtime could shut down cleanly
"""

from __future__ import annotations

import logging
import signal
import sys
import threading
from dataclasses import dataclass
from typing import Any, Callable, Optional, Sequence

EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_ARGUMENT_ERROR = 2
EXIT_INTERRUPTED = 130

_INVALID_CONFIG = "ERROR: invalid discovery scheduler configuration."
_UNEXPECTED = "ERROR: discovery scheduler failed unexpectedly."
_INTERRUPTED = "ERROR: discovery scheduler interrupted."
_DISPOSE_FAILURE = (
    "WARNING: failed to dispose scheduler resources; primary outcome was preserved."
)


@dataclass(frozen=True)
class _RuntimeDependencies:
    settings: Any
    engine: Any
    session_factory: Callable[[], Any]
    service_factory: Callable[..., Any]
    publisher_cls: type[Any]
    celery_app: Any
    reconciliation_service_cls: type[Any]
    lock_cls: type[Any]
    config_cls: type[Any]
    runtime_cls: type[Any]


def _load_runtime_dependencies() -> _RuntimeDependencies:
    from app.core.config import settings
    from app.core.database import SessionLocal, engine
    from app.services.discovery_run_reconciliation_service import (
        DiscoveryRunReconciliationService,
    )
    from app.services.discovery_scheduler import (
        DiscoverySchedulerRuntime,
        SchedulerConfig,
    )
    from app.services.scheduler_lock import SchedulerAdvisoryLock
    from app.worker.celery_app import celery_app
    from app.worker.dispatch_publisher import (
        CeleryDispatchPublisher,
        build_source_dispatch_service,
    )

    return _RuntimeDependencies(
        settings=settings,
        engine=engine,
        session_factory=SessionLocal,
        service_factory=build_source_dispatch_service,
        publisher_cls=CeleryDispatchPublisher,
        celery_app=celery_app,
        reconciliation_service_cls=DiscoveryRunReconciliationService,
        lock_cls=SchedulerAdvisoryLock,
        config_cls=SchedulerConfig,
        runtime_cls=DiscoverySchedulerRuntime,
    )


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _install_signal_handlers(shutdown_event: threading.Event) -> dict[int, Any]:
    previous: dict[int, Any] = {}

    def _handle(signum: int, frame: Any) -> None:
        shutdown_event.set()

    for signum in (signal.SIGTERM, signal.SIGINT):
        try:
            previous[signum] = signal.getsignal(signum)
            signal.signal(signum, _handle)
        except (ValueError, OSError, AttributeError):
            previous.pop(signum, None)
    return previous


def _restore_signal_handlers(previous: dict[int, Any]) -> None:
    for signum, handler in previous.items():
        try:
            signal.signal(signum, handler)
        except (ValueError, OSError, AttributeError):
            pass


def main(
    argv: Optional[Sequence[str]] = None,
    *,
    dependencies_loader: Optional[Callable[[], _RuntimeDependencies]] = None,
) -> int:
    effective_args = list(sys.argv[1:] if argv is None else argv)
    if effective_args:
        print("Usage: python -m app.cli.run_scheduler", file=sys.stderr)
        print("ERROR: unexpected scheduler arguments.", file=sys.stderr)
        return EXIT_ARGUMENT_ERROR

    _configure_logging()
    logger = logging.getLogger(__name__)

    engine_handle: Any = None
    exit_code = EXIT_FAILURE
    dispose_engine = True
    try:
        try:
            deps = (
                dependencies_loader()
                if dependencies_loader is not None
                else _load_runtime_dependencies()
            )
            engine_handle = deps.engine
        except Exception:
            print(_UNEXPECTED, file=sys.stderr)
            return EXIT_FAILURE

        try:
            config = deps.config_cls.from_settings()
        except ValueError:
            print(_INVALID_CONFIG, file=sys.stderr)
            return EXIT_ARGUMENT_ERROR
        except Exception:
            print(_UNEXPECTED, file=sys.stderr)
            return EXIT_FAILURE

        shutdown_event = threading.Event()
        previous_handlers = _install_signal_handlers(shutdown_event)
        try:
            try:
                dispatch_service = deps.service_factory(deps.session_factory)
                publisher = deps.publisher_cls(deps.celery_app)
                reconciliation_service = deps.reconciliation_service_cls(
                    session_factory=deps.session_factory
                )
                lock = deps.lock_cls(str(deps.settings.DATABASE_URL))
                runtime = deps.runtime_cls(
                    config=config,
                    session_factory=deps.session_factory,
                    dispatch_service=dispatch_service,
                    publisher=publisher,
                    reconciliation_service=reconciliation_service,
                    lock=lock,
                    shutdown_event=shutdown_event,
                )
            except Exception:
                logger.error("Discovery scheduler runtime construction failed")
                print(_UNEXPECTED, file=sys.stderr)
                exit_code = EXIT_FAILURE
            else:
                try:
                    result = runtime.run()
                    exit_code = int(getattr(result, "exit_code", EXIT_FAILURE))
                    # Only dispose the shared application engine when the
                    # runtime explicitly reports that no operation thread can
                    # still be using it. When disposal is unsafe (lock loss or
                    # shutdown timeout), leave the engine alone and return the
                    # failure result; the daemon operation thread cannot block
                    # process exit.
                    dispose_engine = bool(
                        getattr(result, "safe_to_dispose", False)
                    )
                    if not dispose_engine and exit_code == EXIT_SUCCESS:
                        exit_code = EXIT_FAILURE
                    reason = getattr(
                        getattr(result, "reason", None), "value", "unknown"
                    )
                    logger.info(
                        "Discovery scheduler exited reason=%s exit_code=%s safe_to_dispose=%s",
                        reason,
                        exit_code,
                        dispose_engine,
                    )
                except KeyboardInterrupt:
                    shutdown_event.set()
                    print(_INTERRUPTED, file=sys.stderr)
                    exit_code = EXIT_INTERRUPTED
                except Exception:
                    logger.error("Discovery scheduler failed unexpectedly")
                    print(_UNEXPECTED, file=sys.stderr)
                    exit_code = EXIT_FAILURE
        finally:
            _restore_signal_handlers(previous_handlers)
    except KeyboardInterrupt:
        print(_INTERRUPTED, file=sys.stderr)
        exit_code = EXIT_INTERRUPTED
    finally:
        if engine_handle is not None and dispose_engine:
            try:
                engine_handle.dispose()
            except Exception:
                print(_DISPOSE_FAILURE, file=sys.stderr)
                if exit_code == EXIT_SUCCESS:
                    exit_code = EXIT_FAILURE
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
