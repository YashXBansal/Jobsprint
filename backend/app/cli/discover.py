"""One-shot operator CLI for JobSprint board discovery.

Usage (inside the backend environment):
    python -m app.cli.discover <SOURCE_UUID>
    python -m app.cli.discover --all
    python -m app.cli.discover <SOURCE_UUID> --dry-run
    python -m app.cli.discover --all --dry-run

Exactly one execution scope is required: one ``SOURCE_UUID`` or ``--all``.
``--dry-run`` is a strictly read-only eligibility preview and never acquires,
renews, validates, inspects, or releases a lease, creates a run, invokes a
connector, updates source health, or writes to the database.

Argument parsing and scope validation happen before the database, runtime
factory, or application-service modules are imported.  The CLI reuses the
existing discovery runtime and service methods and disposes the existing
SQLAlchemy engine at most once after execution starts.

Exit codes:
    0    success (completed single source, mixed completed/skipped batch,
         empty batch, or successful dry-run preview)
    1    failed result, cleanup/finalization error, unexpected runtime or
         database error, or engine-disposal failure with no primary error
    2    argument/usage error (argparse; no database/runtime import)
    3    partial result without failure or cleanup error
    4    single-source AlreadyLeased skip, or a non-empty batch where every
         selected source was skipped
    5    missing/not-discoverable source, or single-source inactive/source-
         not-found skip
    130  SIGINT or keyboard interruption (KeyboardInterrupt)
    143  SIGTERM

``eligible=true`` in preview output only means that the source is active and
has complete board configuration; it does not establish lease availability or
guarantee discovery success.

Graceful shutdown:
    SIGINT and SIGTERM handlers are installed only after argument validation
    succeeds and only in the main thread, so ``--help``, usage errors, invalid
    UUIDs, missing scopes, and incompatible arguments never initialize the
    engine or touch process signal state. A handler performs no database work,
    cleanup, logging, or engine disposal: it only raises ``GracefulShutdown``
    so the active synchronous call unwinds through the discovery service's
    BaseException cleanup boundary (heartbeat stop/join, run-only
    terminalization, and exact-grant release). Repeated signals observed
    during cleanup or disposal are ignored.

    A signal during a batch stops the batch: no later source is started.

    The shared SQLAlchemy engine is disposed only once and only when both the
    machine-readable cleanup disposition (on interruption or an unexpected
    BaseException) and a final ``has_live_heartbeats()`` query confirm that no
    service-owned lease heartbeat may still be running. Normal execution also
    requires that confirmation. If a heartbeat may still be running, or its
    liveness cannot be established, disposal is skipped with a sanitized
    warning and shutdown is not reported as clean.

    Signal-handler installation is all-or-nothing on the main thread: if
    either required handler cannot be installed, any partial installation is
    rolled back and no runtime or database dependency is loaded. While runtime
    dependencies are being imported (including the database module that
    constructs the shared engine) and until the returned engine reference is
    assigned to the CLI, the first SIGINT/SIGTERM is deferred rather than
    raised through the import machinery. The import is allowed to finish, the
    engine reference is handed to the CLI, and only then is the pending
    ``GracefulShutdown`` raised into the normal structured cleanup and disposal
    path. Later signals remain ignored during cleanup and disposal. Handler
    restoration also enters the one-way handling state before detaching saved
    handlers so a signal during restoration cannot leave CLI handlers active.

    Python delivers signals between bytecode instructions, so a signal cannot
    preempt an in-progress synchronous connector, HTTP, or database call. The
    interruption takes effect when that call returns or raises; the handler
    never forces a connector or driver to abort mid-operation.
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Optional, Sequence


EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_PARTIAL = 3
EXIT_CONTENTION_OR_ALL_SKIPPED = 4
EXIT_SOURCE_ERROR = 5
EXIT_INTERRUPTED = 130
EXIT_SIGTERM = 143

_SIGNAL_EXIT_CODES = {
    signal.SIGINT: EXIT_INTERRUPTED,
    signal.SIGTERM: EXIT_SIGTERM,
}

# Attribute the discovery service attaches to every BaseException that escapes
# its cleanup boundary. The CLI reads only this structured object; it never
# parses exception text or exception notes to infer cleanup safety.
_CLEANUP_DISPOSITION_ATTRIBUTE = "discovery_cleanup_disposition"

_SIGNAL_INSTALL_FAILURE_MESSAGE = (
    "ERROR: could not install required signal handlers; discovery was not "
    "started and no database engine was initialized."
)
_DISPOSAL_SKIPPED_LIVE_HEARTBEAT_MESSAGE = (
    "WARNING: a discovery lease heartbeat may still be running; the database "
    "engine was not disposed. Shutdown is not clean. A lease that could not be "
    "released recovers after TTL expiry via existing fencing."
)
_DISPOSAL_SKIPPED_UNKNOWN_LIVENESS_MESSAGE = (
    "WARNING: lease heartbeat safety could not be confirmed; the database "
    "engine was not disposed. Shutdown is not clean. A lease that could not be "
    "released recovers after TTL expiry via existing fencing."
)

_RESULT_PROBLEM_WARNING = (
    "WARNING: discovery reported a failed result or cleanup/finalization "
    "error; see result fields above."
)
_BATCH_PROBLEM_WARNING = (
    "WARNING: one or more discovery results failed or reported a "
    "cleanup/finalization error."
)
_DISPOSE_FAILURE_MESSAGE = (
    "WARNING: failed to dispose the database engine; primary outcome was "
    "preserved where present."
)
_DISPOSE_INTERRUPTED_MESSAGE = (
    "WARNING: database engine disposal was interrupted by a shutdown signal; "
    "the engine is disposed at most once."
)
_INTERRUPT_BEFORE_CLEANUP_MESSAGE = (
    "Interrupted: no lease, discovery run, or database engine was in progress."
)
_CLEAN_SHUTDOWN_MESSAGE = (
    "Interrupted: discovery stopped and lease cleanup completed; no lease "
    "heartbeat is running."
)
_INCOMPLETE_CLEANUP_MESSAGE = (
    "Interrupted: discovery stopped, but lease cleanup reported a problem; "
    "shutdown is not clean. A lease that could not be released recovers after "
    "TTL expiry via existing fencing."
)
_DISPOSAL_BLOCKED_MESSAGE = (
    "Interrupted: discovery stopped, but a lease heartbeat may still be "
    "running. Shutdown is not clean and the database engine was not disposed. "
    "A lease that could not be released recovers after TTL expiry via existing "
    "fencing."
)
_UNKNOWN_CLEANUP_MESSAGE = (
    "Interrupted: lease cleanup safety could not be confirmed. Shutdown is not "
    "clean and the database engine was not disposed. A lease that could not be "
    "released recovers after TTL expiry via existing fencing."
)
_DRY_RUN_NOTICE = (
    "Read-only eligibility preview: no lease was acquired or inspected, no "
    "run was created, no connector fetch was performed, and no database "
    "writes were made. eligible=true only means the source is active with "
    "complete board configuration; lease availability and discovery success "
    "are not guaranteed."
)


class GracefulShutdown(BaseException):
    """Signal-derived shutdown request raised from the CLI signal handler.

    Derives directly from ``BaseException`` so ordinary ``except Exception``
    handlers inside the discovery stack cannot absorb it and the service's
    BaseException cleanup boundary still runs. It carries only the received
    signal number and never any exception text, path, or database detail.
    """

    def __init__(self, signum: int) -> None:
        super().__init__(f"shutdown signal {int(signum)}")
        self.signum = int(signum)

    @property
    def signame(self) -> str:
        try:
            return signal.Signals(self.signum).name
        except ValueError:
            return f"signal {self.signum}"

    @property
    def exit_code(self) -> int:
        """POSIX-style exit code for the received signal (128 + signum)."""
        return _SIGNAL_EXIT_CODES.get(self.signum, 128 + self.signum)


@dataclass(frozen=True)
class _ShutdownReport:
    """Sanitized classification of an interrupted CLI execution."""

    disposal_allowed: bool
    reason: str


class _ShutdownSignalController:
    """Temporarily installs SIGINT/SIGTERM handlers for one invocation.

    The handler performs no database work, cleanup, logging, or engine
    disposal. It only records the request and raises ``GracefulShutdown`` so
    the active synchronous call unwinds through the discovery service's
    BaseException cleanup boundary. Every later signal is ignored, so cleanup
    and disposal can never be re-entered by a repeated signal.

    On the main thread installation is all-or-nothing: previous handlers are
    recorded before the first replacement is installed, and a failure restores
    every recorded original handler before returning ``False``. Off the main
    thread installation is an explicit no-op and never calls ``signal.signal``.
    """

    def __init__(self) -> None:
        self._previous: list[tuple[int, Any]] = []
        self._handling = False
        self._defer_depth = 0
        self._pending_shutdown: Optional[GracefulShutdown] = None
        self.received: Optional[GracefulShutdown] = None
        self.install_error: Optional[str] = None

    @property
    def installed_signals(self) -> tuple[int, ...]:
        return tuple(signum for signum, _ in self._previous)

    def install(self) -> bool:
        """Install all required handlers, or none, from the main thread."""
        if threading.current_thread() is not threading.main_thread():
            self.install_error = "not-main-thread"
            return False
        if self._previous:
            return True
        required = (signal.SIGINT, signal.SIGTERM)
        recorded: list[tuple[int, Any]] = []
        try:
            for signum in required:
                recorded.append((signum, signal.getsignal(signum)))
            # Record all originals before installing the first replacement so
            # a signal arriving immediately after installation can still
            # restore the exact previous handler objects.
            self._previous = recorded
            for signum, _previous_handler in recorded:
                signal.signal(signum, self._handle)
        except BaseException as exc:
            self._restore_previous()
            if isinstance(exc, Exception):
                self.install_error = type(exc).__name__
                return False
            # A shutdown signal (or another BaseException) arrived while
            # installing. Handlers are restored above; propagate it unchanged.
            raise
        return True

    def _restore_previous(self) -> None:
        # Enter the one-way handling state before detaching saved handlers so a
        # signal arriving during restoration cannot interrupt it after the
        # saved handlers were discarded.
        self._handling = True
        previous = self._previous
        if not previous:
            self._previous = []
            return
        try:
            for signum, handler in previous:
                try:
                    signal.signal(signum, handler)
                except BaseException:
                    # A signal or handler-restoration failure must not leave
                    # later handlers unrestored or replace an in-flight
                    # shutdown exception.
                    continue
        finally:
            # Detach saved handlers only after restoration has been attempted.
            # Keep the reference in place until this point so it remains
            # recoverable throughout the restoration loop.
            if self._previous is previous:
                self._previous = []

    def restore(self) -> None:
        """Restore the handlers observed at installation time."""
        self._restore_previous()

    @contextmanager
    def defer_first_shutdown(self):
        """Temporarily defer raising the first shutdown signal.

        Used only while dependency imports and the engine handoff run. The
        first SIGINT/SIGTERM is recorded instead of being raised through an
        in-progress Python import (which would remove a partially initialized
        module and could lose the only engine reference). Later signals while
        deferred are ignored. Once the context exits with a pending shutdown,
        all subsequent signals are ignored and the caller must invoke
        ``raise_pending_shutdown`` after the engine reference is owned.
        """
        self._defer_depth += 1
        try:
            yield
        finally:
            if self._pending_shutdown is not None:
                # Latch the one-way handling state while still inside the
                # deferred window so there is no gap in which a later signal
                # could raise before the pending one is delivered.
                self._handling = True
            self._defer_depth -= 1

    def raise_pending_shutdown(self) -> None:
        """Raise the shutdown signal deferred during dependency loading."""
        pending = self._pending_shutdown
        if pending is None:
            return
        self._handling = True
        self._pending_shutdown = None
        raise pending

    def _handle(self, signum: int, frame: Any) -> None:
        if self._handling:
            # A repeated signal during cleanup, disposal, or restoration must
            # not interrupt cleanup or trigger a second shutdown sequence.
            return
        if self._defer_depth > 0:
            # Defer the first shutdown until the in-progress import has
            # completed and its engine reference has been handed to the CLI.
            # Subsequent signals while deferred are ignored.
            if self._pending_shutdown is None:
                shutdown = GracefulShutdown(signum)
                self._pending_shutdown = shutdown
                self.received = shutdown
            return
        self._handling = True
        shutdown = GracefulShutdown(signum)
        self.received = shutdown
        raise shutdown


@dataclass(frozen=True)
class _RuntimeDependencies:
    """Lazily imported database/runtime seams used by a valid invocation."""

    session_factory: Callable[[], Any]
    engine: Any
    build_discovery_runtime: Callable[..., Any]
    discovery_source_not_found_error: type[Exception]
    source_not_discoverable_error: type[Exception]


def _parse_uuid(value: str) -> uuid.UUID:
    try:
        return uuid.UUID(value)
    except (AttributeError, TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(
            "invalid source UUID; expected a UUID string."
        ) from exc


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.cli.discover",
        description=(
            "Run one-shot board discovery for exactly one explicit scope: "
            "one SOURCE_UUID or --all."
        ),
        epilog=(
            "Scope is mandatory: supply either SOURCE_UUID or --all, never "
            "both. --dry-run is a strictly read-only eligibility preview; "
            "eligible=true does not guarantee lease acquisition or discovery "
            "success.\n\n"
            "Exit codes:\n"
            "  0   success (including successful dry-run previews)\n"
            "  1   failed result, cleanup/finalization error, or unexpected error\n"
            "  2   argument/usage error\n"
            "  3   partial result without failure or cleanup error\n"
            "  4   single AlreadyLeased skip, or non-empty batch all skipped\n"
            "  5   missing/not-discoverable source or single inactive/not-found skip\n"
            "  130 interrupted by SIGINT or KeyboardInterrupt\n"
            "  143 interrupted by SIGTERM\n"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        allow_abbrev=False,
    )
    parser.add_argument(
        "source_id",
        nargs="?",
        type=_parse_uuid,
        metavar="SOURCE_UUID",
        help="UUID of the single JobSource to discover (or preview).",
    )
    parser.add_argument(
        "--all",
        dest="all_sources",
        action="store_true",
        help="Discover all eligible active sources (or preview all sources).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "Read-only eligibility preview; no lease, run, fetch, persistence, "
            "or database writes."
        ),
    )
    return parser


def _validate_scope(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    if args.source_id is not None and args.all_sources:
        parser.error("SOURCE_UUID and --all cannot be combined.")
    if args.source_id is None and not args.all_sources:
        parser.error(
            "exactly one scope is required: supply SOURCE_UUID or --all "
            "(also required with --dry-run)."
        )


def _import_database_bindings() -> tuple[Any, Any]:
    """Import the database bindings; importing the module builds the engine."""
    from app.core.database import SessionLocal, engine

    return SessionLocal, engine


def _load_runtime_dependencies() -> _RuntimeDependencies:
    """Import application/database dependencies only after valid parsing.

    The database module is imported last because importing it constructs the
    shared SQLAlchemy engine. Help and usage-error paths never call this
    function. The caller defers the first shutdown signal across this call and
    the subsequent engine handoff, so a signal cannot abort the module import
    after engine creation and before the engine reference is owned by main.
    """

    from app.services.board_discovery_service import (
        DiscoverySourceNotFoundError,
        SourceNotDiscoverableError,
    )
    from app.services.discovery_runtime import build_discovery_runtime

    session_factory, engine = _import_database_bindings()
    return _RuntimeDependencies(
        session_factory=session_factory,
        engine=engine,
        build_discovery_runtime=build_discovery_runtime,
        discovery_source_not_found_error=DiscoverySourceNotFoundError,
        source_not_discoverable_error=SourceNotDiscoverableError,
    )


def _format_optional(value: Optional[object]) -> str:
    if value is None:
        return "-"
    text = str(value)
    return text if text else "-"


def _format_result_line(result: Any) -> str:
    run_token = str(result.run_id) if result.run_id is not None else "-"
    line = (
        f"source {result.source_id}"
        f" provider={_format_optional(result.ats_provider)}"
        f" region={_format_optional(result.api_region)}"
        f" board={_format_optional(result.board_identifier)}"
        f" status={result.status}"
        f" run={run_token}"
        f" fetched={result.fetched}"
        f" inserted={result.inserted}"
        f" updated={result.updated}"
        f" skipped={result.skipped}"
        f" failed={result.failed}"
    )
    if result.error:
        line += f" error={result.error}"
    if result.cleanup_error:
        line += f" cleanup_error={result.cleanup_error}"
    return line


def _format_preview_line(preview: Any) -> str:
    active = "true" if preview.is_active else "false"
    eligible = "true" if preview.eligible else "false"
    return (
        f"source {preview.source_id}"
        f" provider={_format_optional(preview.ats_provider)}"
        f" region={_format_optional(preview.api_region)}"
        f" board={_format_optional(preview.board_identifier)}"
        f" company={_format_optional(preview.company_name)}"
        f" active={active}"
        f" eligible={eligible}"
        f" reason={_format_optional(preview.reason)}"
    )


def _single_result_exit_code(result: Any) -> int:
    if result.cleanup_error:
        return EXIT_FAILURE
    if result.status == "failed":
        return EXIT_FAILURE
    if result.status == "partial":
        return EXIT_PARTIAL
    if result.status == "completed":
        return EXIT_SUCCESS
    if result.status == "skipped":
        if result.error == "AlreadyLeased":
            return EXIT_CONTENTION_OR_ALL_SKIPPED
        if result.error in ("SourceInactive", "SourceNotFound"):
            return EXIT_SOURCE_ERROR
    return EXIT_FAILURE


def _batch_summary_exit_code(summary: Any) -> int:
    results = tuple(summary.results)
    if any(
        result.status == "failed" or result.cleanup_error
        for result in results
    ):
        return EXIT_FAILURE
    if any(result.status == "partial" for result in results):
        return EXIT_PARTIAL
    if not results:
        return EXIT_SUCCESS
    if all(result.status == "skipped" for result in results):
        return EXIT_CONTENTION_OR_ALL_SKIPPED
    if all(
        result.status in ("completed", "skipped") for result in results
    ) and any(result.status == "completed" for result in results):
        return EXIT_SUCCESS
    return EXIT_FAILURE


def _report_missing_source(source_id: Optional[uuid.UUID]) -> int:
    target = f"source {source_id}" if source_id is not None else "requested source"
    print(f"ERROR: {target} was not found.", file=sys.stderr)
    return EXIT_SOURCE_ERROR


def _report_not_discoverable(
    source_id: Optional[uuid.UUID],
) -> int:
    target = f"source {source_id}" if source_id is not None else "requested source"
    print(
        f"ERROR: {target} is not discoverable; required board configuration "
        "is missing or blank.",
        file=sys.stderr,
    )
    return EXIT_SOURCE_ERROR


def _run_single_discovery(
    discovery_service: Any,
    source_id: uuid.UUID,
    dependencies: _RuntimeDependencies,
) -> int:
    not_found_error = dependencies.discovery_source_not_found_error
    not_discoverable_error = dependencies.source_not_discoverable_error
    try:
        result = discovery_service.discover_source(source_id)
    except not_found_error:
        return _report_missing_source(source_id)
    except not_discoverable_error:
        return _report_not_discoverable(source_id)

    print(_format_result_line(result))
    if result.status == "failed" or result.cleanup_error:
        print(_RESULT_PROBLEM_WARNING, file=sys.stderr)
    return _single_result_exit_code(result)


def _run_batch_discovery(discovery_service: Any) -> int:
    summary = discovery_service.discover_active_sources()
    for result in summary.results:
        print(_format_result_line(result))

    completed = sum(
        1 for result in summary.results if result.status == "completed"
    )
    partial = sum(
        1 for result in summary.results if result.status == "partial"
    )
    skipped = sum(
        1 for result in summary.results if result.status == "skipped"
    )
    failed = sum(
        1 for result in summary.results if result.status == "failed"
    )

    print(
        f"batch={summary.batch_id}"
        f" processed={summary.sources_processed}"
        f" completed={completed}"
        f" partial={partial}"
        f" skipped={skipped}"
        f" failed={failed}"
    )
    if not summary.results:
        print("No eligible active sources were selected.")
    if any(
        result.status == "failed" or result.cleanup_error
        for result in summary.results
    ):
        print(_BATCH_PROBLEM_WARNING, file=sys.stderr)
    return _batch_summary_exit_code(summary)


def _run_preview(
    discovery_service: Any,
    source_id: Optional[uuid.UUID],
    dependencies: _RuntimeDependencies,
) -> int:
    not_found_error = dependencies.discovery_source_not_found_error
    not_discoverable_error = dependencies.source_not_discoverable_error
    try:
        if source_id is None:
            summary = discovery_service.preview_discovery()
        else:
            summary = discovery_service.preview_discovery(source_id)
    except not_found_error:
        return _report_missing_source(source_id)
    except not_discoverable_error:
        return _report_not_discoverable(source_id)

    for preview in summary.results:
        print(_format_preview_line(preview))
    print(
        f"preview considered={summary.sources_considered}"
        f" eligible={summary.sources_eligible}"
        f" ineligible={summary.sources_ineligible}"
    )
    print(_DRY_RUN_NOTICE)
    return EXIT_SUCCESS


def _execute(
    args: argparse.Namespace,
    runtime: Any,
    dependencies: _RuntimeDependencies,
) -> int:
    discovery_service = runtime.discovery_service
    if args.dry_run:
        return _run_preview(discovery_service, args.source_id, dependencies)
    if args.all_sources:
        return _run_batch_discovery(discovery_service)
    return _run_single_discovery(
        discovery_service, args.source_id, dependencies
    )


def _classify_shutdown(
    exc: BaseException,
    discovery_service: Any,
    args: argparse.Namespace,
) -> _ShutdownReport:
    """Classify shutdown safety from machine-readable cleanup state only.

    Exception text and exception notes are never inspected. The single source
    of truth is the structured disposition the discovery service attaches to
    the propagating exception.
    """
    disposition = getattr(exc, _CLEANUP_DISPOSITION_ATTRIBUTE, None)
    if disposition is None:
        if args.dry_run:
            # A dry run never acquires a lease and never starts a heartbeat.
            return _ShutdownReport(True, "dry_run")
        if discovery_service is None:
            # The runtime was never built, so no heartbeat can exist.
            return _ShutdownReport(True, "no_runtime")
        # The interruption landed outside the service's cleanup boundary.
        return _ShutdownReport(False, "unknown")
    if bool(getattr(disposition, "disposal_blocked", False)):
        return _ShutdownReport(False, "disposal_blocked")
    if not bool(getattr(disposition, "safe_to_dispose", False)):
        return _ShutdownReport(False, "unknown")
    if bool(getattr(disposition, "issues", ())):
        return _ShutdownReport(True, "cleanup_incomplete")
    return _ShutdownReport(True, "clean")


def _report_shutdown(report: _ShutdownReport) -> None:
    """Print a fixed, sanitized message for one shutdown classification."""
    if report.reason == "clean":
        print(_CLEAN_SHUTDOWN_MESSAGE, file=sys.stderr)
    elif report.reason == "cleanup_incomplete":
        print(_INCOMPLETE_CLEANUP_MESSAGE, file=sys.stderr)
    elif report.reason == "disposal_blocked":
        print(_DISPOSAL_BLOCKED_MESSAGE, file=sys.stderr)
    elif report.reason == "unknown":
        print(_UNKNOWN_CLEANUP_MESSAGE, file=sys.stderr)
    else:
        print(_INTERRUPT_BEFORE_CLEANUP_MESSAGE, file=sys.stderr)


def _heartbeat_safety(discovery_service: Any) -> tuple[bool, Optional[str]]:
    """Establish current heartbeat safety immediately before engine disposal.

    No service instance means no service-owned lease heartbeat can exist. When
    a service exists, only an exact ``False`` from ``has_live_heartbeats()`` is
    accepted. ``True``, any other value, a missing method, or an operational
    ``Exception`` fails closed and reports why disposal was skipped. A shutdown
    signal (``GracefulShutdown`` / ``KeyboardInterrupt``), ``SystemExit``, or
    any other non-``Exception`` ``BaseException`` raised by the liveness check
    propagates unchanged so the finalization boundary can preserve it and skip
    engine disposal. The check is never cached across paths: it is queried at
    disposal time.
    """
    if discovery_service is None:
        return True, "no_service"
    checker = getattr(discovery_service, "has_live_heartbeats", None)
    if not callable(checker):
        return False, "unknown"
    try:
        live = checker()
    except (GracefulShutdown, KeyboardInterrupt):
        raise
    except Exception:
        return False, "unknown"
    if live is False:
        return True, "clear"
    if live is True:
        return False, "live"
    return False, "unknown"


def _disposal_skipped_message(liveness_reason: Optional[str]) -> str:
    if liveness_reason == "live":
        return _DISPOSAL_SKIPPED_LIVE_HEARTBEAT_MESSAGE
    return _DISPOSAL_SKIPPED_UNKNOWN_LIVENESS_MESSAGE


def _base_exception_allows_disposal(exc: BaseException) -> bool:
    """Structured gate for an unexpected propagating BaseException.

    Missing disposition is not approval: ``False`` makes the caller require a
    current fail-closed liveness check instead of trusting the absence. A
    present disposition is honoured exactly as on signal interruptions.
    """
    disposition = getattr(exc, _CLEANUP_DISPOSITION_ATTRIBUTE, None)
    if disposition is None:
        return False
    if bool(getattr(disposition, "disposal_blocked", False)):
        return False
    return bool(getattr(disposition, "safe_to_dispose", False))


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
        _validate_scope(parser, args)
    except KeyboardInterrupt:
        # No runtime dependency, lease, or engine exists on this path.
        print(_INTERRUPT_BEFORE_CLEANUP_MESSAGE, file=sys.stderr)
        return EXIT_INTERRUPTED

    controller = _ShutdownSignalController()
    engine_handle: Any = None
    discovery_service: Any = None
    shutdown: Optional[BaseException] = None
    shutdown_report: Optional[_ShutdownReport] = None
    pending_base_exception: Optional[BaseException] = None
    exit_code = EXIT_FAILURE
    try:
        try:
            # Handlers are installed only after argument validation succeeds,
            # so --help and usage errors never touch process signal state.
            # Installation is all-or-nothing: an incomplete installation must
            # never load runtime or database dependencies.
            if not controller.install():
                print(_SIGNAL_INSTALL_FAILURE_MESSAGE, file=sys.stderr)
                exit_code = EXIT_FAILURE
            else:
                # Defer the first shutdown signal across dependency imports
                # and the engine handoff so an interrupted database module
                # import cannot lose its created engine reference. The engine
                # is assigned before any pending signal is raised.
                with controller.defer_first_shutdown():
                    dependencies = _load_runtime_dependencies()
                    engine_handle = dependencies.engine
                controller.raise_pending_shutdown()
                runtime = dependencies.build_discovery_runtime(
                    session_factory=dependencies.session_factory
                )
                discovery_service = getattr(runtime, "discovery_service", None)
                exit_code = _execute(args, runtime, dependencies)
        except (GracefulShutdown, KeyboardInterrupt) as exc:
            shutdown = exc
            if isinstance(exc, GracefulShutdown):
                exit_code = exc.exit_code
            else:
                exit_code = EXIT_INTERRUPTED
            shutdown_report = _classify_shutdown(
                exc, discovery_service, args
            )
        except Exception as exc:
            print(
                "ERROR: discovery failed unexpectedly "
                f"({type(exc).__name__}).",
                file=sys.stderr,
            )
            exit_code = EXIT_FAILURE
        except BaseException as exc:
            # Never swallow SystemExit or an arbitrary BaseException. Keep the
            # exact object propagating; ``finally`` only inspects safety and
            # cleans up without replacing it.
            pending_base_exception = exc
            raise
    finally:
        try:
            disposal_permitted = False
            require_liveness_check = False
            if engine_handle is not None:
                if shutdown is not None:
                    disposal_permitted = bool(
                        shutdown_report is not None
                        and shutdown_report.disposal_allowed
                    )
                    require_liveness_check = disposal_permitted
                elif pending_base_exception is not None:
                    disposition_allows = _base_exception_allows_disposal(
                        pending_base_exception
                    )
                    disposition_absent = (
                        getattr(
                            pending_base_exception,
                            _CLEANUP_DISPOSITION_ATTRIBUTE,
                            None,
                        )
                        is None
                    )
                    if disposition_absent:
                        # Do not dispose merely because the disposition is
                        # missing; require the current liveness check instead.
                        disposal_permitted = True
                        require_liveness_check = True
                    else:
                        disposal_permitted = disposition_allows
                        require_liveness_check = disposition_allows
                else:
                    # Normal completion or a caught Exception: the current
                    # liveness check is authoritative before disposal.
                    disposal_permitted = True
                    require_liveness_check = True

            liveness_skip_reason: Optional[str] = None
            if (
                engine_handle is not None
                and disposal_permitted
                and require_liveness_check
            ):
                try:
                    safe, liveness_reason = _heartbeat_safety(
                        discovery_service
                    )
                except (GracefulShutdown, KeyboardInterrupt) as exc:
                    # A shutdown signal arrived during the final liveness
                    # check. Safety was not confirmed, so the engine must not
                    # be disposed; classify this as SIGINT/SIGTERM rather
                    # than converting it to a generic failure code.
                    disposal_permitted = False
                    liveness_skip_reason = "unknown"
                    if exit_code == EXIT_SUCCESS:
                        exit_code = (
                            exc.exit_code
                            if isinstance(exc, GracefulShutdown)
                            else EXIT_INTERRUPTED
                        )
                except BaseException:
                    # Liveness safety was not confirmed, so the engine must
                    # not be disposed. If a primary exception or shutdown
                    # signal is already in flight, never let this later
                    # liveness failure replace it. Otherwise emit the
                    # sanitized warning and propagate the exact SystemExit /
                    # BaseException unchanged.
                    disposal_permitted = False
                    liveness_skip_reason = "unknown"
                    if pending_base_exception is None and shutdown is None:
                        print(
                            _disposal_skipped_message(liveness_skip_reason),
                            file=sys.stderr,
                        )
                        raise
                else:
                    if not safe:
                        disposal_permitted = False
                        liveness_skip_reason = liveness_reason
                        if (
                            pending_base_exception is None
                            and exit_code == EXIT_SUCCESS
                        ):
                            exit_code = EXIT_FAILURE

            if shutdown_report is not None:
                if liveness_skip_reason is None:
                    _report_shutdown(shutdown_report)
            if liveness_skip_reason is not None:
                print(
                    _disposal_skipped_message(liveness_skip_reason),
                    file=sys.stderr,
                )

            if (
                engine_handle is not None
                and disposal_permitted
                and require_liveness_check
            ):
                try:
                    engine_handle.dispose()
                except (GracefulShutdown, KeyboardInterrupt) as exc:
                    print(_DISPOSE_INTERRUPTED_MESSAGE, file=sys.stderr)
                    if exit_code == EXIT_SUCCESS:
                        exit_code = (
                            exc.exit_code
                            if isinstance(exc, GracefulShutdown)
                            else EXIT_INTERRUPTED
                        )
                except Exception:
                    print(_DISPOSE_FAILURE_MESSAGE, file=sys.stderr)
                    if exit_code == EXIT_SUCCESS:
                        exit_code = EXIT_FAILURE
                except BaseException:
                    print(_DISPOSE_FAILURE_MESSAGE, file=sys.stderr)
                    if (
                        pending_base_exception is not None
                        or shutdown is not None
                    ):
                        # Never let a disposal failure replace the primary
                        # exception or signal interruption already in flight.
                        if exit_code == EXIT_SUCCESS:
                            exit_code = EXIT_FAILURE
                    else:
                        raise
        finally:
            try:
                controller.restore()
            except (GracefulShutdown, KeyboardInterrupt):
                pass
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
