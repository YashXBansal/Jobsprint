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
SQLAlchemy engine exactly once after execution starts.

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
    130  keyboard interruption (KeyboardInterrupt)

``eligible=true`` in preview output only means that the source is active and
has complete board configuration; it does not establish lease availability or
guarantee discovery success.  Keyboard interruption does not attempt graceful
lease release; any in-flight run may remain running and its lease recovers
after TTL expiry via existing fencing.
"""

from __future__ import annotations

import argparse
import sys
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Optional, Sequence


EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_PARTIAL = 3
EXIT_CONTENTION_OR_ALL_SKIPPED = 4
EXIT_SOURCE_ERROR = 5
EXIT_INTERRUPTED = 130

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
_INTERRUPT_MESSAGE = (
    "Interrupted: discovery stopped without graceful lease release. An "
    "in-flight run may remain running and its lease will recover after TTL "
    "expiry via existing fencing."
)
_DRY_RUN_NOTICE = (
    "Read-only eligibility preview: no lease was acquired or inspected, no "
    "run was created, no connector fetch was performed, and no database "
    "writes were made. eligible=true only means the source is active with "
    "complete board configuration; lease availability and discovery success "
    "are not guaranteed."
)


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
            "  130 interrupted (KeyboardInterrupt)\n"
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


def _load_runtime_dependencies() -> _RuntimeDependencies:
    """Import application/database dependencies only after valid parsing.

    The database module is imported last because importing it constructs the
    shared SQLAlchemy engine.  Help and usage-error paths never call this
    function.
    """

    from app.services.board_discovery_service import (
        DiscoverySourceNotFoundError,
        SourceNotDiscoverableError,
    )
    from app.services.discovery_runtime import build_discovery_runtime
    from app.core.database import SessionLocal, engine

    return _RuntimeDependencies(
        session_factory=SessionLocal,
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


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    _validate_scope(parser, args)

    engine_handle = None
    exit_code = EXIT_FAILURE
    try:
        try:
            dependencies = _load_runtime_dependencies()
            engine_handle = dependencies.engine
            runtime = dependencies.build_discovery_runtime(
                session_factory=dependencies.session_factory
            )
            exit_code = _execute(args, runtime, dependencies)
        except KeyboardInterrupt:
            print(_INTERRUPT_MESSAGE, file=sys.stderr)
            exit_code = EXIT_INTERRUPTED
        except Exception as exc:
            print(
                "ERROR: discovery failed unexpectedly "
                f"({type(exc).__name__}).",
                file=sys.stderr,
            )
            exit_code = EXIT_FAILURE
    finally:
        if engine_handle is not None:
            try:
                engine_handle.dispose()
            except KeyboardInterrupt:
                print(_INTERRUPT_MESSAGE, file=sys.stderr)
                if exit_code == EXIT_SUCCESS:
                    exit_code = EXIT_INTERRUPTED
            except Exception:
                print(_DISPOSE_FAILURE_MESSAGE, file=sys.stderr)
                if exit_code == EXIT_SUCCESS:
                    exit_code = EXIT_FAILURE
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
