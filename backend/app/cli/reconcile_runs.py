"""One-shot operator CLI for stale DiscoveryRun reconciliation.

Usage (inside the backend environment):
    python -m app.cli.reconcile_runs <SOURCE_UUID> --stale-before 2026-12-21T10:00:00Z
    python -m app.cli.reconcile_runs --all --stale-before 2026-12-21T10:00:00Z

Exactly one execution scope is required: one ``SOURCE_UUID`` or ``--all``.
``--stale-before`` is mandatory and must be a timezone-aware ISO-8601
timestamp (normalized to UTC). Optional ``--limit`` (default 100, range 1-500)
and paired ``--cursor-started-at`` / ``--cursor-run-id`` bound pagination to a
single page; this CLI never loops automatically across pages.

Argument parsing and validation happen before the database or service modules
are imported. The CLI constructs ``DiscoveryRunReconciliationService`` directly
with ``SessionLocal`` and disposes the SQLAlchemy engine at most once.

Exit codes:
    0    no failed or deferred candidates (including empty and skipped-only)
    1    one or more failed candidates, unexpected error, or engine-disposal
         failure after an otherwise successful result
    2    argument/usage error (argparse; no database import)
    3    one or more deferred candidates and no failed candidates
    130  keyboard interruption (KeyboardInterrupt)
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import sys
from typing import Any, Callable, Optional, Sequence
import uuid


EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_PARTIAL = 3
EXIT_INTERRUPTED = 130

DEFAULT_LIMIT = 100
MIN_LIMIT = 1
MAX_LIMIT = 500

_DISPOSE_FAILURE_MESSAGE = (
    "WARNING: failed to dispose the database engine; primary outcome was "
    "preserved where present."
)
_DISPOSE_INTERRUPTED_MESSAGE = (
    "WARNING: database engine disposal was interrupted; primary outcome was "
    "preserved where present."
)
_INTERRUPT_MESSAGE = "Interrupted: reconciliation stopped."
_FAILED_WARNING_MESSAGE = (
    "WARNING: one or more candidate runs failed reconciliation; see items above."
)
_DEFERRED_WARNING_MESSAGE = (
    "WARNING: one or more candidate runs were deferred; see items above."
)
_EMPTY_MESSAGE = "No matching stale running runs were found."


@dataclass(frozen=True)
class _RuntimeDependencies:
    """Lazily imported database and reconciliation-service bindings."""

    session_factory: Callable[[], Any]
    engine: Any
    service_cls: type[Any]
    cursor_cls: type[Any]


def _parse_uuid(value: str) -> uuid.UUID:
    try:
        return uuid.UUID(value)
    except (AttributeError, TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(
            "invalid UUID; expected a UUID string."
        ) from exc


def _parse_aware_datetime(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(
            "invalid ISO-8601 timestamp."
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError(
            "timestamp must be timezone-aware (include offset or 'Z')."
        )
    return parsed.astimezone(timezone.utc)


def _parse_limit(value: str) -> int:
    try:
        parsed = int(value, 10)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(
            f"limit must be an integer between {MIN_LIMIT} and {MAX_LIMIT}."
        ) from exc
    if not MIN_LIMIT <= parsed <= MAX_LIMIT:
        raise argparse.ArgumentTypeError(
            f"limit must be an integer between {MIN_LIMIT} and {MAX_LIMIT}."
        )
    return parsed


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.cli.reconcile_runs",
        description=(
            "Reconcile one bounded page of stale running DiscoveryRun rows "
            "for exactly one explicit scope: one SOURCE_UUID or --all."
        ),
        epilog=(
            "Scope is mandatory: supply either SOURCE_UUID or --all, never "
            "both. Cursor arguments must either both be supplied or both be "
            "omitted.\n\n"
            "Exit codes:\n"
            "  0   no failed or deferred candidates (including empty/skipped-only)\n"
            "  1   failed candidate(s), unexpected error, or disposal failure\n"
            "  2   argument/usage error\n"
            "  3   deferred candidate(s) and no failed candidates\n"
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
        help="UUID of the single JobSource whose stale runs to reconcile.",
    )
    parser.add_argument(
        "--all",
        dest="all_sources",
        action="store_true",
        help="Reconcile stale runs across all sources.",
    )
    parser.add_argument(
        "--stale-before",
        required=True,
        type=_parse_aware_datetime,
        metavar="ISO_TIMESTAMP",
        help="Required timezone-aware ISO-8601 cutoff timestamp (normalized to UTC).",
    )
    parser.add_argument(
        "--limit",
        default=DEFAULT_LIMIT,
        type=_parse_limit,
        metavar="N",
        help=f"Maximum candidates to inspect in this page (default {DEFAULT_LIMIT}, range {MIN_LIMIT}-{MAX_LIMIT}).",
    )
    parser.add_argument(
        "--cursor-started-at",
        default=None,
        type=_parse_aware_datetime,
        metavar="ISO_TIMESTAMP",
        help="Timezone-aware ISO-8601 started_at of the previous page cursor.",
    )
    parser.add_argument(
        "--cursor-run-id",
        default=None,
        type=_parse_uuid,
        metavar="UUID",
        help="UUID of the run_id from the previous page cursor.",
    )
    return parser


def _validate_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    if args.source_id is not None and args.all_sources:
        parser.error("SOURCE_UUID and --all cannot be combined.")
    if args.source_id is None and not args.all_sources:
        parser.error(
            "exactly one scope is required: supply SOURCE_UUID or --all."
        )
    has_cursor_ts = args.cursor_started_at is not None
    has_cursor_id = args.cursor_run_id is not None
    if has_cursor_ts != has_cursor_id:
        parser.error(
            "--cursor-started-at and --cursor-run-id must be supplied together."
        )


def _load_runtime_dependencies() -> _RuntimeDependencies:
    """Import service and database modules only after valid argument parsing.

    The database module is imported last because importing it constructs the
    shared SQLAlchemy engine. Help and usage-error paths never call this
    function.
    """
    from app.services.discovery_run_reconciliation_service import (
        DiscoveryRunReconciliationCursor,
        DiscoveryRunReconciliationService,
    )
    from app.core.database import SessionLocal, engine

    return _RuntimeDependencies(
        session_factory=SessionLocal,
        engine=engine,
        service_cls=DiscoveryRunReconciliationService,
        cursor_cls=DiscoveryRunReconciliationCursor,
    )


def _format_utc(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.isoformat()


def _format_item_line(item: Any) -> str:
    return (
        f"run {item.run_id}"
        f" source={item.source_id}"
        f" disposition={item.disposition}"
        f" reason={item.reason}"
    )


def _summary_exit_code(summary: Any) -> int:
    if summary.failed_count > 0:
        return EXIT_FAILURE
    if summary.deferred_count > 0:
        return EXIT_PARTIAL
    return EXIT_SUCCESS


def _execute(
    args: argparse.Namespace, dependencies: _RuntimeDependencies
) -> int:
    cursor = None
    if args.cursor_started_at is not None and args.cursor_run_id is not None:
        cursor = dependencies.cursor_cls(
            started_at=args.cursor_started_at,
            run_id=args.cursor_run_id,
        )

    service = dependencies.service_cls(
        session_factory=dependencies.session_factory
    )
    summary = service.reconcile_stale_runs(
        stale_before=args.stale_before,
        limit=args.limit,
        cursor=cursor,
        source_id=args.source_id,
    )

    scope = str(args.source_id) if args.source_id is not None else "all"
    for item in summary.items:
        print(_format_item_line(item))
    print(
        f"scope={scope}"
        f" stale_before={_format_utc(summary.stale_before)}"
        f" candidates={summary.candidate_count}"
        f" reconciled={summary.reconciled_count}"
        f" deferred={summary.deferred_count}"
        f" skipped={summary.skipped_count}"
        f" failed={summary.failed_count}"
    )
    if summary.candidate_count == 0:
        print(_EMPTY_MESSAGE)
    if summary.next_cursor is not None:
        print(
            f"next_cursor started_at={_format_utc(summary.next_cursor.started_at)}"
            f" run_id={summary.next_cursor.run_id}"
        )

    if summary.failed_count > 0:
        print(_FAILED_WARNING_MESSAGE, file=sys.stderr)
    elif summary.deferred_count > 0:
        print(_DEFERRED_WARNING_MESSAGE, file=sys.stderr)
    return _summary_exit_code(summary)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
        _validate_args(parser, args)
    except KeyboardInterrupt:
        print(_INTERRUPT_MESSAGE, file=sys.stderr)
        return EXIT_INTERRUPTED

    engine_handle: Any = None
    exit_code = EXIT_FAILURE
    interrupted = False
    pending_base_exception: Optional[BaseException] = None
    try:
        try:
            dependencies = _load_runtime_dependencies()
            engine_handle = dependencies.engine
            exit_code = _execute(args, dependencies)
        except KeyboardInterrupt:
            interrupted = True
            print(_INTERRUPT_MESSAGE, file=sys.stderr)
            exit_code = EXIT_INTERRUPTED
        except Exception as exc:
            print(
                "ERROR: reconciliation failed unexpectedly "
                f"({type(exc).__name__}).",
                file=sys.stderr,
            )
            exit_code = EXIT_FAILURE
        except BaseException as exc:
            pending_base_exception = exc
            raise
    finally:
        if engine_handle is not None:
            try:
                engine_handle.dispose()
            except KeyboardInterrupt:
                print(_DISPOSE_INTERRUPTED_MESSAGE, file=sys.stderr)
                if pending_base_exception is None and exit_code == EXIT_SUCCESS:
                    exit_code = EXIT_INTERRUPTED
            except Exception:
                print(_DISPOSE_FAILURE_MESSAGE, file=sys.stderr)
                if pending_base_exception is None and exit_code == EXIT_SUCCESS:
                    exit_code = EXIT_FAILURE
            except BaseException:
                print(_DISPOSE_FAILURE_MESSAGE, file=sys.stderr)
                if (
                    pending_base_exception is not None
                    or interrupted
                    or exit_code != EXIT_SUCCESS
                ):
                    if exit_code == EXIT_SUCCESS:
                        exit_code = EXIT_FAILURE
                else:
                    raise
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
