"""One-shot operator CLI for broker-backed source dispatch.

Usage:
    python -m app.cli.dispatch_sources
    python -m app.cli.dispatch_sources --limit 1

Exit codes:
    0  normal empty batch or all published items
    1  ambiguous, rejected, failed, guard, stop, or unexpected outcome
    2  invalid argument or configuration
    130 KeyboardInterrupt
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from typing import Any, Callable, Optional, Sequence

EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_ARGUMENT_ERROR = 2
EXIT_INTERRUPTED = 130

_UNEXPECTED = "ERROR: source dispatch failed unexpectedly."
_DISPOSE_FAILURE = "WARNING: failed to dispose the database engine; primary outcome was preserved."
_INTERRUPTED = "Interrupted: source dispatch stopped."


@dataclass(frozen=True)
class _RuntimeDependencies:
    engine: Any
    publisher_cls: type[Any]
    celery_app: Any
    service_factory: Callable[..., Any]


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise _ArgumentError(message)


class _ArgumentError(Exception):
    pass


def _positive_integer(value: str) -> int:
    try:
        parsed = int(value, 10)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("limit must be a positive integer.") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("limit must be a positive integer.")
    return parsed


def _build_parser() -> argparse.ArgumentParser:
    parser = _ArgumentParser(
        prog="python -m app.cli.dispatch_sources",
        description="Claim and publish discovery sources once.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        allow_abbrev=False,
    )
    parser.add_argument("--limit", default=None, type=_positive_integer, metavar="N")
    return parser


def _load_runtime_dependencies() -> _RuntimeDependencies:
    engine = None
    try:
        from app.core.database import engine as app_engine
        engine = app_engine
        from app.worker.celery_app import celery_app
        from app.worker.dispatch_publisher import (
            CeleryDispatchPublisher,
            build_source_dispatch_service,
        )
        return _RuntimeDependencies(
            engine=app_engine,
            publisher_cls=CeleryDispatchPublisher,
            celery_app=celery_app,
            service_factory=build_source_dispatch_service,
        )
    except KeyboardInterrupt:
        if engine is not None:
            try:
                engine.dispose()
            except Exception:
                pass
        raise
    except Exception:
        if engine is not None:
            try:
                engine.dispose()
            except Exception:
                pass
        raise


def _print_summary(summary: object) -> None:
    print(
        f"batch_id={getattr(summary, 'batch_id', 'unknown')} "
        f"requested_limit={getattr(summary, 'requested_limit', 0)} "
        f"claimed_count={getattr(summary, 'claimed_count', 0)} "
        f"stopped_reason={getattr(summary, 'stopped_reason', None) or 'none'}"
    )
    for item in getattr(summary, "items", ()) or ():
        fields = [
            f"source_id={getattr(item, 'source_id', 'unknown')}",
            f"dispatch_version={getattr(item, 'dispatch_version', 0)}",
            f"status={getattr(item, 'status', 'unknown')}",
        ]
        for name in ("mark_status", "release_status", "error"):
            value = getattr(item, name, None)
            if value is not None:
                fields.append(f"{name}={value}")
        print("item " + " ".join(fields))


def _summary_exit_code(summary: object) -> int:
    items = getattr(summary, "items", ()) or ()
    if not items:
        return 0 if getattr(summary, "stopped_reason", None) in (None, "none") else 1
    for item in items:
        if getattr(item, "mark_status", None) == "already_released":
            return 1
        if getattr(item, "status", None) != "published":
            return 1
    return 0 if getattr(summary, "stopped_reason", None) in (None, "none") else 1


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except _ArgumentError as exc:
        parser.print_usage(sys.stderr)
        print(f"{parser.prog}: error: {exc}", file=sys.stderr)
        return EXIT_ARGUMENT_ERROR
    except SystemExit as exc:
        return EXIT_SUCCESS if exc.code == 0 else EXIT_ARGUMENT_ERROR

    try:
        from app.core.config import settings

        default_limit = getattr(settings, "DISCOVERY_DISPATCH_BATCH_LIMIT", 1)
        max_limit = getattr(settings, "DISCOVERY_DISPATCH_MAX_LIMIT", 10)
        if isinstance(default_limit, bool) or not isinstance(default_limit, int) or default_limit <= 0:
            parser.print_usage(sys.stderr)
            print("dispatch_sources: error: invalid configured default limit", file=sys.stderr)
            return EXIT_ARGUMENT_ERROR
        if isinstance(max_limit, bool) or not isinstance(max_limit, int) or max_limit <= 0:
            parser.print_usage(sys.stderr)
            print("dispatch_sources: error: invalid configured maximum limit", file=sys.stderr)
            return EXIT_ARGUMENT_ERROR
        if args.limit is None and default_limit > max_limit:
            parser.print_usage(sys.stderr)
            print(
                "dispatch_sources: error: configured default limit exceeds configured maximum",
                file=sys.stderr,
            )
            return EXIT_ARGUMENT_ERROR
        limit = args.limit if args.limit is not None else default_limit
        if limit > max_limit:
            parser.print_usage(sys.stderr)
            print(
                f"dispatch_sources: error: limit must not exceed configured maximum ({max_limit})",
                file=sys.stderr,
            )
            return EXIT_ARGUMENT_ERROR
    except SystemExit:
        return EXIT_ARGUMENT_ERROR
    except Exception:
        print("ERROR: could not validate dispatch limit configuration.", file=sys.stderr)
        return EXIT_ARGUMENT_ERROR

    try:
        deps = _load_runtime_dependencies()
    except KeyboardInterrupt:
        print(_INTERRUPTED, file=sys.stderr)
        return EXIT_INTERRUPTED
    except Exception:
        print(_UNEXPECTED, file=sys.stderr)
        return EXIT_FAILURE

    try:
        service = deps.service_factory()
        publisher = deps.publisher_cls(deps.celery_app)
        summary = service.dispatch_batch(limit, publisher)
        _print_summary(summary)
        exit_code = _summary_exit_code(summary)
    except KeyboardInterrupt:
        print(_INTERRUPTED, file=sys.stderr)
        exit_code = EXIT_INTERRUPTED
    except Exception:
        print(_UNEXPECTED, file=sys.stderr)
        exit_code = EXIT_FAILURE
    finally:
        try:
            deps.engine.dispose()
        except Exception:
            print(_DISPOSE_FAILURE, file=sys.stderr)
            if exit_code == EXIT_SUCCESS:
                exit_code = EXIT_FAILURE
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
