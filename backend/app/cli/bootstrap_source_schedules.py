"""Dry-run-by-default, bounded legacy source schedule bootstrap."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import sys
from typing import Optional, Sequence


EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_ARGUMENT_ERROR = 2


def _aware_datetime(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(
            "rollout start must be an ISO-8601 timestamp."
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError(
            "rollout start must include a timezone offset or Z."
        )
    return parsed.astimezone(timezone.utc)


def _positive_integer(value: str) -> int:
    try:
        parsed = int(value, 10)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("value must be a positive integer.") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("value must be a positive integer.")
    return parsed


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.cli.bootstrap_source_schedules",
        description=(
            "Inspect or initialize one bounded page of active legacy sources "
            "whose next_discovery_at is NULL."
        ),
        allow_abbrev=False,
    )
    parser.add_argument("--rollout-start-at", required=True, type=_aware_datetime)
    parser.add_argument(
        "--spread-window-seconds",
        required=True,
        type=_positive_integer,
    )
    parser.add_argument("--limit", default=100, type=_positive_integer)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Persist this page; without this option the command is read-only.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return EXIT_SUCCESS if exc.code == 0 else EXIT_ARGUMENT_ERROR

    if args.limit > 500:
        print("bootstrap_source_schedules: error: limit must not exceed 500.", file=sys.stderr)
        return EXIT_ARGUMENT_ERROR

    engine = None
    exit_code = EXIT_FAILURE
    try:
        from app.core.database import SessionLocal, engine as app_engine
        from app.services.legacy_schedule_bootstrap import (
            bootstrap_legacy_schedules,
        )

        engine = app_engine
        summary = bootstrap_legacy_schedules(
            SessionLocal,
            rollout_start_at=args.rollout_start_at,
            spread_window_seconds=args.spread_window_seconds,
            limit=args.limit,
            apply=args.apply,
        )
        print(
            f"mode={'apply' if args.apply else 'dry-run'}"
            f" processed={summary.processed}"
            f" initialized={summary.initialized}"
            f" skipped_inactive={summary.skipped_inactive}"
            f" remaining_active={summary.remaining_active}"
        )
        for provider, counts in sorted(summary.provider_counts.items()):
            print(
                f"provider={provider}"
                f" candidates={counts['candidates']}"
                f" initialized={counts['initialized']}"
                f" skipped_inactive={counts['skipped_inactive']}"
            )
        exit_code = EXIT_SUCCESS
    except Exception as exc:
        print(
            "ERROR: source schedule bootstrap failed "
            f"({type(exc).__name__}).",
            file=sys.stderr,
        )
        exit_code = EXIT_FAILURE
    finally:
        if engine is not None:
            try:
                engine.dispose()
            except Exception:
                print(
                    "WARNING: failed to dispose the database engine.",
                    file=sys.stderr,
                )
                if exit_code == EXIT_SUCCESS:
                    exit_code = EXIT_FAILURE
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
