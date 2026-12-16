"""Operator CLI: synchronize a declarative ATS source manifest into JobSource.

Usage (inside backend container):
    python -m app.cli.sync_sources --manifest data/sources/manifest.json
    python -m app.cli.sync_sources --manifest data/sources/manifest.json --dry-run

Exit codes:
    0  success
    1  validation / manifest error or failed synchronization (no writes persisted)
    2  usage error (argparse)
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from app.core.database import SessionLocal
from app.services.source_registry import (
    SourceRegistration,
    SourceRegistryError,
    SourceRegistryService,
    validate_registration,
)


def _read_manifest_text(path: Path) -> str:
    """Read the manifest file, translating read/decode errors into
    SourceRegistryError with sanitized messages.

    The original exception text is deliberately not interpolated: it can
    contain filesystem paths or other environment details.
    """
    if not path.exists() or not path.is_file():
        raise SourceRegistryError(f"Manifest not found: {path}")

    try:
        return path.read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise SourceRegistryError(
            "Manifest is not valid UTF-8 encoded JSON."
        ) from exc
    except OSError as exc:
        raise SourceRegistryError("Manifest could not be read.") from exc


def _parse_manifest_json(raw_text: str) -> object:
    try:
        return json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise SourceRegistryError("Manifest is not valid JSON.") from exc


def _load_manifest(path: Path) -> list[SourceRegistration]:
    raw_text = _read_manifest_text(path)
    raw = _parse_manifest_json(raw_text)

    if not isinstance(raw, dict) or "sources" not in raw:
        raise SourceRegistryError(
            "Manifest root must be a JSON object with a 'sources' array."
        )
    sources = raw["sources"]
    if not isinstance(sources, list):
        raise SourceRegistryError("Manifest 'sources' must be a JSON array.")

    registrations: list[SourceRegistration] = []
    for idx, item in enumerate(sources):
        if not isinstance(item, dict):
            raise SourceRegistryError(
                f"Manifest entry [{idx}] must be a JSON object."
            )
        try:
            reg = SourceRegistration(
                ats_provider=item["ats_provider"],
                company_name=item["company_name"],
                board_identifier=item["board_identifier"],
                api_region=item.get("api_region", "global"),
                careers_url=item.get("careers_url"),
                is_active=item.get("is_active"),
            )
        except KeyError as exc:
            raise SourceRegistryError(
                f"Manifest entry [{idx}] missing required field {exc}."
            ) from exc
        # Strict runtime validation (types + values) via the registry service.
        validate_registration(reg)
        registrations.append(reg)
    return registrations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="sync_sources",
        description="Idempotently synchronize a declarative ATS source manifest.",
    )
    parser.add_argument(
        "--manifest",
        required=True,
        type=Path,
        help="Path to a JSON manifest file with a 'sources' array.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and report planned actions without writing.",
    )
    args = parser.parse_args(argv)

    try:
        registrations = _load_manifest(args.manifest)
    except SourceRegistryError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    session = SessionLocal()
    try:
        service = SourceRegistryService(session)
        result = service.sync_manifest(registrations, dry_run=args.dry_run)
    except SourceRegistryError as exc:
        session.rollback()
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    except Exception:
        # Never print raw driver, credential, connection-string or SQL
        # diagnostics. A single fixed, sanitized message is emitted.
        session.rollback()
        print(
            "ERROR: synchronization failed; no changes were persisted.",
            file=sys.stderr,
        )
        return 1
    finally:
        session.close()

    prefix = "[DRY RUN] " if result.dry_run else ""
    print(
        f"{prefix}Created: {result.created}, Updated: {result.updated}, "
        f"Unchanged: {result.unchanged}"
    )
    for line in result.entries:
        print(f"  {prefix}{line}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
