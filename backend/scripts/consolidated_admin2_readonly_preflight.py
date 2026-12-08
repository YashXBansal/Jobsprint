from __future__ import annotations

import json
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from sqlalchemy import or_, text

from app.services.geonames import admin2_database_audit as admin2_db_audit
from app.services.geonames import city_database_audit as city_db_audit
from app.services.geonames import admin1_fallbacks
from app.services.geonames.manifest import load_manifest
from app.services.geonames.parsers import (
    parse_admin1_divisions,
    parse_admin2_divisions,
    parse_populated_places,
)
from app.services.geonames.populated_place_policy import (
    CITY_IMPORT_FEATURE_CODES,
    DEFERRED_POPULATED_PLACE_FEATURE_CODES,
)
from app.core.database import SessionLocal
from app.models.job import GeographicPlace


AUDIT_DIRECTORY = Path("/app/data/geonames/admin2-audit")
BASELINE_CITIES = AUDIT_DIRECTORY / "cities500-base-2026-12-07.zip"
REPORT_DIRECTORY = AUDIT_DIRECTORY / "reports"
BATCH_SIZE = 500
EXPECTED_PRODUCTION_SNAPSHOT = "geonames-reference-2026-12-07"
EXPECTED_AUDIT_SNAPSHOT = "geonames-admin2-audit-2026-12-08"


def enum_value(value: Any) -> str:
    return str(getattr(value, "value", value)).lower()


def is_both_identifiers_same_row(value: Any) -> bool:
    return (
        enum_value(value) == "both_identifiers_same_row"
        or getattr(value, "name", "") == "BOTH_IDENTIFIERS_SAME_ROW"
    )


def normalize_fallback_key(raw_key: Any) -> tuple[str, str] | None:
    """Normalize known two-part fallback keys without fuzzy matching."""
    if isinstance(raw_key, tuple) and len(raw_key) == 2:
        return str(raw_key[0]), str(raw_key[1])

    if isinstance(raw_key, str):
        value = raw_key.strip()
        for separator in (".", ":", "/", "|", ",", " "):
            parts = [part.strip() for part in value.split(separator)]
            if len(parts) == 2 and all(parts):
                return parts[0], parts[1]

    return None


def summarize_collision(identity_rows: list[Any], geoname_rows: list[Any]) -> str:
    identity_ids = {str(row.id) for row in identity_rows}
    geoname_ids = {str(row.id) for row in geoname_rows}

    if not identity_ids and not geoname_ids:
        return "no_match"
    if identity_ids and not geoname_ids:
        return "identity_only"
    if geoname_ids and not identity_ids:
        return "geonames_id_only"
    if identity_ids == geoname_ids and len(identity_ids) == 1:
        return "both_identifiers_same_row"
    if identity_ids & geoname_ids:
        return "multiple_or_partial_overlap"
    return "split_brain"


def main() -> None:
    REPORT_DIRECTORY.mkdir(parents=True, exist_ok=True)

    # Source manifests establish the two snapshots being compared.
    production_manifest = load_manifest()
    audit_manifest = load_manifest(AUDIT_DIRECTORY / "manifest.json")

    if production_manifest.snapshot_id != EXPECTED_PRODUCTION_SNAPSHOT:
        raise RuntimeError(
            "Unexpected production city/Admin1 snapshot: "
            f"{production_manifest.snapshot_id!r}"
        )
    if audit_manifest.snapshot_id != EXPECTED_AUDIT_SNAPSHOT:
        raise RuntimeError(
            f"Unexpected Admin2 audit snapshot: {audit_manifest.snapshot_id!r}"
        )

    # Load and validate all reference source records before opening the DB
    # transaction. These operations are filesystem reads only.
    with parse_admin1_divisions(
        AUDIT_DIRECTORY / "admin1CodesASCII.txt"
    ) as records:
        admin1_records = list(records)

    with parse_admin2_divisions(
        AUDIT_DIRECTORY / "admin2Codes.txt"
    ) as records:
        admin2_records = list(records)

    admin1_by_key = {
        (record.country_code, record.admin1_code): record
        for record in admin1_records
    }
    if len(admin1_by_key) != len(admin1_records):
        raise RuntimeError("Duplicate Admin1 source composite keys.")

    admin2_by_identity = {
        f"geoname:{record.geoname_id}": record
        for record in admin2_records
    }
    admin2_ids = {record.geoname_id for record in admin2_records}
    if len(admin2_by_identity) != len(admin2_records):
        raise RuntimeError("Duplicate prospective Admin2 identity keys.")
    if len(admin2_ids) != len(admin2_records):
        raise RuntimeError("Duplicate prospective Admin2 GeoNames IDs.")

    admin2_parent_keys = {
        (record.country_code, record.admin1_code)
        for record in admin2_records
    }
    for record in admin2_records:
        parent_key = (record.country_code, record.admin1_code)
        if parent_key not in admin1_by_key:
            raise RuntimeError(
                f"Unresolved source Admin1 parent for Admin2 {record.code}"
            )

    city_records = []
    raw_city_count = 0
    deferred_city_count = 0
    unclassified_feature_codes: Counter[str] = Counter()

    with parse_populated_places(BASELINE_CITIES) as records:
        for city in records:
            raw_city_count += 1
            if city.feature_code in DEFERRED_POPULATED_PLACE_FEATURE_CODES:
                deferred_city_count += 1
                continue
            if city.feature_code not in CITY_IMPORT_FEATURE_CODES:
                unclassified_feature_codes[city.feature_code] += 1
                continue
            city_records.append(city)

    if unclassified_feature_codes:
        raise RuntimeError(
            "Unclassified populated-place feature codes: "
            f"{dict(unclassified_feature_codes)}"
        )
    if len(city_records) != 226697:
        raise RuntimeError(
            f"Expected 226697 eligible baseline cities; got {len(city_records)}"
        )
    if raw_city_count != 237728 or deferred_city_count != 11031:
        raise RuntimeError(
            "Unexpected baseline source census: "
            f"total={raw_city_count}, deferred={deferred_city_count}"
        )

    city_country_codes = {city.country_code for city in city_records}
    admin2_country_codes = {record.country_code for record in admin2_records}
    additional_country_codes = city_country_codes | admin2_country_codes
    if len(city_country_codes) != 246:
        raise RuntimeError(
            f"Expected 246 city country codes; got {len(city_country_codes)}"
        )

    city_admin1_keys = {
        (city.country_code, city.admin1_code)
        for city in city_records
        if city.admin1_code is not None
        and (city.country_code, city.admin1_code) in admin1_by_key
    }
    if len(city_admin1_keys) != 3784:
        raise RuntimeError(
            f"Expected 3784 city-referenced source Admin1 keys; "
            f"got {len(city_admin1_keys)}"
        )
    if len(admin2_parent_keys) != 2812:
        raise RuntimeError(
            f"Expected 2812 distinct Admin2 parent keys; "
            f"got {len(admin2_parent_keys)}"
        )

    raw_fallbacks = admin1_fallbacks.ADMIN1_COUNTRY_FALLBACKS
    fallback_keys: set[tuple[str, str]] = set()
    malformed_fallback_keys = []
    for raw_key in raw_fallbacks:
        normalized = normalize_fallback_key(raw_key)
        if normalized is None:
            malformed_fallback_keys.append(repr(raw_key))
        else:
            fallback_keys.add(normalized)
    if malformed_fallback_keys:
        raise RuntimeError(
            "Could not normalize fallback key(s) without guessing: "
            f"{malformed_fallback_keys}"
        )

    session = SessionLocal()
    transaction_read_only = None
    transaction_isolation = None
    pending_changes = None
    output_summary: dict[str, Any] = {}

    try:
        # This must be the first statement in the transaction.
        session.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        )
        transaction_read_only = session.execute(
            text("SHOW transaction_read_only")
        ).scalar_one()
        transaction_isolation = session.execute(
            text("SHOW transaction_isolation")
        ).scalar_one()

        if str(transaction_read_only).lower() != "on":
            raise RuntimeError(
                f"Database transaction is not read-only: {transaction_read_only!r}"
            )
        if str(transaction_isolation).lower() != "repeatable read":
            raise RuntimeError(
                "Unexpected transaction isolation: "
                f"{transaction_isolation!r}"
            )

        # Both raw audit functions receive this exact same session.
        admin1_report = admin2_db_audit.audit_admin1_database_rows(
            session,
            admin1_records,
            batch_size=BATCH_SIZE,
            additional_country_codes=additional_country_codes,
        )

        admin1_db_by_key = {
            (entry.source.country_code, entry.source.admin1_code): entry
            for entry in admin1_report.admin1_entries
        }
        country_db_by_code = {
            entry.country_code: entry
            for entry in admin1_report.country_entries
        }

        def require_admin1_parent(key: tuple[str, str], purpose: str) -> Any:
            entry = admin1_db_by_key.get(key)
            if entry is None:
                raise RuntimeError(f"Missing DB audit entry for Admin1 {key} ({purpose})")
            if not is_both_identifiers_same_row(entry.match_status):
                raise RuntimeError(
                    f"Admin1 {key} does not match by both identifiers: "
                    f"{entry.match_status} ({purpose})"
                )
            if entry.unique_candidate_row_id is None:
                raise RuntimeError(f"Admin1 {key} has no unique candidate row ({purpose})")
            if entry.structural_issues:
                raise RuntimeError(
                    f"Admin1 {key} has structural issues ({purpose}): "
                    f"{entry.structural_issues}"
                )
            return entry

        def require_country_parent(country_code: str, purpose: str) -> Any:
            entry = country_db_by_code.get(country_code)
            if entry is None:
                raise RuntimeError(
                    f"Missing country DB audit entry for {country_code} ({purpose})"
                )
            if entry.canonical_country_row_id is None or entry.issues:
                raise RuntimeError(
                    f"Country {country_code} failed DB parent audit ({purpose}): "
                    f"{entry.issues}"
                )
            return entry

        # Verify every distinct Admin1 parent referenced by Admin2 records.
        for key in sorted(admin2_parent_keys):
            require_admin1_parent(key, "Admin2 district parent")

        # Verify every distinct source Admin1 parent required by baseline cities.
        for key in sorted(city_admin1_keys):
            require_admin1_parent(key, "baseline city parent")

        # Verify all 246 city countries; also covers all Admin2 source countries.
        for country_code in sorted(city_country_codes | admin2_country_codes):
            require_country_parent(country_code, "city/Admin2 country parent")

        # Resolve every city to the exact expected DB parent row using the
        # same ordered policy used by the existing source/import rules.
        from app.services.geonames.city_database_audit import ExpectedCityParent

        expected_parents = {}
        city_parent_policy_counts: Counter[str] = Counter()
        for city in city_records:
            country_code = city.country_code
            admin1_code = city.admin1_code
            admin1_key = (
                (country_code, admin1_code)
                if admin1_code is not None
                else None
            )

            if admin1_key is not None and admin1_key in admin1_by_key:
                parent_entry = require_admin1_parent(
                    admin1_key, f"city {city.geoname_id}"
                )
                if admin1_code == "00":
                    policy = "admin1_00_source_key"
                else:
                    policy = "admin1_source_parent"
                expected_parent = ExpectedCityParent(
                    parent_place_id=str(parent_entry.unique_candidate_row_id),
                    parent_place_type="subdivision",
                    resolution_reason=policy,
                )

            elif admin1_code is None:
                country_entry = require_country_parent(
                    country_code, f"city {city.geoname_id} missing Admin1"
                )
                policy = "missing_admin1_country_parent"
                expected_parent = ExpectedCityParent(
                    parent_place_id=str(country_entry.canonical_country_row_id),
                    parent_place_type="country",
                    resolution_reason=policy,
                )

            elif admin1_code == "00":
                country_entry = require_country_parent(
                    country_code, f"city {city.geoname_id} Admin1 00 fallback"
                )
                policy = "admin1_00_country_fallback"
                expected_parent = ExpectedCityParent(
                    parent_place_id=str(country_entry.canonical_country_row_id),
                    parent_place_type="country",
                    resolution_reason=policy,
                )

            elif (country_code, admin1_code) in fallback_keys:
                if production_manifest.snapshot_id != EXPECTED_PRODUCTION_SNAPSHOT:
                    raise RuntimeError(
                        "Curated Admin1 fallback cannot be used with this snapshot."
                    )
                country_entry = require_country_parent(
                    country_code, f"city {city.geoname_id} curated fallback"
                )
                policy = "curated_country_fallback"
                expected_parent = ExpectedCityParent(
                    parent_place_id=str(country_entry.canonical_country_row_id),
                    parent_place_type="country",
                    resolution_reason=policy,
                )

            else:
                raise RuntimeError(
                    f"Unresolved/unapproved city Admin1 parent for "
                    f"{city.geoname_id}: {admin1_key}"
                )

            expected_parents[city.geoname_id] = expected_parent
            city_parent_policy_counts[policy] += 1

        expected_policy_counts = {
            "admin1_source_parent": 226340,
            "admin1_00_source_key": 1,
            "admin1_00_country_fallback": 238,
            "curated_country_fallback": 34,
            "missing_admin1_country_parent": 84,
        }
        if dict(city_parent_policy_counts) != expected_policy_counts:
            raise RuntimeError(
                "City parent policy totals differ from the audited baseline: "
                f"{dict(city_parent_policy_counts)}"
            )

        city_report = city_db_audit.audit_city_database_rows(
            session,
            city_records,
            expected_parents,
            batch_size=BATCH_SIZE,
            sample_limit=20,
        )

        # Validate city row identity, structure, expected parent and curation.
        city_status_counts: Counter[str] = Counter()
        city_structural_issue_samples = []
        curated_city_count = 0
        for entry in city_report.entries:
            status = enum_value(entry.match_status)
            city_status_counts[status] += 1

            if not is_both_identifiers_same_row(entry.match_status):
                if len(city_structural_issue_samples) < 20:
                    city_structural_issue_samples.append({
                        "geoname_id": entry.source.geoname_id,
                        "name": entry.source.name,
                        "match_status": status,
                    })
                continue

            row_audits_by_id = {}
            for row_audit in (*entry.identity_matches, *entry.geonames_id_matches):
                row_audits_by_id[row_audit.row.id] = row_audit

            if len(row_audits_by_id) != 1:
                if len(city_structural_issue_samples) < 20:
                    city_structural_issue_samples.append({
                        "geoname_id": entry.source.geoname_id,
                        "name": entry.source.name,
                        "issue": "both identifier matches did not resolve to one row",
                        "matched_row_ids": sorted(str(key) for key in row_audits_by_id),
                    })
                continue

            row_audit = next(iter(row_audits_by_id.values()))
            if row_audit.structural_issues:
                if len(city_structural_issue_samples) < 20:
                    city_structural_issue_samples.append({
                        "geoname_id": entry.source.geoname_id,
                        "name": entry.source.name,
                        "structural_issues": list(row_audit.structural_issues),
                    })
            if row_audit.row.is_curated:
                curated_city_count += 1

        if len(city_report.entries) != len(city_records):
            raise RuntimeError(
                f"City audit entry count {len(city_report.entries)} != "
                f"source count {len(city_records)}"
            )
        if not all(is_both_identifiers_same_row(entry.match_status) for entry in city_report.entries):
            raise RuntimeError(
                "One or more city rows failed the dual-identifier match: "
                f"{dict(city_status_counts)}; samples={city_structural_issue_samples}"
            )
        if city_structural_issue_samples:
            raise RuntimeError(
                "City structural/parent validation failed: "
                f"{city_structural_issue_samples}"
            )
        if city_report.database_city_row_count != 226697:
            raise RuntimeError(
                "Unexpected database city row count: "
                f"{city_report.database_city_row_count}"
            )
        if city_report.database_only_city_row_count != 0:
            raise RuntimeError(
                "Database contains city rows absent from the baseline source: "
                f"{city_report.database_only_city_row_count}; "
                f"samples={city_report.database_only_city_row_samples}"
            )
        if curated_city_count != 0:
            raise RuntimeError(f"Expected zero curated baseline cities; got {curated_city_count}")

        # Recheck all prospective Admin2 identity keys and GeoNames IDs across
        # every GeographicPlace type, not just existing districts.
        collision_counts: Counter[str] = Counter()
        collision_samples = []
        admin2_source_records = list(admin2_records)

        for start in range(0, len(admin2_source_records), BATCH_SIZE):
            batch = admin2_source_records[start : start + BATCH_SIZE]
            identity_keys = [f"geoname:{record.geoname_id}" for record in batch]
            geonames_ids = [record.geoname_id for record in batch]

            matches = (
                session.query(GeographicPlace)
                .filter(
                    or_(
                        GeographicPlace.identity_key.in_(identity_keys),
                        GeographicPlace.geonames_id.in_(geonames_ids),
                    )
                )
                .all()
            )

            identity_index: dict[str, list[Any]] = defaultdict(list)
            geoname_index: dict[int, list[Any]] = defaultdict(list)
            for row in matches:
                identity_index[row.identity_key].append(row)
                if row.geonames_id is not None:
                    geoname_index[row.geonames_id].append(row)

            for record in batch:
                key = f"geoname:{record.geoname_id}"
                identity_matches = identity_index.get(key, [])
                geoname_matches = geoname_index.get(record.geoname_id, [])
                classification = summarize_collision(
                    identity_matches, geoname_matches
                )
                collision_counts[classification] += 1

                if classification != "no_match" and len(collision_samples) < 20:
                    collision_samples.append({
                        "source_code": record.code,
                        "geonames_id": record.geoname_id,
                        "expected_identity_key": key,
                        "classification": classification,
                        "identity_matches": [
                            {
                                "id": str(row.id),
                                "place_type": row.place_type,
                                "identity_key": row.identity_key,
                                "geonames_id": row.geonames_id,
                            }
                            for row in identity_matches
                        ],
                        "geonames_id_matches": [
                            {
                                "id": str(row.id),
                                "place_type": row.place_type,
                                "identity_key": row.identity_key,
                                "geonames_id": row.geonames_id,
                            }
                            for row in geoname_matches
                        ],
                    })

        existing_district_count = (
            session.query(GeographicPlace)
            .filter(GeographicPlace.place_type == "district")
            .count()
        )

        if collision_counts["no_match"] != 47751 or sum(
            count for status, count in collision_counts.items() if status != "no_match"
        ) != 0:
            raise RuntimeError(
                "Admin2 identity collision audit failed: "
                f"{dict(collision_counts)}; samples={collision_samples}"
            )
        if existing_district_count != 0:
            raise RuntimeError(
                f"Expected zero existing district rows; found {existing_district_count}"
            )

        # Confirm no write state has been staged in the ORM session.
        pending_changes = {
            "new": len(session.new),
            "dirty": len(session.dirty),
            "deleted": len(session.deleted),
        }
        if any(pending_changes.values()):
            raise RuntimeError(f"Unexpected pending ORM changes: {pending_changes}")

        # Verify transaction flags again after all queries.
        final_read_only = session.execute(
            text("SHOW transaction_read_only")
        ).scalar_one()
        final_isolation = session.execute(
            text("SHOW transaction_isolation")
        ).scalar_one()
        if str(final_read_only).lower() != "on":
            raise RuntimeError(f"Read-only flag changed: {final_read_only!r}")
        if str(final_isolation).lower() != "repeatable read":
            raise RuntimeError(f"Isolation changed: {final_isolation!r}")

        output_summary = {
            "audit_id": "geonames-admin2-consolidated-readonly-preflight-2026-12-08",
            "snapshot_alignment": "cross_snapshot",
            "production_city_admin1_snapshot": production_manifest.snapshot_id,
            "admin2_audit_bundle_snapshot": audit_manifest.snapshot_id,
            "transaction": {
                "read_only": str(final_read_only).lower(),
                "isolation": str(final_isolation).lower(),
                "pending_orm_changes": pending_changes,
            },
            "source_counts": {
                "admin1_records": len(admin1_records),
                "admin2_records": len(admin2_records),
                "baseline_city_source_rows": raw_city_count,
                "deferred_city_rows": deferred_city_count,
                "eligible_city_rows": len(city_records),
            },
            "admin2_identity_audit": {
                "source_records": len(admin2_records),
                "existing_district_rows": existing_district_count,
                "classifications": dict(collision_counts),
                "collision_samples": collision_samples,
            },
            "parent_integrity": {
                "admin2_distinct_admin1_parent_keys": len(admin2_parent_keys),
                "admin2_parent_keys_verified": len(admin2_parent_keys),
                "city_distinct_source_admin1_parent_keys": len(city_admin1_keys),
                "city_admin1_parent_keys_verified": len(city_admin1_keys),
                "city_country_codes": len(city_country_codes),
                "city_and_admin2_country_parents_verified": len(
                    city_country_codes | admin2_country_codes
                ),
            },
            "city_database_audit": {
                "source_city_rows": len(city_records),
                "database_city_rows": city_report.database_city_row_count,
                "database_only_city_rows": city_report.database_only_city_row_count,
                "match_classifications": dict(city_status_counts),
                "structural_issue_samples": city_structural_issue_samples,
                "curated_city_rows": curated_city_count,
                "parent_policy_counts": dict(city_parent_policy_counts),
            },
            "database_writes_performed": False,
            "notes": [
                "Admin2 source bundle and baseline city/Admin1 manifest are cross-snapshot.",
                "All database audits in this report ran inside one REPEATABLE READ, READ ONLY transaction.",
                "No district insertion or city re-parenting was performed or authorized.",
            ],
        }

        output_path = (
            REPORT_DIRECTORY / "consolidated-admin2-readonly-preflight-2026-12-08.json"
        )
        output_path.write_text(
            json.dumps(output_summary, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    finally:
        session.rollback()
        session.close()

    print("CONSOLIDATED ADMIN2 READ-ONLY PREFLIGHT PASSED")
    print("Transaction read-only:", transaction_read_only)
    print("Transaction isolation:", transaction_isolation)
    print("Pending ORM changes:", pending_changes)

    print("\nSOURCE COUNTS")
    for key, value in output_summary["source_counts"].items():
        print(f"{key}: {value}")

    print("\nADMIN2 IDENTITY CLASSIFICATIONS")
    for key, value in sorted(output_summary["admin2_identity_audit"]["classifications"].items()):
        print(f"{key}: {value}")
    print("Existing district rows:", output_summary["admin2_identity_audit"]["existing_district_rows"])

    print("\nPARENT INTEGRITY")
    for key, value in output_summary["parent_integrity"].items():
        print(f"{key}: {value}")

    print("\nCITY DATABASE AUDIT")
    city_summary = output_summary["city_database_audit"]
    for key in (
        "source_city_rows",
        "database_city_rows",
        "database_only_city_rows",
        "curated_city_rows",
    ):
        print(f"{key}: {city_summary[key]}")
    print("City match classifications:", city_summary["match_classifications"])
    print("City parent policies:", city_summary["parent_policy_counts"])

    print("\nDATABASE WRITES PERFORMED: False")
    print("REPORT:", output_path)
    print("ALL CONSOLIDATED READ-ONLY PREFLIGHT ASSERTIONS PASSED.")


if __name__ == "__main__":
    main()
