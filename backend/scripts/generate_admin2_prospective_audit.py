from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path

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
from app.services.geonames.admin1_fallbacks import ADMIN1_COUNTRY_FALLBACKS


AUDIT_DIRECTORY = Path("/app/data/geonames/admin2-audit")
BASELINE_CITIES_ARCHIVE = AUDIT_DIRECTORY / "cities500-base-2026-12-07.zip"
ADMIN1_SOURCE = AUDIT_DIRECTORY / "admin1CodesASCII.txt"
ADMIN2_SOURCE = AUDIT_DIRECTORY / "admin2Codes.txt"

REPORT_DIRECTORY = AUDIT_DIRECTORY / "reports"
REPORT_DIRECTORY.mkdir(parents=True, exist_ok=True)

# This report combines the production city baseline (2026-12-07) with the
# Admin2 audit bundle retrieved on 2026-12-08. It is deliberately labelled
# cross_snapshot; it is not a synchronized GeoNames release snapshot.
production_manifest = load_manifest()
audit_manifest = load_manifest(AUDIT_DIRECTORY / "manifest.json")

# ---------------------------------------------------------------------------
# 1. Load and validate source indexes.
# ---------------------------------------------------------------------------
with parse_admin1_divisions(ADMIN1_SOURCE) as records:
    admin1_records = list(records)

admin1_by_key = {
    (record.country_code, record.admin1_code): record
    for record in admin1_records
}
if len(admin1_by_key) != len(admin1_records):
    raise RuntimeError("Duplicate country/Admin1 source keys.")

with parse_admin2_divisions(ADMIN2_SOURCE) as records:
    admin2_records = list(records)

admin2_by_code = {record.code: record for record in admin2_records}
if len(admin2_by_code) != len(admin2_records):
    raise RuntimeError("Duplicate Admin2 composite codes.")

admin2_ids = [record.geoname_id for record in admin2_records]
if len(set(admin2_ids)) != len(admin2_ids):
    raise RuntimeError("Duplicate Admin2 GeoNames IDs.")

# Every Admin2 source record must resolve to an exact source Admin1 key.
for record in admin2_records:
    parent_key = (record.country_code, record.admin1_code)
    if parent_key not in admin1_by_key:
        raise RuntimeError(
            f"Unresolved Admin1 parent for Admin2 {record.code}: {parent_key}"
        )

# ---------------------------------------------------------------------------
# 2. Classify every eligible city in the pinned 2026-12-07 baseline.
# ---------------------------------------------------------------------------
city_rows: list[dict[str, object]] = []
city_references: Counter[str] = Counter()
city_candidate_counts: Counter[str] = Counter()
parent_policy_counts: Counter[str] = Counter()

with parse_populated_places(BASELINE_CITIES_ARCHIVE) as records:
    for city in records:
        if city.feature_code in DEFERRED_POPULATED_PLACE_FEATURE_CODES:
            continue

        if city.feature_code not in CITY_IMPORT_FEATURE_CODES:
            raise RuntimeError(
                f"Unclassified feature code {city.feature_code!r}: "
                f"GeoNames ID {city.geoname_id}"
            )

        country = city.country_code
        admin1_code = city.admin1_code
        admin2_code = city.admin2_code

        admin1_key = (
            (country, admin1_code)
            if admin1_code is not None
            else None
        )
        admin1_parent = (
            admin1_by_key.get(admin1_key)
            if admin1_key is not None
            else None
        )

        # IMPORTANT: MC.00 is a real source Admin1 key (Monaco), not a
        # country fallback. Keep it separate from ordinary Admin1 parents.
        if admin1_code is None:
            parent_policy = "missing_admin1_country_parent"
            expected_parent_type = "country"
        elif admin1_parent is not None:
            if admin1_code == "00":
                parent_policy = "admin1_00_source_key"
            else:
                parent_policy = "admin1_source_parent"
            expected_parent_type = "subdivision"
        elif admin1_code == "00":
            parent_policy = "admin1_00_country_fallback"
            expected_parent_type = "country"
        elif admin1_key in ADMIN1_COUNTRY_FALLBACKS:
            parent_policy = "curated_country_fallback"
            expected_parent_type = "country"
        else:
            raise RuntimeError(
                f"Unapproved Admin1 parent {admin1_key} "
                f"for city {city.geoname_id}"
            )

        parent_policy_counts[parent_policy] += 1

        composite = (
            f"{country}.{admin1_code}.{admin2_code}"
            if admin1_code is not None and admin2_code is not None
            else None
        )
        district = admin2_by_code.get(composite) if composite else None

        if admin1_code is None:
            reference_status = "no_admin1_component"
            classification = "NOT_ELIGIBLE_MISSING_ADMIN1"
        elif admin2_code is None:
            reference_status = "missing_admin2"
            classification = "NOT_ELIGIBLE_MISSING_ADMIN2"
        elif district is not None:
            city_references[composite] += 1

            if admin2_code == "00":
                reference_status = "exact_admin2_00_match"
                classification = "SPECIAL_REVIEW_ADMIN2_00"
            elif expected_parent_type == "subdivision":
                reference_status = "exact_admin2_match"
                classification = "PROSPECTIVE_CANDIDATE_FROM_ADMIN1"
            else:
                # Exact district source match, but current parent policy is
                # country-level. Do not silently make this a normal candidate.
                reference_status = "exact_admin2_match"
                classification = "SPECIAL_REVIEW_COUNTRY_PARENT"
        elif admin1_code == "00":
            reference_status = "admin1_00_unmatched"
            classification = "NOT_ELIGIBLE_ADMIN1_00_UNMATCHED"
        elif admin2_code == "00":
            reference_status = "unmatched_admin2_00"
            classification = "NOT_ELIGIBLE_ADMIN2_00_UNMATCHED"
        else:
            reference_status = "unmatched_admin2_non00"
            classification = "NOT_ELIGIBLE_UNMATCHED_ADMIN2"

        city_candidate_counts[classification] += 1

        city_rows.append(
            {
                "geoname_id": city.geoname_id,
                "name": city.name,
                "feature_code": city.feature_code,
                "country_code": country,
                "admin1_code": admin1_code or "",
                "admin2_code": admin2_code or "",
                "admin1_composite_code": (
                    f"{country}.{admin1_code}"
                    if admin1_code is not None
                    else ""
                ),
                "admin2_composite_code": composite or "",
                "expected_current_parent_type": expected_parent_type,
                "parent_policy": parent_policy,
                "admin1_source_geonames_id": (
                    admin1_parent.geoname_id
                    if admin1_parent is not None
                    else ""
                ),
                "admin2_source_geonames_id": (
                    district.geoname_id if district is not None else ""
                ),
                "admin2_source_name": (
                    district.name if district is not None else ""
                ),
                "reference_status": reference_status,
                "prospective_classification": classification,
            }
        )

# ---------------------------------------------------------------------------
# 3. Build the prospective Admin2 district registry.
# ---------------------------------------------------------------------------
district_rows: list[dict[str, object]] = []

for district in admin2_records:
    parent_key = (district.country_code, district.admin1_code)
    parent = admin1_by_key[parent_key]
    reference_count = city_references[district.code]

    if district.admin2_code == "00":
        district_classification = "SPECIAL_REVIEW_ADMIN2_00"
    elif reference_count:
        district_classification = "PROSPECTIVE_DISTRICT_REFERENCED_BY_CITIES"
    else:
        district_classification = "PROSPECTIVE_DISTRICT_NO_ELIGIBLE_CITY_REFERENCE"

    district_rows.append(
        {
            "composite_code": district.code,
            "name": district.name,
            "ascii_name": district.ascii_name,
            "geonames_id": district.geoname_id,
            "prospective_identity_key": f"geoname:{district.geoname_id}",
            "country_code": district.country_code,
            "admin1_code": district.admin1_code,
            "admin2_code": district.admin2_code,
            "admin1_composite_code": parent.code,
            "admin1_name": parent.name,
            "admin1_geonames_id": parent.geoname_id,
            "city_reference_count": reference_count,
            "prospective_classification": district_classification,
            "prior_database_parent_gate": "VERIFIED",
            "prior_identity_collision_gate": "NO_EXISTING_MATCH",
        }
    )

district_counts = Counter(
    row["prospective_classification"] for row in district_rows
)

# ---------------------------------------------------------------------------
# 4. Strict audit assertions. Any unexpected drift stops report generation.
# ---------------------------------------------------------------------------
assert len(admin1_records) == 3865, len(admin1_records)
assert len(admin2_records) == 47751, len(admin2_records)
assert len(city_rows) == 226697, len(city_rows)
assert len(district_rows) == 47751, len(district_rows)

expected_city_classifications = {
    "PROSPECTIVE_CANDIDATE_FROM_ADMIN1": 193897,
    "SPECIAL_REVIEW_ADMIN2_00": 2,
    "SPECIAL_REVIEW_COUNTRY_PARENT": 0,
    "NOT_ELIGIBLE_MISSING_ADMIN2": 25049,
    "NOT_ELIGIBLE_ADMIN2_00_UNMATCHED": 7502,
    "NOT_ELIGIBLE_UNMATCHED_ADMIN2": 162,
    "NOT_ELIGIBLE_MISSING_ADMIN1": 84,
    "NOT_ELIGIBLE_ADMIN1_00_UNMATCHED": 1,
}
for key, expected in expected_city_classifications.items():
    actual = city_candidate_counts[key]
    assert actual == expected, f"{key}: expected {expected}, got {actual}"

expected_parent_policies = {
    "admin1_source_parent": 226340,
    "admin1_00_source_key": 1,
    "admin1_00_country_fallback": 238,
    "curated_country_fallback": 34,
    "missing_admin1_country_parent": 84,
}
for key, expected in expected_parent_policies.items():
    actual = parent_policy_counts[key]
    assert actual == expected, f"{key}: expected {expected}, got {actual}"

expected_district_classifications = {
    "PROSPECTIVE_DISTRICT_REFERENCED_BY_CITIES": 33554,
    "SPECIAL_REVIEW_ADMIN2_00": 1,
    "PROSPECTIVE_DISTRICT_NO_ELIGIBLE_CITY_REFERENCE": 14196,
}
for key, expected in expected_district_classifications.items():
    actual = district_counts[key]
    assert actual == expected, f"{key}: expected {expected}, got {actual}"

assert sum(city_candidate_counts.values()) == 226697
assert sum(parent_policy_counts.values()) == 226697
assert sum(district_counts.values()) == 47751
assert sum(city_references.values()) == 193899

# Assert Monaco's special source key remains distinct and is not a candidate.
monaco_rows = [
    row
    for row in city_rows
    if row["country_code"] == "MC" and row["admin1_code"] == "00"
]
assert len(monaco_rows) == 1, f"Expected one MC.00 city, got {len(monaco_rows)}"
monaco = monaco_rows[0]
assert monaco["geoname_id"] == 2993458
assert monaco["admin1_source_geonames_id"] == 3319178
assert monaco["parent_policy"] == "admin1_00_source_key"
assert monaco["expected_current_parent_type"] == "subdivision"
assert monaco["reference_status"] == "missing_admin2"
assert monaco["prospective_classification"] == "NOT_ELIGIBLE_MISSING_ADMIN2"

# Assert the unmatched PH.00.C8 case remains a country-parent exception.
libertad_rows = [
    row for row in city_rows if row["geoname_id"] == 1706688
]
assert len(libertad_rows) == 1, "Expected the PH Libertad baseline city row"
libertad = libertad_rows[0]
assert libertad["admin2_composite_code"] == "PH.00.C8"
assert libertad["parent_policy"] == "admin1_00_country_fallback"
assert libertad["reference_status"] == "admin1_00_unmatched"
assert libertad["prospective_classification"] == "NOT_ELIGIBLE_ADMIN1_00_UNMATCHED"

# ---------------------------------------------------------------------------
# 5. Export district registry CSV.
# ---------------------------------------------------------------------------
district_csv = (
    REPORT_DIRECTORY / "prospective-admin2-district-registry-2026-12-08.csv"
)
with district_csv.open("w", encoding="utf-8-sig", newline="") as file:
    writer = csv.DictWriter(file, fieldnames=list(district_rows[0].keys()))
    writer.writeheader()
    writer.writerows(district_rows)

# ---------------------------------------------------------------------------
# 6. Export complete city classification CSV.
# ---------------------------------------------------------------------------
city_csv = (
    REPORT_DIRECTORY / "prospective-city-reparenting-2026-12-07.csv"
)
with city_csv.open("w", encoding="utf-8-sig", newline="") as file:
    writer = csv.DictWriter(file, fieldnames=list(city_rows[0].keys()))
    writer.writeheader()
    writer.writerows(city_rows)

# ---------------------------------------------------------------------------
# 7. Export summary JSON, explicitly retaining the exceptional policy.
# ---------------------------------------------------------------------------
summary = {
    "audit_id": "geonames-admin2-prospective-audit-2026-12-08",
    "snapshot_alignment": "cross_snapshot",
    "city_baseline_snapshot": production_manifest.snapshot_id,
    "admin2_audit_bundle": audit_manifest.snapshot_id,
    "database_write_performed": False,
    "prospective_district_registry": {
        "total_source_records": len(district_rows),
        "by_classification": dict(district_counts),
    },
    "city_reparenting": {
        "total_eligible_cities": len(city_rows),
        "by_classification": dict(city_candidate_counts),
        "by_parent_policy": dict(parent_policy_counts),
        "distinct_admin2_records_referenced": len(city_references),
    },
    "previously_verified_database_gates": {
        "admin2_source_rows_checked": 47751,
        "admin2_identity_collisions": 0,
        "existing_district_rows": 0,
        "admin2_parent_crosswalk_records": 47751,
        "distinct_admin2_parent_keys_database_verified": 2812,
        "city_rows_reconciled": 226697,
        "city_rows_with_both_identifiers_matching": 226697,
        "city_structural_issues": 0,
        "curated_city_rows": 0,
        "database_only_city_rows": 0,
        "city_admin1_parent_keys_database_verified": 3784,
        "city_country_parents_checked": 246,
        "country_parent_issues": 0,
        "transaction_note": (
            "Database gates were completed in separate verified read-only "
            "transactions, not one consolidated snapshot."
        ),
    },
    "policy": {
        "automatic_reparenting_authorized": False,
        "automatic_district_insertion_authorized": False,
        "admin2_component_00_requires_review": True,
        "admin1_00_source_key_is_distinct_from_country_fallback": True,
        "monaco_mc_00_city_is_not_a_district_candidate": True,
        "unmatched_composites_are_not_fuzzy_matched": True,
    },
    "special_cases": {
        "monaco_mc_00": {
            "city_geonames_id": 2993458,
            "admin1_geonames_id": 3319178,
            "parent_policy": "admin1_00_source_key",
            "classification": "NOT_ELIGIBLE_MISSING_ADMIN2",
        },
        "philippines_ph_00_c8": {
            "city_geonames_id": 1706688,
            "parent_policy": "admin1_00_country_fallback",
            "classification": "NOT_ELIGIBLE_ADMIN1_00_UNMATCHED",
        },
    },
    "output_files": {
        "district_registry_csv": district_csv.name,
        "city_reparenting_csv": city_csv.name,
    },
}

summary_path = (
    REPORT_DIRECTORY / "prospective-admin2-audit-summary-2026-12-08.json"
)
with summary_path.open("w", encoding="utf-8") as file:
    json.dump(summary, file, ensure_ascii=False, indent=2)

# ---------------------------------------------------------------------------
# 8. Print the validated result.
# ---------------------------------------------------------------------------
print("PROSPECTIVE REGISTRY CREATED")
print("Admin1 source records:", len(admin1_records))
print("Admin2 source records:", len(admin2_records))
print("Eligible baseline cities:", len(city_rows))

print("\nDISTRICT CLASSIFICATIONS")
for name, count in sorted(district_counts.items()):
    print(f"{name}: {count}")

print("\nCITY CLASSIFICATIONS")
for name, count in sorted(city_candidate_counts.items()):
    print(f"{name}: {count}")

print("\nCITY PARENT POLICIES")
for name, count in sorted(parent_policy_counts.items()):
    print(f"{name}: {count}")

print("\nSPECIAL-CASE CHECKS")
print(
    "Monaco MC.00:",
    monaco["geoname_id"],
    monaco["parent_policy"],
    monaco["prospective_classification"],
)
print(
    "Philippines PH.00.C8:",
    libertad["geoname_id"],
    libertad["parent_policy"],
    libertad["prospective_classification"],
)

print("\nDATABASE GATE STATUS (PREVIOUS READ-ONLY AUDITS)")
print("Admin2 identity collisions: 0")
print("Existing database district rows: 0")
print("City identity / structural issues: 0")
print("No database writes performed by this script.")

print("\nOUTPUT FILES")
print(district_csv)
print(city_csv)
print(summary_path)
print("\nALL PROSPECTIVE CLASSIFICATION ASSERTIONS PASSED.")
