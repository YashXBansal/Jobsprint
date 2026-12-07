
"""Curated country-level fallback policy for GeoNames Admin1 mismatches.

This policy is explicitly tied to the GeoNames snapshot
geonames-reference-2026-12-07.

It must be reviewed whenever the underlying GeoNames snapshot changes.
"""

FALLBACK_POLICY_SNAPSHOT_ID = "geonames-reference-2026-12-07"

# Keys are (ISO alpha-2 country code, GeoNames Admin1 code).
# These are country-level fallbacks, not replacement subdivision mappings.
ADMIN1_COUNTRY_FALLBACKS: dict[tuple[str, str], str] = {
    ("AO", "04"): "No matching Admin1 record in the pinned reference snapshot.",
    ("CI", "13"): "No matching Admin1 record in the pinned reference snapshot.",
    ("EH", "CE"): "No matching Admin1 record in the pinned reference snapshot.",
    ("ET", "28"): "No matching Admin1 record in the pinned reference snapshot.",
    ("GL", "05"): "No matching Admin1 record in the pinned reference snapshot.",
    ("HU", "19"): "No matching Admin1 record in the pinned reference snapshot.",
    ("KE", "03"): "No matching Admin1 record in the pinned reference snapshot.",
    ("KE", "08"): "No matching Admin1 record in the pinned reference snapshot.",
    ("MK", "37"): "No matching Admin1 record in the pinned reference snapshot.",
    ("MK", "75"): "No matching Admin1 record in the pinned reference snapshot.",
    ("MO", "02"): (
        "Populated-place Admin1 code has no verified crosswalk to "
        "the GeoNames Macau subdivision identifiers."
    ),
    ("SG", "01"): "No Admin1 records supplied for Singapore in this snapshot.",
    ("SG", "02"): "No Admin1 records supplied for Singapore in this snapshot.",
    ("SG", "03"): "No Admin1 records supplied for Singapore in this snapshot.",
    ("SG", "04"): "No Admin1 records supplied for Singapore in this snapshot.",
    ("SG", "05"): "No Admin1 records supplied for Singapore in this snapshot.",
    ("VN", "29"): "No matching Admin1 record in the pinned reference snapshot.",
}
