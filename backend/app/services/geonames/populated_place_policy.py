
"""Explicit GeoNames populated-place feature-code import policy.

The policy deliberately distinguishes active populated places from
historical, abandoned, destroyed, and subordinate place sections.
"""

# Source features persisted as GeographicPlace(place_type="city").
CITY_IMPORT_FEATURE_CODES = frozenset({
    "PPL",
    "PPLA",
    "PPLA2",
    "PPLA3",
    "PPLA4",
    "PPLA5",
    "PPLC",
    "PPLCH",
    "PPLF",
    "PPLG",
    "PPLL",
    "PPLR",
    "PPLS",
    "STLMT",
})

# Source features deliberately deferred from city import.
DEFERRED_POPULATED_PLACE_FEATURE_CODES = {
    "PPLH": "Historical populated place that no longer exists.",
    "PPLQ": "Abandoned populated place.",
    "PPLW": "Destroyed populated place.",
    "PPLX": "Section of a populated place; defer to district modelling.",
}
