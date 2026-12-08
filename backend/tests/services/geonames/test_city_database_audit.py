from datetime import date
from decimal import Decimal

import pytest

from app.services.geonames.parsers import PopulatedPlaceRecord
from app.services.geonames.city_database_audit import (
    CityDatabaseMatchStatus,
    CityDatabaseRowSnapshot,
    ExpectedCityParent,
    _audit_city_row,
    _classify_city_matches,
)


def _source() -> PopulatedPlaceRecord:
    return PopulatedPlaceRecord(
        geoname_id=123456,
        name="Sample City",
        ascii_name="Sample City",
        latitude=Decimal("28.613900"),
        longitude=Decimal("77.209000"),
        feature_class="P",
        feature_code="PPL",
        country_code="IN",
        admin1_code="07",
        population=100000,
        timezone="Asia/Kolkata",
        modification_date=date(2026, 1, 1),
        admin2_code="001",
    )


def _expected_parent() -> ExpectedCityParent:
    return ExpectedCityParent(
        parent_place_id="country-or-subdivision-uuid",
        parent_place_type="subdivision",
        resolution_reason="admin1_source_match",
    )


def _row(
    row_id: str = "row-1",
    identity_key: str = "geoname:123456",
    geonames_id: int | None = 123456,
    place_type: str = "city",
    country_code: str = "IN",
    parent_place_id: str | None = "country-or-subdivision-uuid",
    subdivision_code: str | None = None,
    is_curated: bool = False,
) -> CityDatabaseRowSnapshot:
    return CityDatabaseRowSnapshot(
        id=row_id,
        identity_key=identity_key,
        geonames_id=geonames_id,
        place_type=place_type,
        country_code=country_code,
        parent_place_id=parent_place_id,
        subdivision_code=subdivision_code,
        is_curated=is_curated,
    )


def test_city_match_both_identifiers_same_row():
    row = _row()

    status = _classify_city_matches([row], [row])

    assert status is CityDatabaseMatchStatus.BOTH_IDENTIFIERS_SAME_ROW


def test_city_match_identity_only_null_geonames_id():
    row = _row(geonames_id=None)

    status = _classify_city_matches([row], [])

    assert status is CityDatabaseMatchStatus.IDENTITY_ONLY_NULL_GEONAMES_ID


def test_city_match_identity_only_conflicting_geonames_id():
    row = _row(geonames_id=999999)

    status = _classify_city_matches([row], [])

    assert (
        status
        is CityDatabaseMatchStatus.IDENTITY_ONLY_CONFLICTING_GEONAMES_ID
    )


def test_city_match_geonames_id_only():
    row = _row(identity_key="legacy:sample")

    status = _classify_city_matches([], [row])

    assert status is CityDatabaseMatchStatus.GEONAMES_ID_ONLY


def test_city_match_split_brain():
    identity_row = _row(row_id="identity-row")
    geonames_row = _row(row_id="geonames-row")

    status = _classify_city_matches(
        [identity_row],
        [geonames_row],
    )

    assert status is CityDatabaseMatchStatus.SPLIT_BRAIN


def test_city_match_no_match():
    status = _classify_city_matches([], [])

    assert status is CityDatabaseMatchStatus.NO_MATCH


def test_city_match_multiple_identity_rows():
    first = _row(row_id="first")
    second = _row(row_id="second")

    status = _classify_city_matches(
        [first, second],
        [],
    )

    assert status is CityDatabaseMatchStatus.MULTIPLE_IDENTITY_MATCHES


def test_city_match_multiple_geonames_rows():
    first = _row(row_id="first")
    second = _row(row_id="second")

    status = _classify_city_matches(
        [],
        [first, second],
    )

    assert status is CityDatabaseMatchStatus.MULTIPLE_GEONAMES_ID_MATCHES


def test_city_match_multiple_rows_on_both_identifiers():
    identity_rows = [
        _row(row_id="identity-1"),
        _row(row_id="identity-2"),
    ]
    geonames_rows = [
        _row(row_id="geo-1"),
        _row(row_id="geo-2"),
    ]

    status = _classify_city_matches(
        identity_rows,
        geonames_rows,
    )

    assert status is CityDatabaseMatchStatus.MULTIPLE_MATCHES


def test_city_structural_validation_accepts_correct_parent():
    row = _row(is_curated=True)

    result = _audit_city_row(
        row,
        _source(),
        _expected_parent(),
    )

    assert result.structural_issues == ()
    assert result.row.is_curated is True


def test_city_structural_validation_detects_all_invariant_violations():
    row = _row(
        place_type="subdivision",
        country_code="US",
        parent_place_id=None,
        subdivision_code="07",
    )

    result = _audit_city_row(
        row,
        _source(),
        _expected_parent(),
    )

    assert result.structural_issues == (
        "place_type_not_city",
        "country_code_mismatch",
        "parent_place_id_mismatch",
        "subdivision_code_not_null",
    )


def test_curated_status_does_not_change_parent_validation():
    curated_row = _row(
        parent_place_id="wrong-parent",
        is_curated=True,
    )

    result = _audit_city_row(
        curated_row,
        _source(),
        _expected_parent(),
    )

    assert result.row.is_curated is True
    assert result.structural_issues == ("parent_place_id_mismatch",)