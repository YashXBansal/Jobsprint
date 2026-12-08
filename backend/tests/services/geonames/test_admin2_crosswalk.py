from app.services.geonames.parsers import Admin1Record, Admin2Record
from app.services.geonames.admin2_crosswalk import (
    Admin2ParentStatus,
    build_admin2_admin1_crosswalk,
)


def _admin1(
    code: str,
    geoname_id: int,
) -> Admin1Record:
    country_code, admin1_code = code.split(".", 1)

    return Admin1Record(
        code=code,
        country_code=country_code,
        admin1_code=admin1_code,
        name=f"Admin1 {code}",
        ascii_name=f"Admin1 {code}",
        geoname_id=geoname_id,
    )


def _admin2(
    code: str,
    geoname_id: int,
) -> Admin2Record:
    country_code, admin1_code, admin2_code = code.split(".")

    return Admin2Record(
        code=code,
        country_code=country_code,
        admin1_code=admin1_code,
        admin2_code=admin2_code,
        name=f"Admin2 {code}",
        ascii_name=f"Admin2 {code}",
        geoname_id=geoname_id,
    )


def test_crosswalk_exact_admin1_code_match():
    admin1 = [_admin1("US.NY", 5128581)]
    admin2 = [_admin2("US.NY.001", 123456)]

    results = build_admin2_admin1_crosswalk(admin2, admin1)

    assert len(results) == 1
    assert results[0].status is Admin2ParentStatus.MATCHED
    assert results[0].resolved_admin1 == admin1[0]
    assert results[0].resolved_admin1.geoname_id == 5128581


def test_crosswalk_preserves_leading_zero_admin1_code():
    admin1 = [_admin1("IN.07", 1273294)]
    admin2 = [_admin2("IN.07.001", 234567)]

    results = build_admin2_admin1_crosswalk(admin2, admin1)

    assert results[0].status is Admin2ParentStatus.MATCHED
    assert results[0].resolved_admin1.code == "IN.07"


def test_crosswalk_unmatched_admin1_is_retained():
    admin2 = [_admin2("ZZ.UNKNOWN.A01", 123456)]

    results = build_admin2_admin1_crosswalk(admin2, [])

    assert len(results) == 1
    assert results[0].status is Admin2ParentStatus.UNMATCHED_ADMIN1
    assert results[0].resolved_admin1 is None
    assert results[0].admin2.code == "ZZ.UNKNOWN.A01"


def test_crosswalk_does_not_match_across_countries():
    admin1 = [_admin1("CA.NY", 5128581)]
    admin2 = [_admin2("US.NY.001", 123456)]

    results = build_admin2_admin1_crosswalk(admin2, admin1)

    assert results[0].status is Admin2ParentStatus.UNMATCHED_ADMIN1
    assert results[0].admin1_candidates == ()


def test_crosswalk_retains_ambiguous_admin1_candidates():
    first = _admin1("US.NY", 5128581)
    second = _admin1("US.NY", 5128582)

    results = build_admin2_admin1_crosswalk(
        [_admin2("US.NY.001", 123456)],
        [first, second],
    )

    assert results[0].status is Admin2ParentStatus.AMBIGUOUS_ADMIN1
    assert results[0].admin1_candidates == (first, second)
    assert results[0].resolved_admin1 is None


def test_crosswalk_admin1_00_is_special_not_normal_match():
    admin1 = [_admin1("GB.00", 2635167)]
    admin2 = [_admin2("GB.00.001", 123456)]

    results = build_admin2_admin1_crosswalk(admin2, admin1)

    assert results[0].status is Admin2ParentStatus.SPECIAL_ADMIN1_00
    assert results[0].admin1_candidates == (admin1[0],)
    assert results[0].resolved_admin1 is None


def test_crosswalk_empty_admin1_code_is_separate():
    # Construct directly: the strict Admin2 source parser does not
    # produce empty composite-code components.
    admin2 = Admin2Record(
        code="US..001",
        country_code="US",
        admin1_code="",
        admin2_code="001",
        name="Example",
        ascii_name="Example",
        geoname_id=123456,
    )

    results = build_admin2_admin1_crosswalk([admin2], [])

    assert results[0].status is Admin2ParentStatus.EMPTY_ADMIN1_CODE
    assert results[0].admin1_candidates == ()
    assert results[0].resolved_admin1 is None


def test_crosswalk_preserves_admin2_input_order():
    admin1 = [
        _admin1("US.NY", 5128581),
        _admin1("IN.07", 1273294),
    ]
    admin2 = [
        _admin2("IN.07.001", 234567),
        _admin2("US.NY.001", 123456),
        _admin2("ZZ.X1.A01", 345678),
    ]

    results = build_admin2_admin1_crosswalk(admin2, admin1)

    assert [entry.admin2.code for entry in results] == [
        "IN.07.001",
        "US.NY.001",
        "ZZ.X1.A01",
    ]
    assert [entry.status for entry in results] == [
        Admin2ParentStatus.MATCHED,
        Admin2ParentStatus.MATCHED,
        Admin2ParentStatus.UNMATCHED_ADMIN1,
    ]