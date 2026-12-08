"""Comprehensive automated pytest regression suite for GeoNames parsers."""

from pathlib import Path
from unittest.mock import patch
import pytest
import zipfile

from app.services.geonames.parsers import (
    parse_countries,
    parse_admin1_divisions,
    parse_admin2_divisions,
    CountryRecord,
    Admin1Record,
    Admin2Record,
    parse_populated_places,
)
from app.services.geonames.exceptions import MalformedDatasetError, GeographicDatasetError


def test_parse_countries_valid_all_fields(tmp_path: Path):
    """Test parsing countryInfo.txt containing all 19 columns, leading zeros, Kosovo, and unicode names."""
    content = (
        b"# Country info header comment\n"
        b"AD\tAND\t020\tAN\tAndorra\tAndorra la Vella\t468\t77265\tEU\t.ad\tEUR\tEuro\t376\tAD###\t\\d{3}\tca,es\t3041565\tES,FR\t\n"
        b"XK\tXKX\t0\t\tKosov\xc3\xb4\tPrishtina\t10887\t1800000\tEU\t.xk\tEUR\tEuro\t381\t\t\tsq,sr\t8317585\tAL,ME,RS,MK\t\n"
    )
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(content)

    with parse_countries(file_path) as records:
        rec_list = list(records)
        assert len(rec_list) == 2

        # Andorra check
        c1 = rec_list[0]
        assert c1.iso_alpha2 == "AD"
        assert c1.iso_alpha3 == "AND"
        assert c1.iso_numeric == "020"
        assert c1.fips_code == "AN"
        assert c1.name == "Andorra"
        assert c1.capital == "Andorra la Vella"
        assert c1.area_sq_km == 468.0
        assert c1.population == 77265
        assert c1.continent == "EU"
        assert c1.tld == ".ad"
        assert c1.currency_code == "EUR"
        assert c1.currency_name == "Euro"
        assert c1.phone == "376"
        assert c1.postal_code_format == "AD###"
        assert c1.postal_code_regex == "\\d{3}"
        assert c1.languages == ("ca", "es")
        assert c1.geoname_id == 3041565
        assert c1.neighbours == ("ES", "FR")
        assert c1.equivalent_fips_code is None

        # Kosovo check (leading zero "0", unicode name)
        c2 = rec_list[1]
        assert c2.iso_alpha2 == "XK"
        assert c2.iso_alpha3 == "XKX"
        assert c2.iso_numeric == "0"
        assert c2.name == "Kosovô"
        assert c2.languages == ("sq", "sr")


@pytest.mark.parametrize("bad_area", ["nan", "inf", "-inf", "1e9999"])
def test_parse_countries_invalid_area_non_finite(tmp_path: Path, bad_area: str):
    """Test that non-finite area floating point values (NaN, Inf, overflow) are rejected."""
    content = f"IN\tIND\t356\t\tIndia\tNew Delhi\t{bad_area}\t1400000000\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1269750\tPK\t\n"
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(content.encode("utf-8"))

    with pytest.raises(MalformedDatasetError, match="area"):
        with parse_countries(file_path) as records:
            list(records)


def test_parse_countries_optional_numeric_edge_cases(tmp_path: Path):
    """Verify blank, zero, and integer edge cases for optional numeric fields using valid ISO codes."""
    content = (
        b"ZA\tZAA\t\t\tZero Country\t\t0\t0\t\t\t\t\t\t\t\t\t1001\t\t\n"
        b"ZB\tZBB\t\t\tBlank Country\t\t\t\t\t\t\t\t\t\t\t\t1002\t\t\n"
    )
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(content)

    with parse_countries(file_path) as records:
        recs = list(records)
        assert recs[0].area_sq_km == 0.0
        assert recs[0].population == 0
        assert recs[1].area_sq_km is None
        assert recs[1].population is None


@pytest.mark.parametrize("invalid_row,match_str", [
    ("A\tIND\t356\t\tIndia\tNew Delhi\t3287263\t1400000000\tAS\t.in\tINR\tRupee\t91\t######\t\\d+\ten,hi\t1269750\tPK,CN\t\n", "alpha-2"),
    ("IN\tIN\t356\t\tIndia\tNew Delhi\t3287263\t1400000000\tAS\t.in\tINR\tRupee\t91\t######\t\\d+\ten,hi\t1269750\tPK,CN\t\n", "alpha-3"),
    ("IN\tIND\t356abc\t\tIndia\tNew Delhi\t3287263\t1400000000\tAS\t.in\tINR\tRupee\t91\t######\t\\d+\ten,hi\t1269750\tPK,CN\t\n", "ISO-Numeric"),
    ("IN\tIND\t356\t\t\tNew Delhi\t3287263\t1400000000\tAS\t.in\tINR\tRupee\t91\t######\t\\d+\ten,hi\t1269750\tPK,CN\t\n", "Missing country name"),
    ("IN\tIND\t356\t\tIndia\tNew Delhi\t-5.5\t1400000000\tAS\t.in\tINR\tRupee\t91\t######\t\\d+\ten,hi\t1269750\tPK,CN\t\n", "area"),
    ("IN\tIND\t356\t\tIndia\tNew Delhi\t3287263\tinvalid_pop\tAS\t.in\tINR\tRupee\t91\t######\t\\d+\ten,hi\t1269750\tPK,CN\t\n", "population"),
    ("IN\tIND\t356\t\tIndia\tNew Delhi\t3287263\t1400000000\tAS\t.in\tINR\tRupee\t91\t######\t\\d+\ten,hi\tnot_int\tPK,CN\t\n", "geonameid"),
])
def test_parse_countries_validation_failures(tmp_path: Path, invalid_row: str, match_str: str):
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(invalid_row.encode("utf-8"))

    with pytest.raises(MalformedDatasetError, match=match_str):
        with parse_countries(file_path) as records:
            list(records)


def test_parse_countries_duplicate_alpha2(tmp_path: Path):
    content = (
        b"IN\tIND\t356\t\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1\t\t\n"
        b"IN\tUSA\t840\t\tUnited States\tWashington\t1\t1\tNA\t.us\tUSD\tDollar\t1\t\t\ten\t2\t\t\n"
    )
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError, match="Duplicate ISO alpha-2"):
        with parse_countries(file_path) as records:
            list(records)


def test_parse_countries_duplicate_alpha3(tmp_path: Path):
    content = (
        b"IN\tIND\t356\t\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1\t\t\n"
        b"US\tIND\t840\t\tUnited States\tWashington\t1\t1\tNA\t.us\tUSD\tDollar\t1\t\t\ten\t2\t\t\n"
    )
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError, match="Duplicate ISO alpha-3"):
        with parse_countries(file_path) as records:
            list(records)


def test_parse_countries_duplicate_geoname_id(tmp_path: Path):
    content = (
        b"IN\tIND\t356\t\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t12345\t\t\n"
        b"US\tUSA\t840\t\tUnited States\tWashington\t1\t1\tNA\t.us\tUSD\tDollar\t1\t\t\ten\t12345\t\t\n"
    )
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError, match="Duplicate geonameid"):
        with parse_countries(file_path) as records:
            list(records)


def test_parse_countries_list_parsing_whitespace_and_empty_tokens(tmp_path: Path):
    """Test ordered language and neighbour tuple parsing, whitespace trimming, and empty token ignoring."""
    content = (
        b"IN\tIND\t356\t\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\t en , , hi ,   ur \t12345\t PK , , CN ,   \t\n"
    )
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(content)

    with parse_countries(file_path) as records:
        rec = list(records)[0]
        assert rec.languages == ("en", "hi", "ur")
        assert rec.neighbours == ("PK", "CN")


def test_parse_admin1_divisions_valid(tmp_path: Path):
    """Test parsing admin1CodesASCII.txt with compound codes, variable lengths, 00, and unicode names."""
    content = (
        b"US.NY\tNew York\tNew York\t5128581\n"
        b"IN.07\tNational Capital Territory of Delhi\tDelhi\t1273294\n"
        b"GB.00\tGeneral\tGeneral\t2635167\n"
    )
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(content)

    with parse_admin1_divisions(file_path, valid_country_codes=["US", "IN", "GB"]) as records:
        rec_list = list(records)
        assert len(rec_list) == 3
        assert rec_list[0] == Admin1Record(
            code="US.NY",
            country_code="US",
            admin1_code="NY",
            name="New York",
            ascii_name="New York",
            geoname_id=5128581,
        )
        assert rec_list[1].admin1_code == "07"
        assert rec_list[2].admin1_code == "00"


def test_parse_admin1_utf8_independent_names(tmp_path: Path):
    """Test actual UTF-8 Admin1 name parsing and verify name and ascii_name remain independent."""
    content = "DE.BY\tMünchen Region\tMunchen Region\t2867714\n".encode("utf-8")
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(content)

    with parse_admin1_divisions(file_path, valid_country_codes=["DE"]) as records:
        rec = list(records)[0]
        assert rec.name == "München Region"
        assert rec.ascii_name == "Munchen Region"


@pytest.mark.parametrize("bad_compound", ["us.NY", "US . NY", "US. NY"])
def test_parse_admin1_strict_compound_code_validation(tmp_path: Path, bad_compound: str):
    """Test that malformed compound codes (lowercase country, spaces around dot, or space in subdivision) are rejected."""
    content = f"{bad_compound}\tNew York\tNew York\t5128581\n".encode("utf-8")
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError):
        with parse_admin1_divisions(file_path) as records:
            list(records)


@pytest.mark.parametrize("invalid_admin1,match_str", [
    ("USNY\tNew York\tNew York\t5128581\n", "compound admin1 code"),
    ("U1.NY\tNew York\tNew York\t5128581\n", "country component"),
    ("US.\tNew York\tNew York\t5128581\n", "subdivision component"),
    ("US.NY\t\tNew York\t5128581\n", "Missing admin1 name"),
    ("US.NY\tNew York\t\t5128581\n", "Missing admin1 ascii_name"),
    ("US.NY\tNew York\tNew York\tnot_geonameid\n", "geonameid"),
])
def test_parse_admin1_validation_failures(tmp_path: Path, invalid_admin1: str, match_str: str):
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(invalid_admin1.encode("utf-8"))

    with pytest.raises(MalformedDatasetError, match=match_str):
        with parse_admin1_divisions(file_path) as records:
            list(records)


def test_parse_admin1_duplicate_compound_code(tmp_path: Path):
    content = (
        b"US.NY\tNew York\tNew York\t5128581\n"
        b"US.NY\tNew York Duplicate\tNew York\t5128582\n"
    )
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError, match="Duplicate admin1 compound code"):
        with parse_admin1_divisions(file_path) as records:
            list(records)


def test_parse_admin1_duplicate_geoname_id(tmp_path: Path):
    content = (
        b"US.NY\tNew York\tNew York\t5128581\n"
        b"US.CA\tCalifornia\tCalifornia\t5128581\n"
    )
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError, match="Duplicate geonameid"):
        with parse_admin1_divisions(file_path) as records:
            list(records)


def test_parse_admin1_unknown_parent_country(tmp_path: Path):
    content = b"XX.A1\tUnknown Sub\tUnknown Sub\t123456\n"
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError, match="Unknown parent country code"):
        with parse_admin1_divisions(file_path, valid_country_codes=["US", "IN"]) as records:
            list(records)


def test_parse_countries_line_number_context_with_comments_and_blanks(tmp_path: Path):
    """Test that parser validation errors report correct physical line number when preceded by comments and blanks."""
    content = (
        b"# Comment line 1\n"
        b"\n"
        b"# Comment line 3\n"
        b"IN\tIND\t356\t\tIndia\tNew Delhi\tinvalid_area\t1400000000\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1269750\tPK\t\n"
    )
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError) as exc_info:
        with parse_countries(file_path) as records:
            list(records)
    assert "line 4" in str(exc_info.value)


def test_parse_admin1_line_number_context_with_comments_and_blanks(tmp_path: Path):
    """Test that Admin1 validation errors report correct physical line number when preceded by comments and blanks."""
    content = (
        b"# Comment line 1\n"
        b"\n"
        b"US.NY\tNew York\tNew York\tnot_geonameid\n"
    )
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError) as exc_info:
        with parse_admin1_divisions(file_path) as records:
            list(records)
    assert "line 3" in str(exc_info.value)


def test_parse_countries_resource_cleanup_builtins_open(tmp_path: Path):
    """Verify resource cleanup and tracking by patching builtins.open."""
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(b"IN\tIND\t356\t\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1\t\t\n")

    opened_files = []
    original_open = open

    def tracking_open(*args, **kwargs):
        f = original_open(*args, **kwargs)
        opened_files.append(f)
        return f

    with patch("builtins.open", side_effect=tracking_open):
        with parse_countries(file_path) as records:
            for _ in records:
                break

    assert opened_files, "Expected file to be opened via builtins.open"
    assert opened_files[0].closed, "Expected file handle to be closed after early exit"


def test_parse_admin1_resource_cleanup_builtins_open(tmp_path: Path):
    """Verify Admin1 resource cleanup and tracking by patching builtins.open."""
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(b"US.NY\tNew York\tNew York\t5128581\n")

    opened_files = []
    original_open = open

    def tracking_open(*args, **kwargs):
        f = original_open(*args, **kwargs)
        opened_files.append(f)
        return f

    with patch("builtins.open", side_effect=tracking_open):
        with parse_admin1_divisions(file_path) as records:
            for _ in records:
                break

    assert opened_files, "Expected file to be opened via builtins.open"
    assert opened_files[0].closed, "Expected file handle to be closed after early exit"


def test_parse_countries_exception_propagation(tmp_path: Path):
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(b"IN\tIND\t356\t\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1\t\t\n")

    with pytest.raises(ValueError, match="Country app error"):
        with parse_countries(file_path) as records:
            raise ValueError("Country app error")


def test_parse_admin1_exception_propagation(tmp_path: Path):
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(b"US.NY\tNew York\tNew York\t5128581\n")

    with pytest.raises(ValueError, match="Admin1 app error"):
        with parse_admin1_divisions(file_path) as records:
            raise ValueError("Admin1 app error")


def test_parse_countries_keyboard_interrupt_propagation_and_cleanup(tmp_path: Path):
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(b"IN\tIND\t356\t\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1\t\t\n")

    opened_files = []
    original_open = open

    def tracking_open(*args, **kwargs):
        f = original_open(*args, **kwargs)
        opened_files.append(f)
        return f

    with patch("builtins.open", side_effect=tracking_open):
        with pytest.raises(KeyboardInterrupt):
            with parse_countries(file_path) as records:
                raise KeyboardInterrupt()

    assert opened_files, "Expected file to be opened"
    assert opened_files[0].closed, "Expected file handle to be closed on KeyboardInterrupt"


def test_parse_admin1_keyboard_interrupt_propagation_and_cleanup(tmp_path: Path):
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(b"US.NY\tNew York\tNew York\t5128581\n")

    opened_files = []
    original_open = open

    def tracking_open(*args, **kwargs):
        f = original_open(*args, **kwargs)
        opened_files.append(f)
        return f

    with patch("builtins.open", side_effect=tracking_open):
        with pytest.raises(KeyboardInterrupt):
            with parse_admin1_divisions(file_path) as records:
                raise KeyboardInterrupt()

    assert opened_files, "Expected file to be opened"
    assert opened_files[0].closed, "Expected file handle to be closed on KeyboardInterrupt"


def test_parse_countries_geographic_error_chain_preserved(tmp_path: Path):
    """Regression test proving that a caller-raised GeographicDatasetError with a chained ValueError remains exact original."""
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes(b"IN\tIND\t356\t\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1\t\t\n")
    original_exc = GeographicDatasetError("Geo error")
    original_exc.__cause__ = ValueError("Original value error")
    with pytest.raises(GeographicDatasetError) as exc_info:
        with parse_countries(file_path):
            raise original_exc
    assert exc_info.value is original_exc
    assert isinstance(exc_info.value.__cause__, ValueError)


def test_parse_admin1_geographic_error_chain_preserved(tmp_path: Path):
    """Regression test proving that a caller-raised GeographicDatasetError with a chained ValueError remains exact original for Admin1."""
    file_path = tmp_path / "admin1CodesASCII.txt"
    file_path.write_bytes(b"US.NY\tNew York\tNew York\t5128581\n")
    original_exc = GeographicDatasetError("Geo error admin1")
    original_exc.__cause__ = ValueError("Original value error admin1")
    with pytest.raises(GeographicDatasetError) as exc_info:
        with parse_admin1_divisions(file_path):
            raise original_exc
    assert exc_info.value is original_exc
    assert isinstance(exc_info.value.__cause__, ValueError)

def _write_populated_places_zip(tmp_path: Path, rows: list[str]) -> Path:
    """Create a test cities500 ZIP archive."""
    archive_path = tmp_path / "cities500.zip"

    with zipfile.ZipFile(archive_path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("cities500.txt", "\n".join(rows) + "\n")

    return archive_path


def test_parse_populated_places_valid_record(tmp_path: Path):
    """Test parsing a valid populated-place record from cities500.zip."""

    row = (
        "1234567\tMünchen\tMunich\tMunchen\t"
        "48.1372\t11.5756\tP\tPPLA\tDE\t\t"
        "02\t09162\t09162000\t\t1488202\t"
        "519\t519\tEurope/Berlin\t2026-12-06"
    )

    archive_path = _write_populated_places_zip(tmp_path, [row])

    with parse_populated_places(
        archive_path,
        valid_country_codes={"DE"},
    ) as records:
        parsed = list(records)

    assert len(parsed) == 1

    record = parsed[0]

    assert record.geoname_id == 1234567
    assert record.name == "München"
    assert record.ascii_name == "Munich"
    assert str(record.latitude) == "48.1372"
    assert str(record.longitude) == "11.5756"
    assert record.feature_class == "P"
    assert record.feature_code == "PPLA"
    assert record.country_code == "DE"
    assert record.admin1_code == "02"
    assert record.population == 1488202

def _valid_populated_place_fields() -> list[str]:
    return [
        "1234567", "München", "Munich", "Munchen",
        "48.1372", "11.5756", "P", "PPLA", "DE",
        "", "02", "09162", "09162000", "",
        "1488202", "519", "519", "Europe/Berlin",
        "2026-12-06",
    ]


@pytest.mark.parametrize(
    "field_index,invalid_value,match_text",
    [
        (0, "not-an-id", "geonameid"),
        (0, "0", "geonameid"),
        (1, "", "Missing populated-place name"),
        (4, "91", "latitude"),
        (4, "NaN", "latitude"),
        (4, "", "latitude"),
        (5, "181", "longitude"),
        (5, "inf", "longitude"),
        (5, "", "longitude"),
        (6, "A", "feature class"),
        (7, "", "feature code"),
        (8, "DEU", "country code"),
        (8, "de", "country code"),
        (14, "-1", "population"),
        (14, "invalid", "population"),
        (18, "2026-02-30", "modification date"),
        (18, "2026/12/06", "modification date"),
    ],
)
def test_parse_populated_places_validation_failures(
    tmp_path: Path,
    field_index: int,
    invalid_value: str,
    match_text: str,
):
    fields = _valid_populated_place_fields()
    fields[field_index] = invalid_value

    archive_path = _write_populated_places_zip(
        tmp_path,
        ["\t".join(fields)],
    )

    with pytest.raises(MalformedDatasetError, match=match_text):
        with parse_populated_places(
            archive_path,
            valid_country_codes={"DE"},
        ) as records:
            list(records)


def test_parse_populated_places_unknown_country(tmp_path: Path):
    fields = _valid_populated_place_fields()

    archive_path = _write_populated_places_zip(
        tmp_path,
        ["\t".join(fields)],
    )

    with pytest.raises(
        MalformedDatasetError,
        match="Unknown parent country code",
    ):
        with parse_populated_places(
            archive_path,
            valid_country_codes={"US"},
        ) as records:
            list(records)


def test_parse_populated_places_duplicate_geoname_id(tmp_path: Path):
    fields = _valid_populated_place_fields()
    row = "\t".join(fields)

    archive_path = _write_populated_places_zip(
        tmp_path,
        [row, row],
    )

    with pytest.raises(
        MalformedDatasetError,
        match="Duplicate geonameid",
    ):
        with parse_populated_places(archive_path) as records:
            list(records)


def test_parse_populated_places_preserves_admin1_zero_code(tmp_path: Path):
    fields = _valid_populated_place_fields()
    fields[10] = "00"

    archive_path = _write_populated_places_zip(
        tmp_path,
        ["\t".join(fields)],
    )

    with parse_populated_places(archive_path) as records:
        parsed = list(records)

    assert parsed[0].admin1_code == "00"


def test_parse_populated_places_optional_fields(tmp_path: Path):
    fields = _valid_populated_place_fields()
    fields[2] = ""
    fields[10] = ""
    fields[11] = ""
    fields[14] = ""

    archive_path = _write_populated_places_zip(
        tmp_path,
        ["\t".join(fields)],
    )

    with parse_populated_places(archive_path) as records:
        parsed = list(records)

    assert parsed[0].ascii_name is None
    assert parsed[0].admin1_code is None
    assert parsed[0].admin2_code is None
    assert parsed[0].population is None


def test_parse_populated_places_wrong_column_count(tmp_path: Path):
    fields = _valid_populated_place_fields()
    fields.pop()

    archive_path = _write_populated_places_zip(
        tmp_path,
        ["\t".join(fields)],
    )

    with pytest.raises(
        MalformedDatasetError,
        match="Column count mismatch",
    ):
        with parse_populated_places(archive_path) as records:
            list(records)


@pytest.mark.parametrize(
    "admin2_value",
    ["001", "A01", "00"],
)
def test_parse_populated_places_preserves_admin2_code(
    tmp_path: Path,
    admin2_value: str,
):
    fields = _valid_populated_place_fields()
    fields[11] = admin2_value

    archive_path = _write_populated_places_zip(
        tmp_path,
        ["\t".join(fields)],
    )

    with parse_populated_places(archive_path) as records:
        parsed = list(records)

    assert parsed[0].admin2_code == admin2_value

def test_parse_admin2_divisions_valid_preserves_code_components(
    tmp_path: Path,
):
    """Preserve leading zeros, alphanumeric components, and source names."""
    content = (
        "US.NY.001\tCounty One\tCounty One\t123456\n"
        "IN.07.A01\tDistrict One\tDistrict One\t234567\n"
        "GB.00.00\tGeneral District\tGeneral District\t345678\n"
        "DE.06.001\tM\u00fcnchen\tMunchen\t456789\n"
    ).encode("utf-8")

    file_path = tmp_path / "admin2Codes.txt"
    file_path.write_bytes(content)

    with parse_admin2_divisions(file_path) as records:
        rec_list = list(records)

    assert len(rec_list) == 4

    assert rec_list[0] == Admin2Record(
        code="US.NY.001",
        country_code="US",
        admin1_code="NY",
        admin2_code="001",
        name="County One",
        ascii_name="County One",
        geoname_id=123456,
    )

    assert rec_list[1].admin1_code == "07"
    assert rec_list[1].admin2_code == "A01"
    assert rec_list[2].admin1_code == "00"
    assert rec_list[2].admin2_code == "00"
    assert rec_list[3].name == "M\u00fcnchen"
    assert rec_list[3].ascii_name == "Munchen"


@pytest.mark.parametrize(
    "invalid_code,match_str",
    [
        ("USNY001", "compound admin2 code"),
        ("US.NY", "compound admin2 code"),
        ("US.NY.001.EXTRA", "compound admin2 code"),
        ("us.NY.001", "country component"),
        ("U1.NY.001", "country component"),
        ("US..001", "compound admin2 code"),
        ("US.NY.", "compound admin2 code"),
        ("US.NY .001", "admin1 component"),
        ("US.NY. 01", "admin2 component"),
    ],
)
def test_parse_admin2_strict_compound_code_validation(
    tmp_path: Path,
    invalid_code: str,
    match_str: str,
):
    content = (
        f"{invalid_code}\tDistrict\tDistrict\t123456\n"
    ).encode("utf-8")

    file_path = tmp_path / "admin2Codes.txt"
    file_path.write_bytes(content)

    with pytest.raises(MalformedDatasetError, match=match_str):
        with parse_admin2_divisions(file_path) as records:
            list(records)


@pytest.mark.parametrize(
    "invalid_row,match_str",
    [
        ("US.NY.001\t\tDistrict\t123456\n", "Missing admin2 name"),
        ("US.NY.001\tDistrict\t\t123456\n", "Missing admin2 ascii_name"),
        ("US.NY.001\tDistrict\tDistrict\tnot_an_id\n", "geonameid"),
        ("US.NY.001\tDistrict\tDistrict\t0\n", "geonameid"),
        ("US.NY.001\tDistrict\tDistrict\t\n", "geonameid"),
        ("US.NY.001\tDistrict\tDistrict\t+123\n", "geonameid"),
        ("US.NY.001\tDistrict\tDistrict\t1_234\n", "geonameid"),
        ("US.NY.001\tDistrict\tDistrict\t\u0661\u0662\u0663\n", "geonameid"),
    ],
)
def test_parse_admin2_validation_failures(
    tmp_path: Path,
    invalid_row: str,
    match_str: str,
):
    file_path = tmp_path / "admin2Codes.txt"
    file_path.write_text(invalid_row, encoding="utf-8")

    with pytest.raises(MalformedDatasetError, match=match_str):
        with parse_admin2_divisions(file_path) as records:
            list(records)


def test_parse_admin2_duplicate_compound_code(tmp_path: Path):
    content = (
        b"US.NY.001\tDistrict One\tDistrict One\t123456\n"
        b"US.NY.001\tDuplicate District\tDuplicate District\t234567\n"
    )

    file_path = tmp_path / "admin2Codes.txt"
    file_path.write_bytes(content)

    with pytest.raises(
        MalformedDatasetError,
        match="Duplicate admin2 compound code",
    ):
        with parse_admin2_divisions(file_path) as records:
            list(records)


def test_parse_admin2_duplicate_geoname_id(tmp_path: Path):
    content = (
        b"US.NY.001\tDistrict One\tDistrict One\t123456\n"
        b"US.CA.002\tDistrict Two\tDistrict Two\t123456\n"
    )

    file_path = tmp_path / "admin2Codes.txt"
    file_path.write_bytes(content)

    with pytest.raises(
        MalformedDatasetError,
        match="Duplicate geonameid",
    ):
        with parse_admin2_divisions(file_path) as records:
            list(records)


def test_parse_admin2_does_not_resolve_parent_existence(
    tmp_path: Path,
):
    """Parent resolution belongs to the audit, not the source parser."""
    content = b"ZZ.UNKNOWN.A01\tSample District\tSample District\t123456\n"

    file_path = tmp_path / "admin2Codes.txt"
    file_path.write_bytes(content)

    with parse_admin2_divisions(file_path) as records:
        parsed = list(records)

    assert len(parsed) == 1
    assert parsed[0].country_code == "ZZ"
    assert parsed[0].admin1_code == "UNKNOWN"
    assert parsed[0].admin2_code == "A01"
