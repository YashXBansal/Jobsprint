"""Comprehensive automated pytest suite for GeoNames country persistence importer."""

from pathlib import Path
from unittest.mock import patch
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.job import GeographicPlace
from app.services.geonames.exceptions import (
    MalformedDatasetError,
    PersistenceConflictError,
)
from app.services.geonames.importer import import_countries


def _write_country_file(tmp_path: Path, lines: list[str]) -> Path:
    file_path = tmp_path / "countryInfo.txt"
    file_path.write_bytes("\n".join(lines).encode("utf-8"))
    return file_path


def test_import_countries_new_insertion_and_mapping(db_session: Session, tmp_path: Path):
    """Test new country insertion, normalized name calculation, and exact column mapping."""
    lines = [
        "DE\tDEU\t276\tGM\tMünchenland\tBerlin\t357022\t83240000\tEU\t.de\tEUR\tEuro\t49\t#####\t\\d{5}\tde\t2921044\tAT,FR\t",
        "XK\tXKX\t0\t\tKosovo\tPristina\t10887\t\tEU\t.xk\tEUR\tEuro\t381\t\t\tsq,sr\t8317585\tAL,RS\t",
    ]
    file_path = _write_country_file(tmp_path, lines)

    count = import_countries(db_session, file_path)
    assert count == 2

    de = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.identity_key == "country:DE")
    ).scalar_one()
    assert de.country_code == "DE"
    assert de.name == "Münchenland"
    assert de.normalized_name == "munchenland"
    assert de.geonames_id == 2921044
    assert de.population == 83240000
    assert de.place_type == "country"
    assert de.is_curated is False
    assert de.parent_place_id is None
    assert de.subdivision_code is None
    assert de.latitude is None
    assert de.longitude is None

    xk = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.identity_key == "country:XK")
    ).scalar_one()
    assert xk.population is None
    assert xk.geonames_id == 8317585


def test_import_countries_idempotency_and_update(db_session: Session, tmp_path: Path):
    """Test repeat import idempotency and updating non-curated country fields."""
    initial_lines = [
        "IN\tIND\t356\tIN\tIndia\tNew Delhi\t3287263\t1380000000\tAS\t.in\tINR\tRupee\t91\t######\t\\d{6}\ten,hi\t1269750\tPK,CN\t"
    ]
    file_path = _write_country_file(tmp_path, initial_lines)

    assert import_countries(db_session, file_path) == 1
    first = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.identity_key == "country:IN")
    ).scalar_one()
    original_id = first.id

    # Repeat identical import
    assert import_countries(db_session, file_path) == 1
    second = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.identity_key == "country:IN")
    ).scalar_one()
    assert second.id == original_id

    # Update name and population
    updated_lines = [
        "IN\tIND\t356\tIN\tRepublic of India\tNew Delhi\t3287263\t1428000000\tAS\t.in\tINR\tRupee\t91\t######\t\\d{6}\ten,hi\t1269750\tPK,CN\t"
    ]
    file_path_updated = _write_country_file(tmp_path, updated_lines)
    assert import_countries(db_session, file_path_updated) == 1

    updated = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.identity_key == "country:IN")
    ).scalar_one()
    assert updated.id == original_id
    assert updated.name == "Republic of India"
    assert updated.normalized_name == "republic of india"
    assert updated.population == 1428000000


def test_import_countries_source_authoritative_population_null(db_session: Session, tmp_path: Path):
    """Test that importing a country with a blank population overwrites an existing non-NULL population."""
    existing = GeographicPlace(
        identity_key="country:IT",
        geonames_id=3175395,
        country_code="IT",
        name="Italy",
        normalized_name="italy",
        population=60000000,
        place_type="country",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    # Source line with blank population field (field index 7)
    lines = [
        "IT\tITA\t380\tIT\tItaly\tRome\t301340\t\tEU\t.it\tEUR\tEuro\t39\t#####\t\\d{5}\tit\t3175395\tFR,CH\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    assert import_countries(db_session, file_path) == 1
    refreshed = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.id == existing.id)
    ).scalar_one()
    assert refreshed.population is None


def test_import_countries_claim_null_geonames_id(db_session: Session, tmp_path: Path):
    """Test claiming geonames_id when existing identity matches and geonames_id is NULL."""
    existing = GeographicPlace(
        identity_key="country:JP",
        geonames_id=None,
        country_code="JP",
        name="Japan Legacy",
        normalized_name="japan legacy",
        population=120000000,
        place_type="country",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    lines = [
        "JP\tJPN\t392\tJA\tJapan\tTokyo\t377835\t125800000\tAS\t.jp\tJPY\tYen\t81\t###-####\t\\d{7}\tja\t1861060\t\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    assert import_countries(db_session, file_path) == 1
    refreshed = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.id == existing.id)
    ).scalar_one()
    assert refreshed.geonames_id == 1861060
    assert refreshed.name == "Japan"
    assert refreshed.population == 125800000


def test_import_countries_conflict_different_non_null_geonames_id(db_session: Session, tmp_path: Path):
    """Test abort when identity matches but existing non-NULL geonames_id differs."""
    existing = GeographicPlace(
        identity_key="country:FR",
        geonames_id=9999999,
        country_code="FR",
        name="France",
        normalized_name="france",
        place_type="country",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    lines = [
        "FR\tFRA\t250\tFR\tFrance\tParis\t547030\t67390000\tEU\t.fr\tEUR\tEuro\t33\t#####\t\\d{5}\tfr\t3017382\tES,DE\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with pytest.raises(PersistenceConflictError, match="differs from incoming geoname_id"):
        import_countries(db_session, file_path)


def test_import_countries_conflict_geonames_id_different_identity(db_session: Session, tmp_path: Path):
    """Test abort when geonames_id matches a row with a different identity_key."""
    existing = GeographicPlace(
        identity_key="country:ZZ",
        geonames_id=2635167,
        country_code="ZZ",
        name="Wrong Identity",
        normalized_name="wrong identity",
        place_type="country",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    lines = [
        "GB\tGBR\t826\tUK\tUnited Kingdom\tLondon\t244820\t67220000\tEU\t.uk\tGBP\tPound\t44\t@# #@@\t[A-Z]{2}\ten\t2635167\tIE\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with pytest.raises(PersistenceConflictError, match="differs from incoming 'country:GB'"):
        import_countries(db_session, file_path)


def test_import_countries_split_brain_conflict(db_session: Session, tmp_path: Path):
    """Test abort when identity_key and geonames_id match two distinct existing rows."""
    row_a = GeographicPlace(
        identity_key="country:CA",
        geonames_id=111111,
        country_code="CA",
        name="Canada A",
        normalized_name="canada a",
        place_type="country",
        is_curated=False,
    )
    row_b = GeographicPlace(
        identity_key="country:CB",
        geonames_id=6251999,
        country_code="CB",
        name="Canada B",
        normalized_name="canada b",
        place_type="country",
        is_curated=False,
    )
    db_session.add_all([row_a, row_b])
    db_session.flush()

    lines = [
        "CA\tCAN\t124\tCA\tCanada\tOttawa\t9984670\t38000000\tNA\t.ca\tCAD\tDollar\t1\t@# #@#\t\ten,fr\t6251999\tUS\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with pytest.raises(PersistenceConflictError, match="Split-brain conflict"):
        import_countries(db_session, file_path)


def test_import_countries_structural_invariant_wrong_place_type(db_session: Session, tmp_path: Path):
    """Test that matching identifiers with incorrect place_type raises PersistenceConflictError."""
    existing = GeographicPlace(
        identity_key="country:IT",
        geonames_id=3175395,
        country_code="IT",
        name="Italy Sub",
        normalized_name="italy sub",
        place_type="subdivision",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    lines = [
        "IT\tITA\t380\tIT\tItaly\tRome\t301340\t59000000\tEU\t.it\tEUR\tEuro\t39\t#####\t\\d{5}\tit\t3175395\tFR,CH\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with pytest.raises(PersistenceConflictError, match="expected place_type='country'"):
        import_countries(db_session, file_path)


def test_import_countries_structural_invariant_wrong_country_code(db_session: Session, tmp_path: Path):
    """Test that matching identifiers with incorrect country_code raises PersistenceConflictError."""
    existing = GeographicPlace(
        identity_key="country:ES",
        geonames_id=2510769,
        country_code="XX",
        name="Spain",
        normalized_name="spain",
        place_type="country",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    lines = [
        "ES\tESP\t724\tSP\tSpain\tMadrid\t505990\t47400000\tEU\t.es\tEUR\tEuro\t34\t#####\t\\d{5}\tes\t2510769\tPT,FR\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with pytest.raises(PersistenceConflictError, match="expected country_code='ES'"):
        import_countries(db_session, file_path)


def test_import_countries_structural_invariant_non_null_parent(db_session: Session, tmp_path: Path):
    """Test that matching identifiers with non-null parent_place_id raises PersistenceConflictError."""
    parent_id = GeographicPlace(
        identity_key="country:US",
        geonames_id=6252001,
        country_code="US",
        name="United States",
        normalized_name="united states",
        place_type="country",
    )
    db_session.add(parent_id)
    db_session.flush()

    existing = GeographicPlace(
        identity_key="country:MX",
        geonames_id=3996063,
        country_code="MX",
        parent_place_id=parent_id.id,
        name="Mexico",
        normalized_name="mexico",
        place_type="country",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    lines = [
        "MX\tMEX\t484\tMX\tMexico\tMexico City\t1964375\t128000000\tNA\t.mx\tMXN\tPeso\t52\t#####\t\\d{5}\tes\t3996063\tUS\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with pytest.raises(PersistenceConflictError, match="expected parent_place_id=None"):
        import_countries(db_session, file_path)


def test_import_countries_structural_invariant_non_null_subdivision_code(db_session: Session, tmp_path: Path):
    """Test that matching identifiers with non-null subdivision_code raises PersistenceConflictError."""
    existing = GeographicPlace(
        identity_key="country:NL",
        geonames_id=2750405,
        country_code="NL",
        subdivision_code="NH",
        name="Netherlands",
        normalized_name="netherlands",
        place_type="country",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    lines = [
        "NL\tNLD\t528\tNL\tNetherlands\tAmsterdam\t41850\t17500000\tEU\t.nl\tEUR\tEuro\t31\t#### [A-Z]{2}\t\\d{4}[A-Z]{2}\tnl\t2750405\tBE,DE\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with pytest.raises(PersistenceConflictError, match="expected subdivision_code=None"):
        import_countries(db_session, file_path)


def test_import_countries_curated_structural_invariant_violation(db_session: Session, tmp_path: Path):
    """Test that a curated row with inconsistent structural attributes raises a conflict (using String(2) country_code="XX")."""
    existing = GeographicPlace(
        identity_key="country:SE",
        geonames_id=2661886,
        country_code="XX",
        name="Curated Sweden",
        normalized_name="curated sweden",
        place_type="country",
        is_curated=True,
    )
    db_session.add(existing)
    db_session.flush()

    lines = [
        "SE\tSWE\t752\tSW\tSweden\tStockholm\t450295\t10400000\tEU\t.se\tSEK\tKrona\t46\tSE-### ##\t\\d{3} \\d{2}\tsv\t2661886\tNO,FI\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with pytest.raises(PersistenceConflictError, match="expected country_code='SE'"):
        import_countries(db_session, file_path)


def test_import_countries_curated_protection(db_session: Session, tmp_path: Path):
    """Test that curated records pass conflict & invariant checks, are counted as processed, and remain unmodified."""
    curated = GeographicPlace(
        identity_key="country:AU",
        geonames_id=2077456,
        country_code="AU",
        name="Curated Australia",
        normalized_name="curated australia",
        population=25000000,
        place_type="country",
        is_curated=True,
    )
    db_session.add(curated)
    db_session.flush()

    lines = [
        "AU\tAUS\t036\tAS\tAustralia Overwrite Attempt\tCanberra\t7686850\t26000000\tOC\t.au\tAUD\tDollar\t61\t####\t\\d{4}\ten\t2077456\t\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    assert import_countries(db_session, file_path) == 1
    refreshed = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.id == curated.id)
    ).scalar_one()
    assert refreshed.name == "Curated Australia"
    assert refreshed.normalized_name == "curated australia"
    assert refreshed.population == 25000000
    assert refreshed.is_curated is True


def test_import_countries_atomic_rollback(db_session: Session, tmp_path: Path):
    """Test that an error (e.g. PersistenceConflictError) during batch import rolls back preceding valid insertions."""
    # Seed a conflicting country that will trigger a conflict on the second line of the input
    conflicting = GeographicPlace(
        identity_key="country:BE",
        geonames_id=9999999,
        country_code="BE",
        name="Existing Conflict Belgium",
        normalized_name="existing conflict belgium",
        place_type="country",
        is_curated=False,
    )
    db_session.add(conflicting)
    db_session.flush()

    # Input file with one valid new country first (Portugal), followed by conflicting country (Belgium)
    lines = [
        "PT\tPRT\t620\tPO\tPortugal\tLisbon\t92212\t10300000\tEU\t.pt\tEUR\tEuro\t351\t####-###\t\\d{4}-\\d{3}\tpt\t2264397\tES\t",
        "BE\tBEL\t056\tBE\tBelgium\tBrussels\t30528\t11500000\tEU\t.be\tEUR\tEuro\t32\t####\t\\d{4}\tnl,fr,de\t2800866\tFR,NL,DE\t",
    ]
    file_path = _write_country_file(tmp_path, lines)

    # Caller-owned transaction block / subtransaction context using db_session
    with pytest.raises(PersistenceConflictError):
        with db_session.begin_nested():
            import_countries(db_session, file_path)

    # Assert that Portugal (the first valid country) was rolled back and is absent from the database
    pt = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.identity_key == "country:PT")
    ).scalar_one_or_none()
    assert pt is None


def test_import_countries_parser_and_normalization_failure_propagation(db_session: Session, tmp_path: Path):
    """Test that parser and normalization errors propagate cleanly."""
    bad_parser_file = _write_country_file(
        tmp_path,
        ["BAD\tIND\t356\tIN\tIndia\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1\t\t"],
    )
    with pytest.raises(MalformedDatasetError):
        import_countries(db_session, bad_parser_file)

    long_name = "A" * 121
    bad_norm_file = _write_country_file(
        tmp_path,
        [f"IN\tIND\t356\tIN\t{long_name}\tNew Delhi\t1\t1\tAS\t.in\tINR\tRupee\t91\t\t\ten\t1\t\t"],
    )
    with pytest.raises(MalformedDatasetError):
        import_countries(db_session, bad_norm_file)


def test_import_countries_transaction_ownership(db_session: Session, tmp_path: Path):
    """Verify importer flushes without calling commit or rollback, allowing caller-owned rollback."""
    lines = [
        "BR\tBRA\t076\tBR\tBrazil\tBrasilia\t8511965\t214000000\tSA\t.br\tBRL\tReal\t55\t#####-###\t\\d{8}\tpt\t3469034\tAR,CO\t"
    ]
    file_path = _write_country_file(tmp_path, lines)

    with (
        patch.object(db_session, "commit", wraps=db_session.commit) as mock_commit,
        patch.object(db_session, "rollback", wraps=db_session.rollback) as mock_rollback,
    ):
        assert import_countries(db_session, file_path) == 1
        assert mock_commit.call_count == 0
        assert mock_rollback.call_count == 0

    br = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.identity_key == "country:BR")
    ).scalar_one_or_none()
    assert br is not None

    db_session.rollback()
    br_after_rollback = db_session.execute(
        select(GeographicPlace).where(GeographicPlace.identity_key == "country:BR")
    ).scalar_one_or_none()
    assert br_after_rollback is None