
from pathlib import Path
import zipfile

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session
from unittest.mock import patch

from app.models.job import GeographicPlace
from app.services.geonames.exceptions import PersistenceConflictError
from app.services.geonames.importer import import_populated_places


def _seed_country(session: Session, code="DE", geonames_id=2921044):
    country = GeographicPlace(
        identity_key=f"country:{code}",
        geonames_id=geonames_id,
        country_code=code,
        name="Germany",
        normalized_name="germany",
        place_type="country",
        is_curated=False,
    )
    session.add(country)
    session.flush()
    return country


def _seed_subdivision(session, country, geonames_id=2951839):
    subdivision = GeographicPlace(
        identity_key=f"geoname:{geonames_id}",
        geonames_id=geonames_id,
        country_code=country.country_code,
        parent_place_id=country.id,
        name="Bayern",
        normalized_name="bayern",
        place_type="subdivision",
        is_curated=False,
    )
    session.add(subdivision)
    session.flush()
    return subdivision


def _write_admin1(tmp_path: Path, lines: list[str]) -> Path:
    path = tmp_path / "admin1CodesASCII.txt"
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


def _write_cities(tmp_path: Path, rows: list[str]) -> Path:
    path = tmp_path / "cities500.zip"

    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("cities500.txt", "\n".join(rows) + "\n")

    return path


def _city_row(
    geoname_id=1234567,
    name="München",
    country="DE",
    admin1="02",
    population=1488202,
    feature_code="PPLA",
):
    fields = [
        str(geoname_id),
        name,
        "Munich",
        "Munchen",
        "48.1372",
        "11.5756",
        "P",
        feature_code,
        country,
        "",
        admin1 or "",
        "",
        "",
        "",
        "" if population is None else str(population),
        "",
        "",
        "Europe/Berlin",
        "2026-12-06",
    ]
    return "\t".join(fields)


def test_city_without_admin1_links_directly_to_country(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)

    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(admin1="")],
    )

    assert import_populated_places(
        db_session, city_file, admin_file
    ) == 1

    city = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one()

    assert city.parent_place_id == country.id
    assert city.place_type == "city"


def test_admin1_zero_resolves_exact_existing_reference(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)

    general = _seed_subdivision(
        db_session,
        country,
        geonames_id=999999,
    )

    admin_file = _write_admin1(
        tmp_path,
        ["DE.00\tGeneral\tGeneral\t999999"],
    )

    city_file = _write_cities(
        tmp_path,
        [_city_row(admin1="00")],
    )

    assert import_populated_places(
        db_session, city_file, admin_file
    ) == 1

    city = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one()

    assert city.parent_place_id == general.id


def test_admin1_zero_falls_back_to_country_when_unmapped(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)

    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(admin1="00")],
    )

    assert import_populated_places(
        db_session, city_file, admin_file
    ) == 1

    city = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one()

    assert city.parent_place_id == country.id


def test_unknown_nonzero_admin1_fails(
    db_session: Session,
    tmp_path: Path,
):
    _seed_country(db_session)

    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(admin1="99")],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="Unknown Admin1 mapping",
    ):
        import_populated_places(
            db_session, city_file, admin_file
        )


def test_missing_parent_country_fails(
    db_session: Session,
    tmp_path: Path,
):
    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(admin1="")],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="Missing parent country",
    ):
        import_populated_places(
            db_session, city_file, admin_file
        )


def test_city_import_is_idempotent_and_updates_source_fields(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )

    first_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    assert import_populated_places(
        db_session, first_file, admin_file
    ) == 1

    first = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one()

    original_id = first.id

    # Repeating the same import must not create a duplicate.
    assert import_populated_places(
        db_session, first_file, admin_file
    ) == 1

    repeated = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one()

    assert repeated.id == original_id

    updated_file = _write_cities(
        tmp_path,
        [
            _city_row(
                name="München Updated",
                population=1500000,
            )
        ],
    )

    assert import_populated_places(
        db_session, updated_file, admin_file
    ) == 1

    updated = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one()

    assert updated.id == original_id
    assert updated.name == "München Updated"
    assert updated.normalized_name == "munchen updated"
    assert updated.population == 1500000
    assert updated.parent_place_id == subdivision.id


def test_curated_city_is_not_overwritten(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    curated = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=1234567,
        country_code="DE",
        parent_place_id=subdivision.id,
        name="Curated Munich",
        normalized_name="curated munich",
        population=1000000,
        latitude=48.0,
        longitude=11.0,
        place_type="city",
        is_curated=True,
    )

    db_session.add(curated)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )

    city_file = _write_cities(
        tmp_path,
        [
            _city_row(
                name="Source Munich",
                population=1500000,
            )
        ],
    )

    assert import_populated_places(
        db_session, city_file, admin_file
    ) == 1

    refreshed = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.id == curated.id
        )
    ).scalar_one()

    assert refreshed.name == "Curated Munich"
    assert refreshed.normalized_name == "curated munich"
    assert refreshed.population == 1000000
    assert float(refreshed.latitude) == pytest.approx(48.0)
    assert float(refreshed.longitude) == pytest.approx(11.0)
    assert refreshed.is_curated is True


def test_missing_admin1_subdivision_fails(
    db_session: Session,
    tmp_path: Path,
):
    """A non-zero Admin1 code must resolve to an existing subdivision."""

    _seed_country(db_session)

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )
    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="Missing parent subdivision",
    ):
        import_populated_places(
            db_session,
            city_file,
            admin_file,
        )


def test_admin1_parent_identity_mismatch_fails(
    db_session: Session,
    tmp_path: Path,
):
    """A matching GeoNames ID with an incorrect identity must fail."""

    country = _seed_country(db_session)

    wrong_subdivision = GeographicPlace(
        identity_key="geoname:999999",
        geonames_id=2951839,
        country_code="DE",
        parent_place_id=country.id,
        name="Bayern",
        normalized_name="bayern",
        place_type="subdivision",
        is_curated=False,
    )

    db_session.add(wrong_subdivision)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )
    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="Admin1 parent identity conflict",
    ):
        import_populated_places(
            db_session,
            city_file,
            admin_file,
        )


def test_admin1_parent_wrong_place_type_fails(
    db_session: Session,
    tmp_path: Path,
):
    """An Admin1 parent cannot be a city or district."""

    country = _seed_country(db_session)

    wrong_subdivision = GeographicPlace(
        identity_key="geoname:2951839",
        geonames_id=2951839,
        country_code="DE",
        parent_place_id=country.id,
        name="Bayern",
        normalized_name="bayern",
        place_type="city",
        is_curated=False,
    )

    db_session.add(wrong_subdivision)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )
    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="expected place_type='subdivision'",
    ):
        import_populated_places(
            db_session,
            city_file,
            admin_file,
        )


def test_admin1_parent_wrong_country_parent_fails(
    db_session: Session,
    tmp_path: Path,
):
    """An Admin1 subdivision must belong to its canonical country."""

    country = _seed_country(db_session)

    other_country = _seed_country(
        db_session,
        code="NL",
        geonames_id=2750405,
    )

    wrong_subdivision = GeographicPlace(
        identity_key="geoname:2951839",
        geonames_id=2951839,
        country_code="DE",
        parent_place_id=other_country.id,
        name="Bayern",
        normalized_name="bayern",
        place_type="subdivision",
        is_curated=False,
    )

    db_session.add(wrong_subdivision)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )
    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="expected parent_place_id=",
    ):
        import_populated_places(
            db_session,
            city_file,
            admin_file,
        )


def test_city_identity_with_different_geonames_id_fails(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    existing = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=7654321,
        country_code="DE",
        parent_place_id=subdivision.id,
        name="Existing City",
        normalized_name="existing city",
        place_type="city",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )
    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="differs from incoming geoname_id",
    ):
        import_populated_places(
            db_session, city_file, admin_file
        )


def test_city_geonames_id_with_different_identity_fails(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    existing = GeographicPlace(
        identity_key="geoname:9999999",
        geonames_id=1234567,
        country_code="DE",
        parent_place_id=subdivision.id,
        name="Existing City",
        normalized_name="existing city",
        place_type="city",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )
    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="differs from incoming",
    ):
        import_populated_places(
            db_session, city_file, admin_file
        )


def test_city_split_brain_conflict_fails(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    row_by_identity = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=1111111,
        country_code="DE",
        parent_place_id=subdivision.id,
        name="Identity Match",
        normalized_name="identity match",
        place_type="city",
        is_curated=False,
    )

    row_by_geonames = GeographicPlace(
        identity_key="geoname:9999999",
        geonames_id=1234567,
        country_code="DE",
        parent_place_id=subdivision.id,
        name="GeoNames Match",
        normalized_name="geonames match",
        place_type="city",
        is_curated=False,
    )

    db_session.add_all([
        row_by_identity,
        row_by_geonames,
    ])
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )
    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="Split-brain conflict",
    ):
        import_populated_places(
            db_session, city_file, admin_file
        )


def test_city_import_claims_null_geonames_id(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    existing = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=None,
        country_code="DE",
        parent_place_id=subdivision.id,
        name="Munich Legacy",
        normalized_name="munich legacy",
        place_type="city",
        is_curated=False,
    )

    db_session.add(existing)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )
    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    assert import_populated_places(
        db_session, city_file, admin_file
    ) == 1

    db_session.refresh(existing)

    assert existing.geonames_id == 1234567
    assert existing.name == "München"
    assert existing.normalized_name == "munchen"
    assert existing.is_curated is False


def test_city_import_batch_failure_rolls_back_previous_batch(
    db_session: Session,
    tmp_path: Path,
):
    """A caller-owned transaction must roll back earlier flushed batches."""

    _seed_country(db_session)
    _seed_subdivision(db_session, db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "country:DE"
        )
    ).scalar_one())

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )

    city_file = _write_cities(
        tmp_path,
        [
            _city_row(geoname_id=1234567, admin1="02"),
            _city_row(geoname_id=1234568, admin1="99"),
        ],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="Unknown Admin1 mapping",
    ):
        with db_session.begin_nested():
            import_populated_places(
                db_session,
                city_file,
                admin_file,
                batch_size=1,
            )

    # The first batch was flushed, but the caller's
    # savepoint rollback must remove it.
    first_city = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one_or_none()

    assert first_city is None


def test_city_import_does_not_commit_or_rollback(
    db_session: Session,
    tmp_path: Path,
):
    """The importer must leave transaction ownership to its caller."""

    country = _seed_country(db_session)
    _seed_subdivision(db_session, country)

    admin_file = _write_admin1(
        tmp_path,
        ["DE.02\tBayern\tBavaria\t2951839"],
    )

    city_file = _write_cities(
        tmp_path,
        [_city_row()],
    )

    with (
        patch.object(
            db_session,
            "commit",
            wraps=db_session.commit,
        ) as mock_commit,
        patch.object(
            db_session,
            "rollback",
            wraps=db_session.rollback,
        ) as mock_rollback,
    ):
        assert import_populated_places(
            db_session,
            city_file,
            admin_file,
        ) == 1

        assert mock_commit.call_count == 0
        assert mock_rollback.call_count == 0

    city = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one_or_none()

    assert city is not None

    # The caller can still roll back the import.
    db_session.rollback()

    city_after_rollback = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one_or_none()

    assert city_after_rollback is None


def test_existing_city_wrong_place_type_fails(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    existing = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=1234567,
        country_code="DE",
        parent_place_id=subdivision.id,
        name="Munich",
        normalized_name="munich",
        place_type="district",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path, ["DE.02\tBayern\tBavaria\t2951839"]
    )
    city_file = _write_cities(tmp_path, [_city_row()])

    with pytest.raises(
        PersistenceConflictError,
        match="expected place_type='city'",
    ):
        import_populated_places(db_session, city_file, admin_file)


def test_existing_city_wrong_country_code_fails(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    existing = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=1234567,
        country_code="US",
        parent_place_id=subdivision.id,
        name="Munich",
        normalized_name="munich",
        place_type="city",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path, ["DE.02\tBayern\tBavaria\t2951839"]
    )
    city_file = _write_cities(tmp_path, [_city_row()])

    with pytest.raises(
        PersistenceConflictError,
        match="expected country_code='DE'",
    ):
        import_populated_places(db_session, city_file, admin_file)


def test_existing_city_wrong_parent_fails(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    other_country = _seed_country(
        db_session,
        code="NL",
        geonames_id=2750405,
    )
    other_subdivision = _seed_subdivision(
        db_session,
        other_country,
        geonames_id=4000001,
    )

    existing = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=1234567,
        country_code="DE",
        parent_place_id=other_subdivision.id,
        name="Munich",
        normalized_name="munich",
        place_type="city",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path, ["DE.02\tBayern\tBavaria\t2951839"]
    )
    city_file = _write_cities(tmp_path, [_city_row()])

    with pytest.raises(
        PersistenceConflictError,
        match="expected parent_place_id=",
    ):
        import_populated_places(db_session, city_file, admin_file)


def test_existing_city_non_null_subdivision_code_fails(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    existing = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=1234567,
        country_code="DE",
        subdivision_code="DE-BY",
        parent_place_id=subdivision.id,
        name="Munich",
        normalized_name="munich",
        place_type="city",
        is_curated=False,
    )
    db_session.add(existing)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path, ["DE.02\tBayern\tBavaria\t2951839"]
    )
    city_file = _write_cities(tmp_path, [_city_row()])

    with pytest.raises(
        PersistenceConflictError,
        match="expected subdivision_code=None",
    ):
        import_populated_places(db_session, city_file, admin_file)


def test_curated_city_structural_violation_still_fails(
    db_session: Session,
    tmp_path: Path,
):
    """Structural validation must happen before curated protection."""

    country = _seed_country(db_session)
    subdivision = _seed_subdivision(db_session, country)

    curated = GeographicPlace(
        identity_key="geoname:1234567",
        geonames_id=1234567,
        country_code="DE",
        parent_place_id=subdivision.id,
        name="Curated Munich",
        normalized_name="curated munich",
        place_type="district",
        is_curated=True,
    )
    db_session.add(curated)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path, ["DE.02\tBayern\tBavaria\t2951839"]
    )
    city_file = _write_cities(tmp_path, [_city_row()])

    with pytest.raises(
        PersistenceConflictError,
        match="expected place_type='city'",
    ):
        import_populated_places(db_session, city_file, admin_file)


@pytest.mark.parametrize("invalid_batch_size", [0, -1, True])
def test_city_import_rejects_invalid_batch_size(
    db_session: Session,
    tmp_path: Path,
    invalid_batch_size,
):
    with pytest.raises(
        ValueError,
        match="batch_size must be a positive integer",
    ):
        import_populated_places(
            db_session,
            tmp_path / "unused.zip",
            tmp_path / "unused-admin1.txt",
            batch_size=invalid_batch_size,
        )

def test_admin1_parent_detects_cross_reference_identity_conflict(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(db_session)

    # This row's identity belongs to Admin1 02,
    # but its GeoNames ID belongs to Admin1 03.
    conflicting = GeographicPlace(
        identity_key="geoname:2951839",
        geonames_id=2951840,
        country_code="DE",
        parent_place_id=country.id,
        name="Conflicting subdivision",
        normalized_name="conflicting subdivision",
        place_type="subdivision",
        is_curated=False,
    )

    db_session.add(conflicting)
    db_session.flush()

    admin_file = _write_admin1(
        tmp_path,
        [
            "DE.02\tBayern\tBavaria\t2951839",
            "DE.03\tBerlin\tBerlin\t2951840",
        ],
    )

    city_file = _write_cities(
        tmp_path,
        [_city_row(admin1="03")],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="Admin1 parent identity conflict",
    ):
        import_populated_places(
            db_session,
            city_file,
            admin_file,
        )

def test_documented_admin1_fallback_requires_matching_snapshot(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(
        db_session,
        code="SG",
    )

    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(country="SG", admin1="01")],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="requires snapshot_id",
    ):
        import_populated_places(
            db_session,
            city_file,
            admin_file,
            snapshot_id="geonames-reference-2026-12-08",
        )

    # No city should have been inserted.
    city = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one_or_none()

    assert city is None


def test_documented_admin1_fallback_uses_country_for_pinned_snapshot(
    db_session: Session,
    tmp_path: Path,
):
    country = _seed_country(
        db_session,
        code="SG",
    )

    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(country="SG", admin1="01")],
    )

    assert import_populated_places(
        db_session,
        city_file,
        admin_file,
        snapshot_id="geonames-reference-2026-12-07",
    ) == 1

    city = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one()

    assert city.country_code == "SG"
    assert city.parent_place_id == country.id
    assert city.place_type == "city"


@pytest.mark.parametrize(
    "feature_code",
    ["PPLH", "PPLQ", "PPLW", "PPLX"],
)
def test_deferred_feature_codes_are_not_imported(
    db_session: Session,
    tmp_path: Path,
    feature_code: str,
):
    """Historical, abandoned, destroyed and section records are deferred."""

    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(feature_code=feature_code)],
    )

    count = import_populated_places(
        db_session,
        city_file,
        admin_file,
        snapshot_id="geonames-reference-2026-12-07",
    )

    assert count == 0

    city = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one_or_none()

    assert city is None


def test_historical_capital_feature_remains_importable(
    db_session: Session,
    tmp_path: Path,
):
    """PPLCH means former capital, not necessarily an extinct settlement."""

    country = _seed_country(db_session, code="DE")

    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(feature_code="PPLCH", admin1="")],
    )

    count = import_populated_places(
        db_session,
        city_file,
        admin_file,
    )

    assert count == 1

    place = db_session.execute(
        select(GeographicPlace).where(
            GeographicPlace.identity_key == "geoname:1234567"
        )
    ).scalar_one()

    assert place.place_type == "city"
    assert place.parent_place_id == country.id


def test_unknown_feature_code_fails_closed(
    db_session: Session,
    tmp_path: Path,
):
    """An unclassified future GeoNames code must never be imported silently."""

    admin_file = _write_admin1(tmp_path, [])
    city_file = _write_cities(
        tmp_path,
        [_city_row(feature_code="PPLNEW")],
    )

    with pytest.raises(
        PersistenceConflictError,
        match="No import policy defined",
    ):
        import_populated_places(
            db_session,
            city_file,
            admin_file,
        )
