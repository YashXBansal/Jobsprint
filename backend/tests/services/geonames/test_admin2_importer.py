"""Audit and policy enforcement tests for read-only GeoNames Admin2 inspection."""

from collections import Counter
import csv
import hashlib
import json
import logging
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import event, func, select
from sqlalchemy.orm import Session

from app.models.job import GeographicPlace
from app.services.geonames.exceptions import (
    ChecksumMismatchError,
    DatasetNotFoundError,
    DistrictInsertionNotAuthorizedError,
    MalformedDatasetError,
    PersistenceConflictError,
)
from app.services.geonames.importer import (
    SPECIAL_REVIEW_ADMIN2_00_REASON,
    _group_unique_rows_by_key,
    _inspect_admin2_batch_readonly,
    classify_admin2_classification,
    import_admin2_divisions,
    import_admin2_divisions_with_report,
)
from app.services.geonames.manifest import load_manifest, verify_manifest_files
from app.services.geonames.parsers import Admin2Record

EXPECTED_REGISTRY_CSV_HEADER: list[str] = [
    "composite_code",
    "name",
    "ascii_name",
    "geonames_id",
    "prospective_identity_key",
    "country_code",
    "admin1_code",
    "admin2_code",
    "admin1_composite_code",
    "admin1_name",
    "admin1_geonames_id",
    "city_reference_count",
    "prospective_classification",
    "prior_database_parent_gate",
    "prior_identity_collision_gate",
]

MANIFEST_EXPECTED_ENTRIES: dict[str, tuple[int, str]] = {
    "admin1CodesASCII.txt": (
        151571,
        "2e4867f5397acb056ea26377601b57af37cb4c81399770225018e9e439e91ad3",
    ),
    "admin2Codes.txt": (
        2371543,
        "2ba983fe7b9896e3afbc0a7178d3e9a323bb59b6bcde8d85487ce26026a9dc6d",
    ),
    "cities500-base-2026-12-07.zip": (
        13952501,
        "16f8d6af2fc976d7a3f0de3deeb0864d2d26c0a3cfe7ab4349d1230c32981965",
    ),
    "cities500-current-2026-12-08.zip": (
        13952750,
        "e9e3f0998f786aa2e46aff052adeabab287ce3586d7b0d4acf18428bd707b69f",
    ),
}

EXPECTED_REGISTRY_CSV_SIZE = 8_478_658
EXPECTED_REGISTRY_CSV_SHA256 = (
    "8ad7f2433d2caa5561d4beb08ddcaff28c578aac30a7bd709b85f05ec7302bf4"
)


def _backend_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _audit_reports_dir() -> Path:
    return _backend_root() / "data/geonames/admin2-audit/reports"


def _audit_bundle_dir() -> Path:
    return _backend_root() / "data/geonames/admin2-audit"


def _write_tsv(tmp_path: Path, filename: str, lines: list[str]) -> Path:
    path = tmp_path / filename
    path.write_bytes(("\n".join(lines) + "\n").encode("utf-8"))
    return path


def _seed_country_and_admin1(
    session: Session,
    *,
    country_code: str = "DE",
    country_geoname_id: int = 2921044,
    admin1_code: str = "02",
    admin1_geoname_id: int = 2953481,
    admin1_name: str = "Bavaria",
) -> tuple[GeographicPlace, GeographicPlace]:
    country = GeographicPlace(
        identity_key=f"country:{country_code}",
        geonames_id=country_geoname_id,
        country_code=country_code,
        subdivision_code=None,
        parent_place_id=None,
        name=f"Country {country_code}",
        normalized_name=f"country {country_code.lower()}",
        place_type="country",
        is_curated=False,
    )
    session.add(country)
    session.flush()

    subdivision = GeographicPlace(
        identity_key=f"geoname:{admin1_geoname_id}",
        geonames_id=admin1_geoname_id,
        country_code=country_code,
        subdivision_code=None,
        parent_place_id=country.id,
        name=admin1_name,
        normalized_name=admin1_name.lower(),
        place_type="subdivision",
        is_curated=False,
    )
    session.add(subdivision)
    session.flush()
    return country, subdivision


def test_persistence_entrypoints_unconditionally_raise_and_reject_removed_kwarg(
    db_session: Session, tmp_path: Path
):
    _seed_country_and_admin1(db_session)
    admin1_path = _write_tsv(
        tmp_path,
        "admin1CodesASCII.txt",
        ["DE.02\tBavaria\tBavaria\t2953481"],
    )
    admin2_path = _write_tsv(
        tmp_path,
        "admin2Codes.txt",
        ["DE.02.09162\tMünchen\tMuenchen\t2867715"],
    )

    with pytest.raises(DistrictInsertionNotAuthorizedError):
        import_admin2_divisions(db_session, admin2_path, admin1_path)

    with pytest.raises(DistrictInsertionNotAuthorizedError):
        import_admin2_divisions_with_report(
            db_session, admin2_path, admin1_path, report_only=False
        )

    with pytest.raises(TypeError):
        import_admin2_divisions(
            db_session,
            admin2_path,
            admin1_path,
            authorize_automatic_insertion=True,  # type: ignore[call-arg]
        )

    with pytest.raises(TypeError):
        import_admin2_divisions_with_report(
            db_session,
            admin2_path,
            admin1_path,
            report_only=True,
            authorize_automatic_insertion=False,  # type: ignore[call-arg]
        )


def test_report_only_strict_bool_type_and_false_precedence_before_io_or_db(
    db_session: Session, tmp_path: Path
):
    missing_admin2 = tmp_path / "does_not_exist_admin2.txt"
    missing_admin1 = tmp_path / "does_not_exist_admin1.txt"

    with patch.object(db_session, "execute", wraps=db_session.execute) as mock_execute:
        for non_bool in (0, 1, None, "true"):
            with pytest.raises(TypeError):
                import_admin2_divisions_with_report(
                    db_session,
                    missing_admin2,
                    missing_admin1,
                    report_only=non_bool,  # type: ignore[arg-type]
                )

        for bad_batch in (0, -1, True):
            with pytest.raises(DistrictInsertionNotAuthorizedError):
                import_admin2_divisions_with_report(
                    db_session,
                    missing_admin2,
                    missing_admin1,
                    batch_size=bad_batch,  # type: ignore[arg-type]
                    report_only=False,
                )

        assert mock_execute.call_count == 0


def test_report_only_emits_no_write_sql_and_leaves_existing_rows_and_parents_untouched(
    db_session: Session, tmp_path: Path
):
    country, subdivision = _seed_country_and_admin1(db_session)
    existing_city = GeographicPlace(
        identity_key="geoname:2867714",
        geonames_id=2867714,
        country_code="DE",
        subdivision_code=None,
        parent_place_id=subdivision.id,
        name="Munich",
        normalized_name="munich",
        place_type="city",
        is_curated=False,
    )
    db_session.add(existing_city)
    db_session.flush()

    before_count = db_session.execute(
        select(func.count()).select_from(GeographicPlace)
    ).scalar_one()
    before_parent_id = existing_city.parent_place_id

    admin1_path = _write_tsv(
        tmp_path,
        "admin1CodesASCII.txt",
        ["DE.02\tBavaria\tBavaria\t2953481"],
    )
    admin2_path = _write_tsv(
        tmp_path,
        "admin2Codes.txt",
        ["DE.02.09162\tMünchen\tMuenchen\t2867715"],
    )

    write_statements: list[str] = []
    engine = db_session.get_bind()

    def _before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
        normalized_sql = statement.lstrip().upper()
        if normalized_sql.startswith(("INSERT", "UPDATE", "DELETE")):
            write_statements.append(statement)

    event.listen(engine, "before_cursor_execute", _before_cursor_execute)
    try:
        with (
            patch.object(db_session, "add", wraps=db_session.add) as mock_add,
            patch.object(db_session, "flush", wraps=db_session.flush) as mock_flush,
            patch.object(db_session, "commit", wraps=db_session.commit) as mock_commit,
            patch.object(db_session, "rollback", wraps=db_session.rollback) as mock_rollback,
        ):
            report = import_admin2_divisions_with_report(
                db_session, admin2_path, admin1_path, report_only=True
            )
            assert mock_add.call_count == 0
            assert mock_flush.call_count == 0
            assert mock_commit.call_count == 0
            assert mock_rollback.call_count == 0
    finally:
        event.remove(engine, "before_cursor_execute", _before_cursor_execute)

    assert write_statements == []
    assert report.report_only is True
    assert report.authorization_granted is False
    assert report.total_source_records == 1
    assert report.prospective_non00_records == 1
    assert report.processed_districts == 0
    assert report.excluded_count == 0

    after_count = db_session.execute(
        select(func.count()).select_from(GeographicPlace)
    ).scalar_one()
    assert after_count == before_count

    db_session.refresh(existing_city)
    assert existing_city.parent_place_id == before_parent_id
    assert existing_city.parent_place_id != country.id
    assert existing_city.place_type == "city"


def test_report_only_with_pending_orm_state_no_write_sql_and_no_autoflush(
    db_session: Session, tmp_path: Path
):
    _, subdivision = _seed_country_and_admin1(db_session)
    original_autoflush = db_session.autoflush

    pending_row = GeographicPlace(
        identity_key="geoname:9988776",
        geonames_id=9988776,
        country_code="DE",
        subdivision_code=None,
        parent_place_id=subdivision.id,
        name="Unflushed Pending Row",
        normalized_name="unflushed pending row",
        place_type="city",
        is_curated=False,
    )

    write_statements: list[str] = []
    autoflush_states_during_queries: list[bool] = []
    engine = db_session.get_bind()

    def _before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
        normalized_sql = statement.lstrip().upper()
        if normalized_sql.startswith(("INSERT", "UPDATE", "DELETE")):
            write_statements.append(statement)
        autoflush_states_during_queries.append(db_session.autoflush)

    try:
        db_session.autoflush = True
        db_session.add(pending_row)
        assert pending_row in db_session.new

        admin1_path = _write_tsv(
            tmp_path,
            "admin1CodesASCII.txt",
            ["DE.02\tBavaria\tBavaria\t2953481"],
        )
        admin2_path = _write_tsv(
            tmp_path,
            "admin2Codes.txt",
            ["DE.02.09162\tMünchen\tMuenchen\t2867715"],
        )

        event.listen(engine, "before_cursor_execute", _before_cursor_execute)
        try:
            with (
                patch.object(db_session, "add", wraps=db_session.add) as mock_add,
                patch.object(db_session, "flush", wraps=db_session.flush) as mock_flush,
                patch.object(db_session, "commit", wraps=db_session.commit) as mock_commit,
                patch.object(db_session, "rollback", wraps=db_session.rollback) as mock_rollback,
            ):
                report = import_admin2_divisions_with_report(
                    db_session, admin2_path, admin1_path, report_only=True
                )
                assert mock_add.call_count == 0
                assert mock_flush.call_count == 0
                assert mock_commit.call_count == 0
                assert mock_rollback.call_count == 0
        finally:
            event.remove(engine, "before_cursor_execute", _before_cursor_execute)

        assert write_statements == []
        assert len(autoflush_states_during_queries) >= 2
        assert all(flag is False for flag in autoflush_states_during_queries)
        assert report.prospective_non00_records == 1
        assert report.processed_districts == 0
        assert pending_row in db_session.new
        assert pending_row.name == "Unflushed Pending Row"
        assert pending_row.parent_place_id == subdivision.id
    finally:
        db_session.autoflush = original_autoflush
        if pending_row in db_session:
            db_session.expunge(pending_row)


def test_classification_semantics_distinguish_prospective_non00_and_special_review_00(
    db_session: Session, tmp_path: Path, caplog: pytest.LogCaptureFixture
):
    _seed_country_and_admin1(
        db_session,
        country_code="CD",
        country_geoname_id=203312,
        admin1_code="06",
        admin1_geoname_id=2314300,
        admin1_name="Kinshasa",
    )
    admin1_path = _write_tsv(
        tmp_path,
        "admin1CodesASCII.txt",
        ["CD.06\tKinshasa\tKinshasa\t2314300"],
    )
    admin2_path = _write_tsv(
        tmp_path,
        "admin2Codes.txt",
        [
            "CD.06.00\tKinshasa\tKinshasa\t12278081",
            "CD.06.01\tLukunga\tLukunga\t12278082",
        ],
    )

    with caplog.at_level(logging.WARNING):
        report = import_admin2_divisions_with_report(
            db_session, admin2_path, admin1_path, report_only=True
        )

    assert report.total_source_records == 2
    assert report.prospective_non00_records == 1
    assert report.processed_districts == 0
    assert report.authorization_granted is False
    assert report.excluded_count == 1
    assert report.excluded_records[0].code == "CD.06.00"
    assert report.excluded_records[0].geoname_id == 12278081
    assert report.excluded_records[0].reason == SPECIAL_REVIEW_ADMIN2_00_REASON

    non00_record = type("Rec", (), {"admin2_code": "01"})()
    zero0_record = type("Rec", (), {"admin2_code": "00"})()
    assert classify_admin2_classification(non00_record) == "PROSPECTIVE_NON00_REQUIRES_REVIEW"  # type: ignore[arg-type]
    assert classify_admin2_classification(zero0_record) == SPECIAL_REVIEW_ADMIN2_00_REASON  # type: ignore[arg-type]

    assert any(
        "SPECIAL_REVIEW_ADMIN2_00" in rec.getMessage() and "CD.06.00" in rec.getMessage()
        for rec in caplog.records
    )


def test_missing_admin1_source_parent_raises_persistence_conflict(
    db_session: Session, tmp_path: Path
):
    _seed_country_and_admin1(
        db_session,
        country_code="FR",
        country_geoname_id=3017382,
        admin1_code="75",
        admin1_geoname_id=2968815,
        admin1_name="Ile-de-France",
    )
    admin1_path = _write_tsv(
        tmp_path,
        "admin1CodesASCII.txt",
        ["FR.75\tIle-de-France\tIle-de-France\t2968815"],
    )
    missing_src_admin2 = _write_tsv(
        tmp_path,
        "admin2_missing_src.txt",
        ["FR.99.001\tUnknown\tUnknown\t3000001"],
    )

    with pytest.raises(PersistenceConflictError):
        import_admin2_divisions_with_report(
            db_session, missing_src_admin2, admin1_path, report_only=True
        )


def test_missing_admin1_database_parent_raises_persistence_conflict(
    db_session: Session, tmp_path: Path
):
    country = GeographicPlace(
        identity_key="country:FR",
        geonames_id=3017382,
        country_code="FR",
        subdivision_code=None,
        parent_place_id=None,
        name="Country FR",
        normalized_name="country fr",
        place_type="country",
        is_curated=False,
    )
    db_session.add(country)
    db_session.flush()

    admin1_path = _write_tsv(
        tmp_path,
        "admin1CodesASCII.txt",
        ["FR.75\tIle-de-France\tIle-de-France\t2968815"],
    )
    valid_admin2 = _write_tsv(
        tmp_path,
        "admin2_valid.txt",
        ["FR.75.075\tParis\tParis\t2988507"],
    )

    with pytest.raises(PersistenceConflictError):
        import_admin2_divisions_with_report(
            db_session, valid_admin2, admin1_path, report_only=True
        )


def test_ambiguous_country_and_admin1_identity_or_geonames_conflicts(
    db_session: Session, tmp_path: Path
):
    country, subdivision = _seed_country_and_admin1(
        db_session,
        country_code="FR",
        country_geoname_id=3017382,
        admin1_code="75",
        admin1_geoname_id=2968815,
        admin1_name="Ile-de-France",
    )
    admin1_path = _write_tsv(
        tmp_path,
        "admin1CodesASCII.txt",
        ["FR.75\tIle-de-France\tIle-de-France\t2968815"],
    )
    valid_admin2 = _write_tsv(
        tmp_path,
        "admin2_valid.txt",
        ["FR.75.075\tParis\tParis\t2988507"],
    )

    # 1. Admin1 geonames_id mismatch with source record
    subdivision.geonames_id = 9999999
    db_session.flush()
    with pytest.raises(PersistenceConflictError):
        import_admin2_divisions_with_report(
            db_session, valid_admin2, admin1_path, report_only=True
        )
    subdivision.geonames_id = 2968815
    db_session.flush()

    # 2. Admin1 identity_key mismatch with source record
    subdivision.identity_key = "geoname:8888888"
    db_session.flush()
    with pytest.raises(PersistenceConflictError):
        import_admin2_divisions_with_report(
            db_session, valid_admin2, admin1_path, report_only=True
        )
    subdivision.identity_key = "geoname:2968815"
    db_session.flush()

    # 3. Split-brain Admin1 parent conflict (two rows matching identity_key vs geonames_id)
    subdivision.geonames_id = None
    split_brain_adm1 = GeographicPlace(
        identity_key="geoname:9991001",
        geonames_id=2968815,
        country_code="FR",
        subdivision_code=None,
        parent_place_id=country.id,
        name="Split Brain Admin1",
        normalized_name="split brain admin1",
        place_type="subdivision",
        is_curated=False,
    )
    db_session.add(split_brain_adm1)
    db_session.flush()
    with pytest.raises(PersistenceConflictError):
        import_admin2_divisions_with_report(
            db_session, valid_admin2, admin1_path, report_only=True
        )
    db_session.delete(split_brain_adm1)
    db_session.flush()

    subdivision.geonames_id = 2968815
    db_session.flush()

    # 4. Ambiguous parent country resolution
    dup_country = GeographicPlace(
        identity_key="country:FR2",
        geonames_id=3017383,
        country_code="FR",
        subdivision_code=None,
        parent_place_id=None,
        name="Duplicate FR Country",
        normalized_name="duplicate fr country",
        place_type="country",
        is_curated=False,
    )
    db_session.add(dup_country)
    db_session.flush()
    with pytest.raises(PersistenceConflictError):
        import_admin2_divisions_with_report(
            db_session, valid_admin2, admin1_path, report_only=True
        )


def test_group_unique_rows_and_readonly_batch_duplicate_and_split_brain_detection():
    # 1. Direct unit check of _group_unique_rows_by_key with transient ORM objects
    transient_id_1 = GeographicPlace(
        identity_key="geoname:2988507",
        geonames_id=1001,
        country_code="FR",
        place_type="district",
    )
    transient_id_2 = GeographicPlace(
        identity_key="geoname:2988507",
        geonames_id=1002,
        country_code="FR",
        place_type="district",
    )
    transient_geo_1 = GeographicPlace(
        identity_key="geoname:2001",
        geonames_id=2988507,
        country_code="FR",
        place_type="district",
    )
    transient_geo_2 = GeographicPlace(
        identity_key="geoname:2002",
        geonames_id=2988507,
        country_code="FR",
        place_type="district",
    )

    by_id, by_geo = _group_unique_rows_by_key(
        [transient_id_1, transient_id_2, transient_geo_1, transient_geo_2, transient_id_1]
    )
    assert by_id["geoname:2988507"] == [transient_id_1, transient_id_2]
    assert by_geo[2988507] == [transient_geo_1, transient_geo_2]

    # 2. Isolated _inspect_admin2_batch_readonly checks without flushing invalid duplicates
    parent_admin1 = GeographicPlace(
        identity_key="geoname:2968815",
        geonames_id=2968815,
        country_code="FR",
        place_type="subdivision",
    )
    parent_admin1.id = 42
    record = Admin2Record(
        code="FR.75.075",
        country_code="FR",
        admin1_code="75",
        admin2_code="075",
        name="Paris",
        ascii_name="Paris",
        geoname_id=2988507,
    )

    def _mock_session_with_rows(rows: list[GeographicPlace]) -> MagicMock:
        mock_sess = MagicMock(spec=Session)
        mock_sess.no_autoflush.__enter__.return_value = None
        mock_sess.no_autoflush.__exit__.return_value = None
        mock_sess.execute.return_value.scalars.return_value.all.return_value = rows
        return mock_sess

    # Duplicate identity_key matches
    with pytest.raises(PersistenceConflictError, match="Duplicate DB rows matching identity_key"):
        _inspect_admin2_batch_readonly(
            _mock_session_with_rows([transient_id_1, transient_id_2]),
            [(record, "paris", parent_admin1)],
        )

    # Duplicate geonames_id matches
    with pytest.raises(PersistenceConflictError, match="Duplicate DB rows matching geonames_id"):
        _inspect_admin2_batch_readonly(
            _mock_session_with_rows([transient_geo_1, transient_geo_2]),
            [(record, "paris", parent_admin1)],
        )

    # Split-brain conflict (distinct rows matching identity_key vs geonames_id)
    split_id_row = GeographicPlace(
        identity_key="geoname:2988507",
        geonames_id=None,
        country_code="FR",
        parent_place_id=42,
        place_type="district",
    )
    split_id_row.id = 101
    split_geo_row = GeographicPlace(
        identity_key="geoname:9999999",
        geonames_id=2988507,
        country_code="FR",
        parent_place_id=42,
        place_type="district",
    )
    split_geo_row.id = 102
    with pytest.raises(PersistenceConflictError, match="Split-brain conflict"):
        _inspect_admin2_batch_readonly(
            _mock_session_with_rows([split_id_row, split_geo_row]),
            [(record, "paris", parent_admin1)],
        )


def test_malformed_tsv_and_invalid_batch_size(db_session: Session, tmp_path: Path):
    _seed_country_and_admin1(db_session)
    admin1_path = _write_tsv(
        tmp_path,
        "admin1CodesASCII.txt",
        ["DE.02\tBavaria\tBavaria\t2953481"],
    )
    malformed_admin2 = _write_tsv(
        tmp_path,
        "admin2_malformed.txt",
        ["MALFORMED_SINGLE_COLUMN"],
    )
    valid_admin2 = _write_tsv(
        tmp_path,
        "admin2_valid.txt",
        ["DE.02.09162\tMünchen\tMuenchen\t2867715"],
    )

    with pytest.raises(MalformedDatasetError):
        import_admin2_divisions_with_report(
            db_session, malformed_admin2, admin1_path, report_only=True
        )

    for bad_batch in (0, -5, True, False, "10"):
        with pytest.raises(ValueError):
            import_admin2_divisions_with_report(
                db_session,
                valid_admin2,
                admin1_path,
                batch_size=bad_batch,  # type: ignore[arg-type]
                report_only=True,
            )


def test_verified_district_registry_csv_bom_counts_and_special_record(
    db_session: Session, tmp_path: Path
):
    reports_dir = _audit_reports_dir()
    registry_path = reports_dir / "prospective-admin2-district-registry-2026-12-08.csv"
    registry_bytes = registry_path.read_bytes()

    assert len(registry_bytes) == EXPECTED_REGISTRY_CSV_SIZE
    assert hashlib.sha256(registry_bytes).hexdigest() == EXPECTED_REGISTRY_CSV_SHA256
    assert registry_bytes.startswith(b"\xef\xbb\xbf")
    assert registry_bytes.endswith(b"\r\n")
    raw_lines = registry_bytes.split(b"\n")[:-1]
    assert len(raw_lines) == 47752
    assert all(line.endswith(b"\r") for line in raw_lines)

    with registry_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == EXPECTED_REGISTRY_CSV_HEADER
        rows = list(reader)

    assert len(rows) == 47751
    assert len({row["composite_code"] for row in rows}) == 47751
    assert len({row["geonames_id"] for row in rows}) == 47751
    assert len({row["prospective_identity_key"] for row in rows}) == 47751
    assert all(
        value != "" and value == value.strip()
        for row in rows
        for value in row.values()
    )

    classification_counts = Counter(row["prospective_classification"] for row in rows)
    assert classification_counts == {
        "PROSPECTIVE_DISTRICT_REFERENCED_BY_CITIES": 33554,
        "PROSPECTIVE_DISTRICT_NO_ELIGIBLE_CITY_REFERENCE": 14196,
        "SPECIAL_REVIEW_ADMIN2_00": 1,
    }

    parent_gate_counts = Counter(row["prior_database_parent_gate"] for row in rows)
    assert parent_gate_counts == {"VERIFIED": 47751}

    collision_gate_counts = Counter(row["prior_identity_collision_gate"] for row in rows)
    assert collision_gate_counts == {"NO_EXISTING_MATCH": 47751}

    special_rows = [
        row for row in rows if row["prospective_classification"] == "SPECIAL_REVIEW_ADMIN2_00"
    ]
    assert len(special_rows) == 1
    cd_row = special_rows[0]
    assert cd_row["composite_code"] == "CD.06.00"
    assert cd_row["geonames_id"] == "12278081"
    assert cd_row["city_reference_count"] == "2"
    assert cd_row["country_code"] == "CD"
    assert cd_row["admin1_code"] == "06"
    assert cd_row["admin2_code"] == "00"
    assert isinstance(cd_row["admin1_code"], str)
    assert isinstance(cd_row["admin2_code"], str)

    ae_row = next(row for row in rows if row["composite_code"] == "AE.01.101")
    assert ae_row["admin1_code"] == "01"
    assert ae_row["admin2_code"] == "101"

    assert registry_path.read_bytes() == registry_bytes


def test_actual_audit_json_schemas_and_transaction_semantics(
    db_session: Session, tmp_path: Path
):
    reports_dir = _audit_reports_dir()
    summary_path = reports_dir / "prospective-admin2-audit-summary-2026-12-08.json"
    preflight_path = reports_dir / "consolidated-admin2-readonly-preflight-2026-12-08.json"

    summary_bytes_before = summary_path.read_bytes()
    preflight_bytes_before = preflight_path.read_bytes()

    _seed_country_and_admin1(db_session)
    admin1_path = _write_tsv(
        tmp_path,
        "admin1CodesASCII.txt",
        ["DE.02\tBavaria\tBavaria\t2953481"],
    )
    admin2_path = _write_tsv(
        tmp_path,
        "admin2Codes.txt",
        ["DE.02.09162\tMünchen\tMuenchen\t2867715"],
    )
    import_admin2_divisions_with_report(
        db_session, admin2_path, admin1_path, report_only=True
    )

    assert summary_path.read_bytes() == summary_bytes_before
    assert preflight_path.read_bytes() == preflight_bytes_before

    summary = json.loads(summary_bytes_before.decode("utf-8"))
    assert summary["audit_id"] == "geonames-admin2-prospective-audit-2026-12-08"
    assert summary["snapshot_alignment"] == "cross_snapshot"
    assert summary["city_baseline_snapshot"] == "geonames-reference-2026-12-07"
    assert summary["admin2_audit_bundle"] == "geonames-admin2-audit-2026-12-08"
    assert summary["database_write_performed"] is False
    assert summary["prospective_district_registry"] == {
        "total_source_records": 47751,
        "by_classification": {
            "PROSPECTIVE_DISTRICT_REFERENCED_BY_CITIES": 33554,
            "PROSPECTIVE_DISTRICT_NO_ELIGIBLE_CITY_REFERENCE": 14196,
            "SPECIAL_REVIEW_ADMIN2_00": 1,
        },
    }
    assert summary["city_reparenting"] == {
        "total_eligible_cities": 226697,
        "by_classification": {
            "NOT_ELIGIBLE_MISSING_ADMIN2": 25049,
            "PROSPECTIVE_CANDIDATE_FROM_ADMIN1": 193897,
            "NOT_ELIGIBLE_MISSING_ADMIN1": 84,
            "NOT_ELIGIBLE_UNMATCHED_ADMIN2": 162,
            "SPECIAL_REVIEW_ADMIN2_00": 2,
            "NOT_ELIGIBLE_ADMIN2_00_UNMATCHED": 7502,
            "NOT_ELIGIBLE_ADMIN1_00_UNMATCHED": 1,
        },
        "by_parent_policy": {
            "admin1_source_parent": 226340,
            "missing_admin1_country_parent": 84,
            "curated_country_fallback": 34,
            "admin1_00_country_fallback": 238,
            "admin1_00_source_key": 1,
        },
        "distinct_admin2_records_referenced": 33555,
    }
    assert summary["previously_verified_database_gates"] == {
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
            "Database gates were completed in separate verified read-only transactions, "
            "not one consolidated snapshot."
        ),
    }
    assert summary["policy"] == {
        "automatic_reparenting_authorized": False,
        "automatic_district_insertion_authorized": False,
        "admin2_component_00_requires_review": True,
        "admin1_00_source_key_is_distinct_from_country_fallback": True,
        "monaco_mc_00_city_is_not_a_district_candidate": True,
        "unmatched_composites_are_not_fuzzy_matched": True,
    }
    assert summary["special_cases"] == {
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
    }

    preflight = json.loads(preflight_bytes_before.decode("utf-8"))
    assert preflight["database_writes_performed"] is False
    assert preflight["transaction"]["read_only"] == "on"
    assert isinstance(preflight["transaction"]["read_only"], str)
    assert preflight["transaction"]["isolation"] == "repeatable read"
    assert preflight["transaction"]["pending_orm_changes"] == {
        "new": 0,
        "dirty": 0,
        "deleted": 0,
    }
    assert preflight["source_counts"] == {
        "admin1_records": 3865,
        "admin2_records": 47751,
        "baseline_city_source_rows": 237728,
        "deferred_city_rows": 11031,
        "eligible_city_rows": 226697,
    }
    assert preflight["admin2_identity_audit"] == {
        "source_records": 47751,
        "existing_district_rows": 0,
        "classifications": {
            "no_match": 47751,
        },
        "collision_samples": [],
    }
    assert preflight["parent_integrity"] == {
        "admin2_distinct_admin1_parent_keys": 2812,
        "admin2_parent_keys_verified": 2812,
        "city_distinct_source_admin1_parent_keys": 3784,
        "city_admin1_parent_keys_verified": 3784,
        "city_country_codes": 246,
        "city_and_admin2_country_parents_verified": 246,
    }
    assert preflight["city_database_audit"] == {
        "source_city_rows": 226697,
        "database_city_rows": 226697,
        "database_only_city_rows": 0,
        "match_classifications": {
            "both_identifiers_same_row": 226697,
        },
        "structural_issue_samples": [],
        "curated_city_rows": 0,
        "parent_policy_counts": {
            "admin1_source_parent": 226340,
            "missing_admin1_country_parent": 84,
            "curated_country_fallback": 34,
            "admin1_00_country_fallback": 238,
            "admin1_00_source_key": 1,
        },
    }
    assert any(
        "one REPEATABLE READ, READ ONLY transaction" in note
        for note in preflight["notes"]
    )


def test_actual_manifest_bundle_verification_and_independent_tampering_check(
    tmp_path: Path,
):
    bundle_dir = _audit_bundle_dir()
    manifest_src = bundle_dir / "manifest.json"
    manifest = load_manifest(manifest_src)
    assert manifest.snapshot_id == "geonames-admin2-audit-2026-12-08"

    for fname, (expected_size, expected_sha) in MANIFEST_EXPECTED_ENTRIES.items():
        assert manifest.files[fname].size_bytes == expected_size
        assert manifest.files[fname].sha256 == expected_sha

    verified = verify_manifest_files(
        manifest,
        bundle_dir,
        required_filenames=["admin1CodesASCII.txt", "admin2Codes.txt"],
    )
    assert set(verified.keys()) == {"admin1CodesASCII.txt", "admin2Codes.txt"}
    assert verified["admin1CodesASCII.txt"] == (bundle_dir / "admin1CodesASCII.txt").resolve()
    assert verified["admin2Codes.txt"] == (bundle_dir / "admin2Codes.txt").resolve()

    tampered_dir = tmp_path / "tampered_bundle"
    tampered_dir.mkdir()
    tampered_admin1 = tampered_dir / "admin1CodesASCII.txt"
    tampered_admin1.write_bytes(b"corrupted content\n")
    with pytest.raises(ChecksumMismatchError):
        verify_manifest_files(
            manifest,
            tampered_dir,
            required_filenames=["admin1CodesASCII.txt"],
        )


def test_manifest_symlink_rejection_isolated_with_valid_passing_files(tmp_path: Path):
    good_bytes = b"US.NY\tNew York\tNew York\t5128638\n"
    good_sha = hashlib.sha256(good_bytes).hexdigest()

    outside_target = tmp_path / "outside_admin2.txt"
    outside_target.write_bytes(b"US.NY.061\tNew York County\tNew York County\t5128581\n")
    outside_sha = hashlib.sha256(outside_target.read_bytes()).hexdigest()

    minimal_manifest_path = tmp_path / "manifest.json"
    minimal_manifest_path.write_text(
        json.dumps(
            {
                "schema_version": "1.0",
                "snapshot_id": "geonames-symlink-isolation-test",
                "retrieved_at": "2026-12-08T00:00:00Z",
                "files": {
                    "admin1CodesASCII.txt": {
                        "source_url": "https://download.geonames.org/export/dump/admin1CodesASCII.txt",
                        "sha256": good_sha,
                        "size_bytes": len(good_bytes),
                    },
                    "admin2Codes.txt": {
                        "source_url": "https://download.geonames.org/export/dump/admin2Codes.txt",
                        "sha256": outside_sha,
                        "size_bytes": outside_target.stat().st_size,
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    dataset_dir = tmp_path / "clean_dataset"
    dataset_dir.mkdir()
    (dataset_dir / "admin1CodesASCII.txt").write_bytes(good_bytes)
    symlink_entry = dataset_dir / "admin2Codes.txt"
    try:
        symlink_entry.symlink_to(outside_target)
    except (OSError, NotImplementedError):
        pytest.skip("Symlink creation not supported in this environment")

    manifest = load_manifest(minimal_manifest_path)

    verified_admin1 = verify_manifest_files(
        manifest,
        dataset_dir,
        required_filenames=["admin1CodesASCII.txt"],
    )
    assert "admin1CodesASCII.txt" in verified_admin1

    with pytest.raises(DatasetNotFoundError, match="Symlinks are strictly rejected"):
        verify_manifest_files(
            manifest,
            dataset_dir,
            required_filenames=["admin1CodesASCII.txt", "admin2Codes.txt"],
        )

