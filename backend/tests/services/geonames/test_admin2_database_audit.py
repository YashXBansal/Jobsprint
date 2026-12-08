from types import SimpleNamespace

import pytest

from app.services.geonames import admin2_database_audit as audit_module
from app.services.geonames.admin2_database_audit import (
    Admin1DatabaseMatchStatus,
    _classify_identifier_matches,
    audit_admin1_database_rows,
    run_read_only_admin1_database_audit,
)


def _source(
    country_code: str = "IN",
    admin1_code: str = "07",
    geoname_id: int = 111,
):
    """Minimal Admin1 source object; the audit uses these three fields."""
    return SimpleNamespace(
        country_code=country_code,
        admin1_code=admin1_code,
        geoname_id=geoname_id,
        code=f"{country_code}.{admin1_code}",
    )


def _row(
    row_id: str = "row-1",
    identity_key: str = "geoname:111",
    geonames_id: int | None = 111,
    place_type: str = "subdivision",
    country_code: str = "IN",
    parent_place_id: str | None = "country-row",
    subdivision_code: str | None = None,
):
    return SimpleNamespace(
        id=row_id,
        identity_key=identity_key,
        geonames_id=geonames_id,
        place_type=place_type,
        country_code=country_code,
        parent_place_id=parent_place_id,
        subdivision_code=subdivision_code,
    )


def _country_row(
    row_id: str = "country-row",
    identity_key: str = "country:IN",
    country_code: str = "IN",
    place_type: str = "country",
    parent_place_id: str | None = None,
    subdivision_code: str | None = None,
):
    return SimpleNamespace(
        id=row_id,
        identity_key=identity_key,
        geonames_id=None,
        place_type=place_type,
        country_code=country_code,
        parent_place_id=parent_place_id,
        subdivision_code=subdivision_code,
    )


class _ScalarCollection:
    def __init__(self, rows):
        self._rows = rows

    def scalars(self):
        return self

    def all(self):
        return list(self._rows)


class _AuditSession:
    """Small fake for the two SELECT statements issued by the audit."""

    def __init__(self, country_rows=(), admin1_rows=()):
        self.country_rows = list(country_rows)
        self.admin1_rows = list(admin1_rows)
        self.execute_count = 0

    def execute(self, statement):
        self.execute_count += 1
        if self.execute_count == 1:
            return _ScalarCollection(self.country_rows)
        if self.execute_count == 2:
            return _ScalarCollection(self.admin1_rows)
        raise AssertionError("Unexpected additional database query")


def test_identifier_match_both_identifiers_same_row():
    row = _row()

    result = _classify_identifier_matches([row], [row])

    assert result is Admin1DatabaseMatchStatus.BOTH_IDENTIFIERS_SAME_ROW


def test_identifier_match_identity_only_with_null_geonames_id():
    row = _row(geonames_id=None)

    result = _classify_identifier_matches([row], [])

    assert result is Admin1DatabaseMatchStatus.IDENTITY_ONLY_NULL_GEONAMES_ID


def test_identifier_match_identity_only_with_conflicting_geonames_id():
    row = _row(geonames_id=999)

    result = _classify_identifier_matches([row], [])

    assert (
        result
        is Admin1DatabaseMatchStatus.IDENTITY_ONLY_CONFLICTING_GEONAMES_ID
    )


def test_identifier_match_geonames_id_only():
    row = _row(identity_key="legacy:admin1")

    result = _classify_identifier_matches([], [row])

    assert result is Admin1DatabaseMatchStatus.GEONAMES_ID_ONLY


def test_identifier_match_split_brain():
    identity_row = _row(row_id="identity-row")
    geonames_row = _row(row_id="geonames-row")

    result = _classify_identifier_matches([identity_row], [geonames_row])

    assert result is Admin1DatabaseMatchStatus.SPLIT_BRAIN


def test_identifier_match_no_match():
    assert (
        _classify_identifier_matches([], [])
        is Admin1DatabaseMatchStatus.NO_MATCH
    )


def test_identifier_match_multiple_identity_rows():
    result = _classify_identifier_matches(
        [_row(row_id="identity-1"), _row(row_id="identity-2")],
        [],
    )

    assert result is Admin1DatabaseMatchStatus.MULTIPLE_IDENTITY_MATCHES


def test_identifier_match_multiple_geonames_id_rows():
    result = _classify_identifier_matches(
        [],
        [_row(row_id="geo-1"), _row(row_id="geo-2")],
    )

    assert result is Admin1DatabaseMatchStatus.MULTIPLE_GEONAMES_ID_MATCHES


def test_identifier_match_multiple_rows_for_both_identifiers():
    result = _classify_identifier_matches(
        [_row(row_id="identity-1"), _row(row_id="identity-2")],
        [_row(row_id="geo-1"), _row(row_id="geo-2")],
    )

    assert result is Admin1DatabaseMatchStatus.MULTIPLE_MATCHES


def test_database_audit_accepts_canonical_country_and_admin1_rows():
    source = _source()
    country = _country_row()
    admin1 = _row()
    session = _AuditSession([country], [admin1])

    report = audit_admin1_database_rows(session, [source])

    assert session.execute_count == 2
    assert len(report.country_entries) == 1
    assert report.country_entries[0].canonical_country_row_id == "country-row"
    assert report.country_entries[0].issues == ()

    entry = report.admin1_entries[0]
    assert entry.match_status is Admin1DatabaseMatchStatus.BOTH_IDENTIFIERS_SAME_ROW
    assert entry.unique_candidate_row_id == "row-1"
    assert entry.structural_issues == ()


def test_database_audit_reports_all_admin1_structural_violations():
    source = _source()
    country = _country_row()
    admin1 = _row(
        place_type="city",
        country_code="US",
        parent_place_id="wrong-country-row",
        subdivision_code="IN.07",
    )
    session = _AuditSession([country], [admin1])

    report = audit_admin1_database_rows(session, [source])

    assert report.admin1_entries[0].structural_issues == (
        "subdivision_place_type_mismatch",
        "subdivision_country_code_mismatch",
        "subdivision_code_not_null",
        "subdivision_parent_place_mismatch",
    )


def test_database_audit_flags_missing_canonical_country_parent():
    source = _source()
    admin1 = _row()
    session = _AuditSession([], [admin1])

    report = audit_admin1_database_rows(session, [source])

    assert report.country_entries[0].canonical_country_row_id is None
    assert "country_row_missing" in report.country_entries[0].issues
    assert "country_identity_missing" in report.country_entries[0].issues
    assert (
        "canonical_country_parent_unresolved"
        in report.admin1_entries[0].structural_issues
    )


def test_database_audit_detects_country_identity_split_brain():
    source = _source()
    country_by_code = _country_row(
    row_id="country-by-code",
    identity_key="legacy:IN",
    )

    country_by_identity = _country_row(
        row_id="country-by-identity",
        country_code="US",
    )
    admin1 = _row(parent_place_id="country-by-code")
    session = _AuditSession(
        [country_by_code, country_by_identity],
        [admin1],
    )

    report = audit_admin1_database_rows(session, [source])

    country_audit = report.country_entries[0]
    assert "country_identity_split_brain" in country_audit.issues
    assert country_audit.canonical_country_row_id is None
    assert (
        "canonical_country_parent_unresolved"
        in report.admin1_entries[0].structural_issues
    )


def test_database_audit_rejects_invalid_batch_sizes():
    for value in (0, -1, True, 1.5, "500"):
        with pytest.raises(ValueError, match="batch_size"):
            audit_admin1_database_rows(_AuditSession(), [], batch_size=value)


def test_database_audit_rejects_duplicate_admin1_source_ids():
    duplicate_records = [_source(geoname_id=111), _source(geoname_id=111)]

    with pytest.raises(ValueError, match="Duplicate Admin1 source identity keys"):
        audit_admin1_database_rows(_AuditSession(), duplicate_records)


def test_database_audit_supports_additional_country_codes():
    source = _source()
    country_in = _country_row()
    country_us = _country_row(
        row_id="country-us",
        identity_key="country:US",
        country_code="US",
    )
    admin1 = _row()
    session = _AuditSession([country_in, country_us], [admin1])

    report = audit_admin1_database_rows(
        session,
        [source],
        additional_country_codes=["US"],
    )

    assert [entry.country_code for entry in report.country_entries] == ["IN", "US"]
    assert all(entry.issues == () for entry in report.country_entries)


class _ScalarResult:
    def __init__(self, value):
        self.value = value

    def scalar_one(self):
        return self.value


class _ReadOnlySession:
    def __init__(self, read_only_value="on"):
        self.read_only_value = read_only_value
        self.new = set()
        self.dirty = set()
        self.deleted = set()
        self.events = []
        self.closed = False
        self.rolled_back = False

    def execute(self, statement):
        sql = str(statement).upper()
        self.events.append(sql)
        if "SHOW TRANSACTION_READ_ONLY" in sql:
            return _ScalarResult(self.read_only_value)
        if "SET TRANSACTION READ ONLY" in sql:
            return _ScalarResult(None)
        raise AssertionError(f"Unexpected SQL in wrapper test: {statement}")

    def rollback(self):
        self.rolled_back = True
        self.events.append("ROLLBACK")

    def close(self):
        self.closed = True
        self.events.append("CLOSE")


def test_read_only_wrapper_sets_and_verifies_read_only_then_rolls_back(monkeypatch):
    session = _ReadOnlySession()
    sentinel_report = object()
    monkeypatch.setattr(audit_module, "SessionLocal", lambda: session)
    monkeypatch.setattr(
        audit_module,
        "audit_admin1_database_rows",
        lambda **kwargs: sentinel_report,
    )

    report = run_read_only_admin1_database_audit([_source()])

    assert report is sentinel_report
    assert "SET TRANSACTION READ ONLY" in session.events[0]
    assert "SHOW TRANSACTION_READ_ONLY" in session.events[1]
    assert session.rolled_back is True
    assert session.closed is True
    assert session.events[-2:] == ["ROLLBACK", "CLOSE"]


def test_read_only_wrapper_rejects_transaction_when_database_reports_off(monkeypatch):
    session = _ReadOnlySession(read_only_value="off")
    monkeypatch.setattr(audit_module, "SessionLocal", lambda: session)

    with pytest.raises(RuntimeError, match="read-only verification failed"):
        run_read_only_admin1_database_audit([_source()])

    assert session.rolled_back is True
    assert session.closed is True


def test_read_only_wrapper_rejects_pending_orm_changes(monkeypatch):
    session = _ReadOnlySession()
    monkeypatch.setattr(audit_module, "SessionLocal", lambda: session)

    def fake_audit(**kwargs):
        session.dirty.add(object())
        return object()

    monkeypatch.setattr(audit_module, "audit_admin1_database_rows", fake_audit)

    with pytest.raises(RuntimeError, match="changed SQLAlchemy session state"):
        run_read_only_admin1_database_audit([_source()])

    assert session.rolled_back is True
    assert session.closed is True
