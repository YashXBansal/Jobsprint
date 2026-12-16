"""Phase 2.5.2 — Source Registry & controlled onboarding tests.

Deterministic. No live ATS calls. Uses only the existing ``db_session``
fixture from backend/tests/conftest.py (SQLite, FK PRAGMA on, per-test
create/drop). No network, no migrations, no seeding of the live database.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.models.job import JobSource
from app.services.source_registry import (
    SourceRegistration,
    SourceRegistryError,
    SourceRegistryService,
    validate_registration,
)


def _reg(**overrides) -> SourceRegistration:
    base = dict(
        ats_provider="greenhouse",
        company_name="Acme Corp",
        board_identifier="acme",
        api_region="global",
    )
    base.update(overrides)
    return SourceRegistration(**base)


# ---------------------------------------------------------------------------
# Validation: supported values
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("provider", ["greenhouse", "lever", "ashby"])
def test_validate_accepts_supported_providers(provider):
    validate_registration(_reg(ats_provider=provider))


def test_validate_accepts_provider_case_insensitively():
    v = validate_registration(_reg(ats_provider="GreenHouse"))
    assert v.ats_provider == "greenhouse"


def test_validate_rejects_unsupported_provider():
    with pytest.raises(SourceRegistryError, match="Unsupported ats_provider"):
        validate_registration(_reg(ats_provider="workday"))


def test_validate_rejects_blank_company_name():
    with pytest.raises(SourceRegistryError, match="company_name is required"):
        validate_registration(_reg(company_name="   "))


def test_validate_rejects_missing_board_identifier():
    with pytest.raises(SourceRegistryError, match="board_identifier is required"):
        validate_registration(_reg(board_identifier="  "))


def test_validate_rejects_invalid_board_identifier_chars():
    with pytest.raises(SourceRegistryError, match="board_identifier"):
        validate_registration(_reg(board_identifier="bad board#id"))


def test_validate_preserves_board_identifier_casing():
    v = validate_registration(_reg(board_identifier="AcMeCorp"))
    assert v.board_identifier == "AcMeCorp"


def test_validate_rejects_lever_invalid_region():
    with pytest.raises(SourceRegistryError, match="Invalid api_region"):
        validate_registration(_reg(ats_provider="lever", api_region="apac"))


def test_validate_rejects_greenhouse_eu_region():
    with pytest.raises(SourceRegistryError, match="Invalid api_region"):
        validate_registration(_reg(ats_provider="greenhouse", api_region="eu"))


def test_validate_rejects_non_bool_is_active():
    with pytest.raises(SourceRegistryError, match="is_active must be a boolean"):
        validate_registration(_reg(is_active="yes"))  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Validation: malformed field types
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "field,value",
    [
        ("ats_provider", 123),
        ("ats_provider", None),
        ("company_name", ["Acme"]),
        ("company_name", 42),
        ("board_identifier", True),
        ("board_identifier", 7),
        ("api_region", 5),
        ("api_region", ["global"]),
        ("careers_url", 123),
        ("careers_url", ["https://x.com"]),
        ("is_active", 1),
        ("is_active", "true"),
    ],
)
def test_validate_rejects_malformed_field_types(field, value):
    reg = _reg(**{field: value})  # type: ignore[arg-type]
    with pytest.raises(SourceRegistryError):
        validate_registration(reg)


# ---------------------------------------------------------------------------
# Validation: blank / omitted api_region
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw_region",
    ["", "   ", "\t", "\n"],
)
def test_validate_rejects_explicitly_blank_api_region(raw_region):
    with pytest.raises(SourceRegistryError, match="api_region was provided but is empty"):
        validate_registration(_reg(api_region=raw_region))


def test_validate_omitted_or_none_api_region_defaults_to_global():
    v_omitted = validate_registration(
        SourceRegistration(
            ats_provider="greenhouse",
            company_name="Acme",
            board_identifier="acme",
        )
    )
    assert v_omitted.api_region == "global"

    v_none = validate_registration(_reg(api_region=None))  # type: ignore[arg-type]
    assert v_none.api_region == "global"


# ---------------------------------------------------------------------------
# Validation: careers_url scheme / credentials / whitespace / port
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "ftp://example.com/board",
        "javascript:alert(1)",
        "not-a-url",
        "https://",
        "https://user:pass@example.com/board",
        "https://user@example.com/board",
        "https://example.com:99999/board",
        "https://example .com/board",
        "https://example.com/board with space",
    ],
)
def test_validate_rejects_malformed_careers_url(url):
    with pytest.raises(SourceRegistryError):
        validate_registration(_reg(careers_url=url))


@pytest.mark.parametrize(
    "url",
    [
        "https://jobs.lever.co/acme",
        "http://example.com/careers",
        "https://example.com:443/path",
    ],
)
def test_validate_accepts_valid_careers_url(url):
    v = validate_registration(_reg(careers_url=url))
    assert v.careers_url == url


# ---------------------------------------------------------------------------
# Validation: careers_url hostname
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_hostname_url",
    [
        "https://!!!",
        "https://example..com",
        "https://-example.com",
        "https://example-.com",
        "https://.com",
        "https://example.com.",
        "https://exa mple.com",
        "https://example.com:99999/path",
        "https://256.256.256.256/path",
        "https://[2001:db8::zzzz]/path",
    ],
)
def test_validate_rejects_malformed_hostnames(bad_hostname_url):
    with pytest.raises(SourceRegistryError):
        validate_registration(_reg(careers_url=bad_hostname_url))


@pytest.mark.parametrize(
    "invalid_ipv4_looking_url",
    [
        "https://256.256.256.256/careers",
        "https://192.168.001.001/careers",
    ],
)
def test_validate_rejects_invalid_ipv4_looking_hostnames(invalid_ipv4_looking_url):
    with pytest.raises(SourceRegistryError, match="not a valid IPv4 address"):
        validate_registration(_reg(careers_url=invalid_ipv4_looking_url))


@pytest.mark.parametrize(
    "good_hostname_url",
    [
        "https://jobs.lever.co/acme",
        "http://example.com/careers",
        "https://sub-domain.example.co.uk/board",
        "https://example.com:443/path",
        "https://192.168.1.10/careers",
        "https://[2001:db8::1]/careers",
    ],
)
def test_validate_accepts_valid_hostnames_and_ip_literals(good_hostname_url):
    v = validate_registration(_reg(careers_url=good_hostname_url))
    assert v.careers_url == good_hostname_url


# ---------------------------------------------------------------------------
# Registration / idempotency / accurate outcomes
# ---------------------------------------------------------------------------


def test_register_new_source_creates_active_row(db_session):
    service = SourceRegistryService(db_session)
    source, outcome = service.register_source(_reg())
    db_session.commit()

    assert outcome == "created"
    assert source.ats_provider == "greenhouse"
    assert source.api_region == "global"
    assert source.board_identifier == "acme"
    assert source.company_name == "Acme Corp"
    assert source.is_active is True
    assert source.failure_count == 0


def test_register_existing_identity_unchanged_when_metadata_identical(db_session):
    service = SourceRegistryService(db_session)
    service.register_source(_reg())
    db_session.commit()

    _, outcome = service.register_source(_reg())
    db_session.commit()

    assert outcome == "unchanged"
    rows = db_session.execute(select(JobSource)).scalars().all()
    assert len(rows) == 1


def test_register_existing_identity_updated_when_metadata_changes(db_session):
    service = SourceRegistryService(db_session)
    service.register_source(_reg(company_name="Old Name"))
    db_session.commit()

    _, outcome = service.register_source(_reg(company_name="New Name"))
    db_session.commit()

    assert outcome == "updated"
    rows = db_session.execute(select(JobSource)).scalars().all()
    assert len(rows) == 1
    assert rows[0].company_name == "New Name"


def test_register_preserves_health_fields_and_timestamps(db_session):
    service = SourceRegistryService(db_session)
    source, _ = service.register_source(_reg())
    source.failure_count = 4
    source.last_checked_at = datetime(2026, 12, 1, tzinfo=timezone.utc)
    source.last_success_at = datetime(2026, 11, 30, tzinfo=timezone.utc)
    db_session.commit()

    _, outcome = service.register_source(_reg(company_name="Renamed"))
    db_session.commit()
    db_session.refresh(source)

    assert outcome == "updated"
    assert source.failure_count == 4
    assert source.last_checked_at is not None
    assert source.last_success_at is not None
    assert source.company_name == "Renamed"


def test_register_does_not_reset_is_active_when_omitted(db_session):
    service = SourceRegistryService(db_session)
    source, _ = service.register_source(_reg())
    source.is_active = False
    db_session.commit()

    _, outcome = service.register_source(_reg(company_name="Renamed"))
    db_session.commit()
    db_session.refresh(source)
    assert outcome == "updated"
    assert source.is_active is False


# ---------------------------------------------------------------------------
# Explicit active-state transitions and lookups
# ---------------------------------------------------------------------------


def test_explicit_deactivate_and_reactivate(db_session):
    service = SourceRegistryService(db_session)
    service.register_source(_reg())
    db_session.commit()

    service.set_active("greenhouse", "global", "acme", False)
    db_session.commit()
    assert service.get_source("greenhouse", "global", "acme").is_active is False

    service.set_active("greenhouse", "global", "acme", True)
    db_session.commit()
    assert service.get_source("greenhouse", "global", "acme").is_active is True


def test_set_active_missing_source_raises(db_session):
    service = SourceRegistryService(db_session)
    with pytest.raises(SourceRegistryError, match="Source not found"):
        service.set_active("lever", "global", "nope", False)


def test_set_active_invalid_identity_raises(db_session):
    service = SourceRegistryService(db_session)
    with pytest.raises(SourceRegistryError):
        service.set_active("unknown", "global", "acme", True)
    with pytest.raises(SourceRegistryError):
        service.set_active("lever", "apac", "acme", True)
    with pytest.raises(SourceRegistryError):
        service.set_active("greenhouse", "global", "bad board", True)


def test_set_active_non_bool_raises(db_session):
    service = SourceRegistryService(db_session)
    with pytest.raises(SourceRegistryError, match="is_active must be a boolean"):
        service.set_active("greenhouse", "global", "acme", 1)


def test_get_source_invalid_identity_raises(db_session):
    service = SourceRegistryService(db_session)
    with pytest.raises(SourceRegistryError):
        service.get_source("unknown", "global", "acme")
    with pytest.raises(SourceRegistryError):
        service.get_source("greenhouse", "eu", "acme")
    with pytest.raises(SourceRegistryError):
        service.get_source("ashby", "global", "")


def test_list_sources_and_active_only(db_session):
    service = SourceRegistryService(db_session)
    service.register_source(_reg(ats_provider="greenhouse", board_identifier="a"))
    service.register_source(_reg(ats_provider="lever", board_identifier="b"))
    service.register_source(_reg(ats_provider="ashby", board_identifier="c", is_active=False))
    db_session.commit()

    assert len(service.list_sources()) == 3
    active = service.list_sources(active_only=True)
    assert {s.board_identifier for s in active} == {"a", "b"}


# ---------------------------------------------------------------------------
# Manifest sync
# ---------------------------------------------------------------------------


def test_sync_manifest_creates_then_unchanged(db_session):
    service = SourceRegistryService(db_session)
    entries = [
        _reg(ats_provider="greenhouse", board_identifier="acme"),
        _reg(ats_provider="lever", board_identifier="globex", api_region="global"),
    ]

    first = service.sync_manifest(entries)
    assert first.created == 2 and first.updated == 0 and first.unchanged == 0

    second = service.sync_manifest(entries)
    assert second.created == 0 and second.updated == 0 and second.unchanged == 2

    rows = db_session.execute(select(JobSource)).scalars().all()
    assert len(rows) == 2


def test_sync_manifest_reports_mixed_outcomes(db_session):
    service = SourceRegistryService(db_session)
    service.register_source(_reg(ats_provider="greenhouse", board_identifier="same"))
    service.register_source(
        _reg(ats_provider="greenhouse", board_identifier="chg", company_name="Old")
    )
    db_session.commit()

    entries = [
        _reg(ats_provider="greenhouse", board_identifier="same"),
        _reg(ats_provider="greenhouse", board_identifier="chg", company_name="New"),
        _reg(ats_provider="ashby", board_identifier="newone"),
    ]
    result = service.sync_manifest(entries)
    assert result.created == 1
    assert result.updated == 1
    assert result.unchanged == 1


def test_sync_manifest_rejects_duplicate_identities(db_session):
    service = SourceRegistryService(db_session)
    entries = [
        _reg(ats_provider="greenhouse", board_identifier="dup"),
        _reg(ats_provider="greenhouse", board_identifier="dup"),
    ]
    with pytest.raises(SourceRegistryError, match="Duplicate source identity"):
        service.sync_manifest(entries)
    assert db_session.execute(select(JobSource)).scalars().all() == []


def test_sync_manifest_empty_entries_is_noop(db_session):
    service = SourceRegistryService(db_session)
    result = service.sync_manifest([])
    assert result.created == 0
    assert result.updated == 0
    assert result.unchanged == 0
    assert result.entries == ()
    assert db_session.execute(select(JobSource)).scalars().all() == []


def test_sync_manifest_dry_run_reports_planned_outcomes(db_session):
    service = SourceRegistryService(db_session)
    service.register_source(_reg(ats_provider="greenhouse", board_identifier="same"))
    service.register_source(
        _reg(ats_provider="greenhouse", board_identifier="chg", company_name="Old")
    )
    db_session.commit()

    entries = [
        _reg(ats_provider="greenhouse", board_identifier="same"),
        _reg(ats_provider="greenhouse", board_identifier="chg", company_name="New"),
        _reg(ats_provider="ashby", board_identifier="newone"),
    ]
    result = service.sync_manifest(entries, dry_run=True)

    assert result.dry_run is True
    assert result.created == 1
    assert result.updated == 1
    assert result.unchanged == 1
    labels = "\n".join(result.entries)
    assert "would-create" in labels
    assert "would-update" in labels
    assert "would-unchanged" in labels

    rows = {s.board_identifier for s in db_session.execute(select(JobSource)).scalars().all()}
    assert rows == {"same", "chg"}


def test_sync_manifest_rolls_back_on_validation_failure(db_session):
    service = SourceRegistryService(db_session)
    entries = [
        _reg(ats_provider="greenhouse", board_identifier="ok"),
        _reg(ats_provider="lever", board_identifier="boom", api_region="apac"),
    ]
    with pytest.raises(SourceRegistryError):
        service.sync_manifest(entries)
    assert db_session.execute(select(JobSource)).scalars().all() == []


def test_sync_manifest_rolls_back_on_persistence_exception(db_session, monkeypatch):
    service = SourceRegistryService(db_session)
    entries = [
        _reg(ats_provider="greenhouse", board_identifier="first"),
        _reg(ats_provider="lever", board_identifier="second", api_region="global"),
    ]

    original_flush = db_session.flush
    call_count = {"n": 0}

    def failing_flush(*args, **kwargs):
        call_count["n"] += 1
        if call_count["n"] >= 2:
            raise IntegrityError(
                "simulated unique violation",
                params=None,
                orig=Exception("UNIQUE constraint failed"),
            )
        return original_flush(*args, **kwargs)

    monkeypatch.setattr(db_session, "flush", failing_flush)

    with pytest.raises(SourceRegistryError, match="rolled back"):
        service.sync_manifest(entries)

    assert db_session.execute(select(JobSource)).scalars().all() == []


def test_sync_manifest_does_not_deactivate_absent_sources(db_session):
    service = SourceRegistryService(db_session)
    service.register_source(_reg(ats_provider="greenhouse", board_identifier="keep-me"))
    service.register_source(_reg(ats_provider="lever", board_identifier="also-keep"))
    db_session.commit()

    service.sync_manifest([_reg(ats_provider="greenhouse", board_identifier="keep-me")])
    rows = {
        s.board_identifier: s
        for s in db_session.execute(select(JobSource)).scalars().all()
    }
    assert set(rows.keys()) == {"keep-me", "also-keep"}
    assert rows["also-keep"].is_active is True
