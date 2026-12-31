"""Phase 2.5.2 — Source Registry & controlled onboarding tests.

Deterministic. No live ATS calls. Uses only the existing ``db_session``
fixture from backend/tests/conftest.py (SQLite, FK PRAGMA on, per-test
create/drop). No network, no migrations, no seeding of the live database.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import time

import pytest
from sqlalchemy import func, select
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
    assert source.next_discovery_at is not None
    assert source.schedule_failure_count == 0


def test_metadata_update_preserves_existing_recurring_deadline(db_session):
    service = SourceRegistryService(db_session)
    source, _ = service.register_source(_reg())
    deadline = datetime(2030, 1, 2, tzinfo=timezone.utc)
    source.next_discovery_at = deadline
    db_session.commit()

    updated, outcome = service.register_source(
        _reg(company_name="Acme Updated")
    )
    db_session.commit()

    assert outcome == "updated"
    assert updated.next_discovery_at.replace(tzinfo=timezone.utc) == deadline


def test_explicit_reactivation_makes_source_due_from_database_clock(db_session):
    service = SourceRegistryService(db_session)
    source, _ = service.register_source(_reg(is_active=False))
    source.next_discovery_at = datetime(2030, 1, 2, tzinfo=timezone.utc)
    db_session.commit()

    service.set_active("greenhouse", "global", "acme", True)
    db_session.commit()

    assert source.is_active is True
    assert source.next_discovery_at is not None
    assert source.next_discovery_at.year < 2030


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


# ---------------------------------------------------------------------------
# Dispatch eligibility timestamp lifecycle
# ---------------------------------------------------------------------------


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _age_eligibility(db_session, source, old=None) -> datetime:
    old = old or datetime(2020, 1, 1, tzinfo=timezone.utc)
    source.dispatch_eligible_at = old
    db_session.commit()
    db_session.expire_all()
    return _as_utc(db_session.get(JobSource, source.id).dispatch_eligible_at)


def test_register_new_source_sets_recent_dispatch_eligible_at(db_session):
    before = datetime.now(timezone.utc) - timedelta(seconds=5)
    service = SourceRegistryService(db_session)
    source, outcome = service.register_source(_reg(board_identifier="fresh"))
    db_session.commit()
    db_session.refresh(source)
    after = datetime.now(timezone.utc) + timedelta(seconds=5)

    assert outcome == "created"
    assert source.dispatch_eligible_at is not None
    assert before <= _as_utc(source.dispatch_eligible_at) <= after
    assert source.failure_count == 0
    assert source.last_checked_at is None
    assert source.last_success_at is None


def test_activation_refreshes_dispatch_eligible_at_and_preserves_health(
    db_session,
):
    service = SourceRegistryService(db_session)
    source, _ = service.register_source(
        _reg(board_identifier="activate", is_active=False)
    )
    db_session.commit()
    old = _age_eligibility(db_session, source)
    source = db_session.get(JobSource, source.id)
    source.failure_count = 3
    source.last_checked_at = datetime(2026, 12, 1, tzinfo=timezone.utc)
    source.last_success_at = datetime(2026, 11, 30, tzinfo=timezone.utc)
    db_session.commit()

    service.set_active("greenhouse", "global", "activate", True)
    db_session.commit()
    db_session.expire_all()
    activated = db_session.get(JobSource, source.id)

    assert activated.is_active is True
    assert _as_utc(activated.dispatch_eligible_at) > old
    assert activated.failure_count == 3
    assert activated.last_checked_at is not None
    assert activated.last_success_at is not None


def test_reactivation_refreshes_dispatch_eligible_at(db_session):
    service = SourceRegistryService(db_session)
    source, _ = service.register_source(_reg(board_identifier="reactivate"))
    db_session.commit()
    service.set_active("greenhouse", "global", "reactivate", False)
    db_session.commit()
    old = _age_eligibility(db_session, source)

    service.set_active("greenhouse", "global", "reactivate", True)
    db_session.commit()
    db_session.expire_all()
    reactivated = db_session.get(JobSource, source.id)

    assert reactivated.is_active is True
    assert _as_utc(reactivated.dispatch_eligible_at) > old


def test_manifest_registration_activation_refreshes_dispatch_eligible_at(
    db_session,
):
    service = SourceRegistryService(db_session)
    source, _ = service.register_source(
        _reg(board_identifier="manifest", is_active=False)
    )
    db_session.commit()
    old = _age_eligibility(db_session, source)

    _, outcome = service.register_source(
        _reg(board_identifier="manifest", is_active=True)
    )
    db_session.commit()
    db_session.expire_all()
    updated = db_session.get(JobSource, source.id)

    assert outcome == "updated"
    assert updated.is_active is True
    assert _as_utc(updated.dispatch_eligible_at) > old


@pytest.mark.parametrize(
    "schedule_deadline",
    [
        None,
        datetime(2030, 1, 1, tzinfo=timezone.utc),
        datetime(2020, 1, 1, tzinfo=timezone.utc),
    ],
)
def test_active_source_repair_initializes_schedule_from_database_clock(
    db_session, schedule_deadline
):
    old = datetime(2020, 1, 1, tzinfo=timezone.utc)
    repaired = JobSource(
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="repair",
        company_name="",
        is_active=True,
        failure_count=2,
        dispatch_eligible_at=old,
        next_discovery_at=schedule_deadline,
    )
    db_session.add(repaired)
    db_session.commit()
    service = SourceRegistryService(db_session)

    before = datetime.now(timezone.utc) - timedelta(seconds=5)
    _, outcome = service.register_source(
        _reg(board_identifier="repair", company_name="Repaired Corp")
    )
    db_session.commit()
    after = datetime.now(timezone.utc) + timedelta(seconds=5)
    db_session.expire_all()
    row = db_session.get(JobSource, repaired.id)

    assert outcome == "updated"
    assert row.company_name == "Repaired Corp"
    assert _as_utc(row.dispatch_eligible_at) > old
    assert before <= _as_utc(row.next_discovery_at) <= after
    assert row.failure_count == 2


def test_deactivation_and_metadata_change_do_not_reset_eligibility_time(
    db_session,
):
    service = SourceRegistryService(db_session)
    source, _ = service.register_source(
        _reg(board_identifier="stable", company_name="Old Name")
    )
    db_session.commit()
    aged = _age_eligibility(db_session, source)
    source = db_session.get(JobSource, source.id)
    source.failure_count = 5
    db_session.commit()

    service.set_active("greenhouse", "global", "stable", False)
    db_session.commit()
    db_session.expire_all()
    deactivated = db_session.get(JobSource, source.id)
    assert _as_utc(deactivated.dispatch_eligible_at) == aged

    service.register_source(
        _reg(
            board_identifier="stable",
            company_name="New Name",
            careers_url="https://example.com/careers",
        )
    )
    db_session.commit()
    db_session.expire_all()
    updated = db_session.get(JobSource, source.id)

    assert updated.company_name == "New Name"
    assert _as_utc(updated.dispatch_eligible_at) == aged
    assert updated.failure_count == 5


@pytest.mark.pg
def test_pg_registration_uses_clock_timestamp_not_transaction_start(
    pg_test_session_factory,
):
    session = pg_test_session_factory()
    try:
        with session.begin():
            tx_now = session.execute(select(func.now())).scalar_one()
            time.sleep(0.02)
            source, outcome = SourceRegistryService(session).register_source(
                _reg(board_identifier="pg-clock")
            )
            assert outcome == "created"
            assert source.dispatch_eligible_at is not None
            assert source.dispatch_eligible_at > tx_now
    finally:
        session.close()
