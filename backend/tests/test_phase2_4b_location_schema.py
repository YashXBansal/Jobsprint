import importlib.util
import pathlib
import uuid
import pytest
from sqlalchemy import create_engine, text, Column, String, Integer, MetaData, Table
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from app.models import (
    Base,
    JobSource,
    Job,
    JobSourcePosting,
    GeographicPlace,
    GeographicPlaceAlias,
    GeographicRegion,
    JobSourcePostingLocation,
)

# Load migration 0006 dynamically to test its actual upgrade helpers
migration_path = pathlib.Path(__file__).parent.parent / "alembic" / "versions" / "0006_add_location_identity_and_resolution_metadata.py"
spec = importlib.util.spec_from_file_location("migration_0006", migration_path)
migration_0006 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(migration_0006)  # type: ignore


@pytest.fixture
def db_engine():
    engine = create_engine("sqlite:///:memory:")
    with engine.connect() as conn:
        conn.execute(text("PRAGMA foreign_keys=ON"))
        conn.commit()
    Base.metadata.create_all(engine)
    return engine


@pytest.fixture
def db_session(db_engine):
    SessionLocal = sessionmaker(bind=db_engine)
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()


@pytest.fixture
def legacy_engine():
    """Dedicated legacy engine for migration helper tests without Base.metadata interference.
    Creates a fresh SQLite in-memory table named geographic_places with a nullable identity_key
    and NO unique constraint, permitting initial NULLs and duplicate test seeding.
    """
    engine = create_engine("sqlite:///:memory:")
    metadata = MetaData()
    Table(
        "geographic_places",
        metadata,
        Column("id", String, primary_key=True),
        Column("identity_key", String, nullable=True),
        Column("place_type", String),
        Column("country_code", String),
        Column("subdivision_code", String),
        Column("geonames_id", Integer),
    )
    metadata.create_all(engine)
    return engine


def _create_base_posting(session):
    source = JobSource(
        company_name="Acme Corp",
        ats_provider="greenhouse",
        board_identifier="acme",
        api_region="global",
    )
    job = Job(
        company_name="Acme Corp",
        title="Backend Engineer",
        normalized_title="backend engineer",
        dedupe_key="acme-backend-1",
    )
    session.add_all([source, job])
    session.flush()

    posting = JobSourcePosting(
        job_id=job.id,
        source_id=source.id,
        source_url="https://boards.greenhouse.io/acme/jobs/1",
        canonical_url="https://boards.greenhouse.io/acme/jobs/1",
        content_hash="abc123hash",
    )
    session.add(posting)
    session.flush()
    return posting


def test_geographic_place_identity_key_mandatory(db_session):
    place_missing_key = GeographicPlace(
        identity_key=None,  # type: ignore
        name="Bengaluru",
        normalized_name="bengaluru",
        place_type="city",
        country_code="IN",
    )
    db_session.add(place_missing_key)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_geographic_place_identity_key_uniqueness(db_session):
    place1 = GeographicPlace(
        identity_key="geoname:1277333",
        name="Bengaluru",
        normalized_name="bengaluru",
        place_type="city",
        country_code="IN",
        geonames_id=1277333,
    )
    db_session.add(place1)
    db_session.flush()
    assert place1.is_curated is False

    nested = db_session.begin_nested()
    place_dup = GeographicPlace(
        identity_key="geoname:1277333",
        name="Bangalore",
        normalized_name="bangalore",
        place_type="city",
        country_code="IN",
    )
    db_session.add(place_dup)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()


def test_geographic_place_alias_is_curated_default(db_session):
    place = GeographicPlace(
        identity_key="country:IN",
        name="India",
        normalized_name="india",
        place_type="country",
        country_code="IN",
    )
    db_session.add(place)
    db_session.flush()

    alias = GeographicPlaceAlias(
        place_id=place.id,
        alias_name="Bharat",
        normalized_alias="bharat",
    )
    db_session.add(alias)
    db_session.flush()
    assert alias.is_curated is False


def test_backfill_identity_keys_helper(legacy_engine):
    """Test migration helper _backfill_identity_keys() using the independent legacy engine:
    1. Country with geonames_id -> country:IN (country takes precedence)
    2. Subdivision with geonames_id -> legacy:place:<uuid> (subdivision takes precedence and falls back to legacy)
    3. City with geonames_id -> geoname:999999
    4. Unmatched record -> legacy:place:<uuid>
    """
    legacy_metadata = MetaData()
    legacy_metadata.reflect(bind=legacy_engine)
    legacy_metadata = MetaData()
    legacy_metadata.reflect(bind=legacy_engine)
    legacy_places = legacy_metadata.tables["geographic_places"]

    with legacy_engine.begin() as conn:
        conn.execute(legacy_places.insert(), [
            {"id": "uuid-country", "identity_key": None, "place_type": "country", "country_code": "IN", "subdivision_code": None, "geonames_id": 1269750},
            {"id": "uuid-sub", "identity_key": None, "place_type": "subdivision", "country_code": "IN", "subdivision_code": "IN-DL", "geonames_id": 1273294},
            {"id": "uuid-geo", "identity_key": None, "place_type": "city", "country_code": "US", "subdivision_code": None, "geonames_id": 999999},
            {"id": "uuid-legacy", "identity_key": None, "place_type": "city", "country_code": "XX", "subdivision_code": None, "geonames_id": None},
        ])

        migration_0006._backfill_identity_keys(conn)

        rows = {r.id: r.identity_key for r in conn.execute(legacy_places.select()).fetchall()}
        assert rows["uuid-country"] == "country:IN"
        assert rows["uuid-sub"].startswith("legacy:place:")
        assert rows["uuid-geo"] == "geoname:999999"
        assert rows["uuid-legacy"].startswith("legacy:place:")


def test_assert_no_duplicate_identity_keys_helper(legacy_engine):
    """Test migration helper _assert_no_duplicate_identity_keys() against the independent legacy engine."""
    legacy_metadata = MetaData()
    legacy_metadata.reflect(bind=legacy_engine)
    legacy_places = legacy_metadata.tables["geographic_places"]

    # 1. Test success when no duplicates exist
    with legacy_engine.begin() as conn:
        conn.execute(legacy_places.insert(), [
            {"id": "1", "identity_key": "geoname:111", "place_type": "city", "country_code": "US"},
            {"id": "2", "identity_key": "geoname:222", "place_type": "city", "country_code": "US"},
        ])
        migration_0006._assert_no_duplicate_identity_keys(conn)

    # 2. Test RuntimeError failure when duplicates exist
    with legacy_engine.begin() as conn:
        conn.execute(text("DELETE FROM geographic_places"))
        conn.execute(legacy_places.insert(), [
            {"id": "1", "identity_key": "geoname:12345", "place_type": "city", "country_code": "US"},
            {"id": "2", "identity_key": "geoname:12345", "place_type": "city", "country_code": "US"},
        ])
        with pytest.raises(RuntimeError, match="preflight failed: Duplicate identity_key values"):
            migration_0006._assert_no_duplicate_identity_keys(conn)


def test_posting_location_xor_consistency_and_defaults(db_session):
    posting = _create_base_posting(db_session)

    place = GeographicPlace(
        identity_key="geoname:1277333",
        name="Bengaluru",
        normalized_name="bengaluru",
        place_type="city",
        country_code="IN",
    )
    region = GeographicRegion(
        country_code="IN",
        region_name="Delhi NCR",
        normalized_name="delhi ncr",
        region_type="metropolitan",
    )
    db_session.add_all([place, region])
    db_session.flush()

    # 1. Valid resolved place-only row + default resolution_metadata
    loc_place = JobSourcePostingLocation(
        posting_id=posting.id,
        place_id=place.id,
        region_id=None,
        raw_text="Bengaluru, India",
        resolution_status="resolved",
        ordinal=0,
    )
    db_session.add(loc_place)
    db_session.flush()
    assert loc_place.resolution_metadata == {}

    # 2. Valid resolved region-only row
    loc_region = JobSourcePostingLocation(
        posting_id=posting.id,
        place_id=None,
        region_id=region.id,
        raw_text="Delhi NCR",
        resolution_status="resolved",
        ordinal=1,
    )
    db_session.add(loc_region)
    db_session.flush()
    assert loc_region.region.region_name == "Delhi NCR"

    # 3. Valid unresolved & ambiguous rows with neither reference
    loc_unresolved = JobSourcePostingLocation(
        posting_id=posting.id,
        raw_text="Somewhere",
        resolution_status="unresolved",
        ordinal=2,
    )
    loc_ambiguous = JobSourcePostingLocation(
        posting_id=posting.id,
        raw_text="London",
        resolution_status="ambiguous",
        ordinal=3,
    )
    db_session.add_all([loc_unresolved, loc_ambiguous])
    db_session.flush()

    # 4. Reject resolved row with BOTH place_id and region_id using savepoint
    nested = db_session.begin_nested()
    loc_both = JobSourcePostingLocation(
        posting_id=posting.id,
        place_id=place.id,
        region_id=region.id,
        raw_text="Invalid Both",
        resolution_status="resolved",
        ordinal=4,
    )
    db_session.add(loc_both)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()

    # 5. Reject resolved row with NEITHER place_id nor region_id using savepoint
    nested = db_session.begin_nested()
    loc_neither = JobSourcePostingLocation(
        posting_id=posting.id,
        place_id=None,
        region_id=None,
        raw_text="Invalid Neither",
        resolution_status="resolved",
        ordinal=5,
    )
    db_session.add(loc_neither)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()

    # 6. Reject unresolved row with region_id populated using savepoint
    nested = db_session.begin_nested()
    loc_unresolved_with_region = JobSourcePostingLocation(
        posting_id=posting.id,
        region_id=region.id,
        raw_text="Invalid Unresolved Region",
        resolution_status="unresolved",
        ordinal=6,
    )
    db_session.add(loc_unresolved_with_region)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()