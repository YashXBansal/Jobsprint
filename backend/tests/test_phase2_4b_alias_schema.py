import importlib.util
import pathlib
import pytest
from sqlalchemy import create_engine, text, Column, String, Integer, BigInteger, Boolean, MetaData, Table
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from app.models import Base, GeographicPlace, GeographicPlaceAlias

# Load migration 0007 dynamically to test its actual migration helpers
migration_path = pathlib.Path(__file__).parent.parent / "alembic" / "versions" / "0007_add_alias_metadata_and_population.py"
spec = importlib.util.spec_from_file_location("migration_0007", migration_path)
migration_0007 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(migration_0007)  # type: ignore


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
def migration_engine():
    """Dedicated migration engine with standalone legacy tables (no Base.metadata.create_all interference)
    specifically for testing _backfill_alias_sources and _assert_downgrade_safe helpers.
    """
    engine = create_engine("sqlite:///:memory:")
    metadata = MetaData()
    Table(
        "geographic_places",
        metadata,
        Column("id", String, primary_key=True),
        Column("identity_key", String, nullable=False),
        Column("name", String, nullable=False),
        Column("normalized_name", String, nullable=False),
        Column("place_type", String, nullable=False),
        Column("country_code", String, nullable=False),
        Column("population", BigInteger, nullable=True),
    )
    Table(
        "geographic_place_aliases",
        metadata,
        Column("id", String, primary_key=True),
        Column("place_id", String, nullable=False),
        Column("alias_name", String, nullable=False),
        Column("normalized_alias", String, nullable=False),
        Column("language_code", String, nullable=True),
        Column("geonames_alternate_name_id", BigInteger, nullable=True),
        Column("source", String, nullable=True),
        Column("is_preferred", Boolean, nullable=False, server_default="0"),
        Column("is_short", Boolean, nullable=False, server_default="0"),
        Column("is_colloquial", Boolean, nullable=False, server_default="0"),
        Column("is_historic", Boolean, nullable=False, server_default="0"),
        Column("valid_from", String, nullable=True),
        Column("valid_to", String, nullable=True),
    )
    metadata.create_all(engine)
    return engine


def test_population_constraints(db_session):
    p1 = GeographicPlace(
        identity_key="country:IN",
        name="India",
        normalized_name="india",
        place_type="country",
        country_code="IN",
        population=1400000000,
    )
    p2 = GeographicPlace(
        identity_key="country:US",
        name="United States",
        normalized_name="united states",
        place_type="country",
        country_code="US",
        population=None,
    )
    db_session.add_all([p1, p2])
    db_session.flush()

    nested = db_session.begin_nested()
    p_neg = GeographicPlace(
        identity_key="geoname:9999",
        name="Bad",
        normalized_name="bad",
        place_type="city",
        country_code="IN",
        population=-500,
    )
    db_session.add(p_neg)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()


def test_alias_provenance_and_defaults(db_session):
    place = GeographicPlace(
        identity_key="country:IN",
        name="India",
        normalized_name="india",
        place_type="country",
        country_code="IN",
    )
    db_session.add(place)
    db_session.flush()

    alias_new = GeographicPlaceAlias(
        place_id=place.id,
        alias_name="Hindustan",
        normalized_alias="hindustan",
        language_code="hi",
    )
    db_session.add(alias_new)
    db_session.flush()
    assert alias_new.source == "geonames"

    nested = db_session.begin_nested()
    alias_bad = GeographicPlaceAlias(
        place_id=place.id,
        alias_name="BadSrc",
        normalized_alias="badsrc",
        source="unsupported_source",
    )
    db_session.add(alias_bad)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()


def test_language_aware_alias_uniqueness(db_session):
    place = GeographicPlace(
        identity_key="geoname:1277333",
        name="Bengaluru",
        normalized_name="bengaluru",
        place_type="city",
        country_code="IN",
    )
    db_session.add(place)
    db_session.flush()

    a_en = GeographicPlaceAlias(place_id=place.id, alias_name="Bangalore", normalized_alias="bangalore", language_code="en")
    a_de = GeographicPlaceAlias(place_id=place.id, alias_name="Bangalore", normalized_alias="bangalore", language_code="de")
    db_session.add_all([a_en, a_de])
    db_session.flush()

    nested = db_session.begin_nested()
    a_dup_en = GeographicPlaceAlias(place_id=place.id, alias_name="Bangalore Extra", normalized_alias="bangalore", language_code="en")
    db_session.add(a_dup_en)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()

    a_null1 = GeographicPlaceAlias(place_id=place.id, alias_name="Blr", normalized_alias="blr", language_code=None)
    db_session.add(a_null1)
    db_session.flush()

    nested = db_session.begin_nested()
    a_null2 = GeographicPlaceAlias(place_id=place.id, alias_name="Blr 2", normalized_alias="blr", language_code=None)
    db_session.add(a_null2)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()


def test_geonames_alternate_name_id_uniqueness(db_session):
    place = GeographicPlace(
        identity_key="country:IN",
        name="India",
        normalized_name="india",
        place_type="country",
        country_code="IN",
    )
    db_session.add(place)
    db_session.flush()

    a1 = GeographicPlaceAlias(place_id=place.id, alias_name="A", normalized_alias="a", geonames_alternate_name_id=None)
    a2 = GeographicPlaceAlias(place_id=place.id, alias_name="B", normalized_alias="b", geonames_alternate_name_id=None)
    db_session.add_all([a1, a2])
    db_session.flush()

    a3 = GeographicPlaceAlias(place_id=place.id, alias_name="C", normalized_alias="c", geonames_alternate_name_id=999888)
    db_session.add(a3)
    db_session.flush()

    nested = db_session.begin_nested()
    a4 = GeographicPlaceAlias(place_id=place.id, alias_name="D", normalized_alias="d", geonames_alternate_name_id=999888)
    db_session.add(a4)
    with pytest.raises(IntegrityError):
        db_session.flush()
    nested.rollback()


def test_backfill_alias_sources_helper(migration_engine):
    """Test actual migration helper _backfill_alias_sources()."""
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    aliases_table = meta.tables["geographic_place_aliases"]

    with migration_engine.begin() as conn:
        conn.execute(aliases_table.insert(), [
            {"id": "a1", "place_id": "p1", "alias_name": "Test1", "normalized_alias": "test1", "language_code": "en", "source": None},
            {"id": "a2", "place_id": "p1", "alias_name": "Test2", "normalized_alias": "test2", "language_code": "de", "source": None},
        ])

        migration_0007._backfill_alias_sources(conn)

        sources = [r.source for r in conn.execute(aliases_table.select()).fetchall()]
        assert all(s == "legacy" for s in sources)


def test_downgrade_preflight_population_block(migration_engine):
    """Test _assert_downgrade_safe blocks downgrade when population is populated."""
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]

    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [
            {"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": 5000}
        ])
        with pytest.raises(RuntimeError, match="preflight failed: Found .* geographic_places rows with populated population"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_rich_metadata_block(migration_engine):
    """Test _assert_downgrade_safe blocks downgrade when rich metadata or non-legacy provenance exists."""
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]

    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [
            {"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": None}
        ])
        conn.execute(aliases_table.insert(), [
            {"id": "a1", "place_id": "p1", "alias_name": "Bharat", "normalized_alias": "bharat", "language_code": "hi", "geonames_alternate_name_id": 12345, "source": "geonames", "is_preferred": True}
        ])
        with pytest.raises(RuntimeError, match="preflight failed: Found .* geographic_place_aliases rows with rich metadata"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_is_preferred_block(migration_engine):
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]
    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [{"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": None}])
        conn.execute(aliases_table.insert(), [{"id": "a1", "place_id": "p1", "alias_name": "Test", "normalized_alias": "test", "language_code": "en", "source": "legacy", "is_preferred": True}])
        with pytest.raises(RuntimeError, match="preflight failed"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_is_short_block(migration_engine):
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]
    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [{"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": None}])
        conn.execute(aliases_table.insert(), [{"id": "a1", "place_id": "p1", "alias_name": "Test", "normalized_alias": "test", "language_code": "en", "source": "legacy", "is_short": True}])
        with pytest.raises(RuntimeError, match="preflight failed"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_is_colloquial_block(migration_engine):
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]
    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [{"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": None}])
        conn.execute(aliases_table.insert(), [{"id": "a1", "place_id": "p1", "alias_name": "Test", "normalized_alias": "test", "language_code": "en", "source": "legacy", "is_colloquial": True}])
        with pytest.raises(RuntimeError, match="preflight failed"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_is_historic_block(migration_engine):
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]
    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [{"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": None}])
        conn.execute(aliases_table.insert(), [{"id": "a1", "place_id": "p1", "alias_name": "Test", "normalized_alias": "test", "language_code": "en", "source": "legacy", "is_historic": True}])
        with pytest.raises(RuntimeError, match="preflight failed"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_valid_from_block(migration_engine):
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]
    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [{"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": None}])
        conn.execute(aliases_table.insert(), [{"id": "a1", "place_id": "p1", "alias_name": "Test", "normalized_alias": "test", "language_code": "en", "source": "legacy", "valid_from": "2020"}])
        with pytest.raises(RuntimeError, match="preflight failed"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_valid_to_block(migration_engine):
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]
    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [{"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": None}])
        conn.execute(aliases_table.insert(), [{"id": "a1", "place_id": "p1", "alias_name": "Test", "normalized_alias": "test", "language_code": "en", "source": "legacy", "valid_to": "2025"}])
        with pytest.raises(RuntimeError, match="preflight failed"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_multilingual_collision_block(migration_engine):
    """Test _assert_downgrade_safe blocks downgrade when multi-language aliases collide on normalized_alias."""
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]

    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [
            {"id": "p1", "identity_key": "geoname:123", "name": "City", "normalized_name": "city", "place_type": "city", "country_code": "US", "population": None}
        ])
        conn.execute(aliases_table.insert(), [
            {"id": "a1", "place_id": "p1", "alias_name": "Berlin", "normalized_alias": "berlin", "language_code": "en", "source": "legacy"},
            {"id": "a2", "place_id": "p1", "alias_name": "Berlín", "normalized_alias": "berlin", "language_code": "es", "source": "legacy"},
        ])
        with pytest.raises(RuntimeError, match="preflight failed: Cannot restore legacy uq_place_alias_normalized constraint"):
            migration_0007._assert_downgrade_safe(conn)


def test_downgrade_preflight_safe_success(migration_engine):
    """Test _assert_downgrade_safe passes successfully when no blocking conditions exist."""
    meta = MetaData()
    meta.reflect(bind=migration_engine)
    places_table = meta.tables["geographic_places"]
    aliases_table = meta.tables["geographic_place_aliases"]

    with migration_engine.begin() as conn:
        conn.execute(places_table.insert(), [
            {"id": "p1", "identity_key": "country:IN", "name": "India", "normalized_name": "india", "place_type": "country", "country_code": "IN", "population": None}
        ])
        conn.execute(aliases_table.insert(), [
            {"id": "a1", "place_id": "p1", "alias_name": "India", "normalized_alias": "india", "language_code": "en", "source": "legacy"}
        ])
        # Should not raise any exception
        migration_0007._assert_downgrade_safe(conn)