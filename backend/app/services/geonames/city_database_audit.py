"""Read-only row-level reconciliation of baseline GeoNames cities."""

from dataclasses import dataclass
from enum import Enum
from typing import Iterable

from sqlalchemy import or_, select, text
from sqlalchemy.orm import Session

from app.core.database import SessionLocal
from app.models.job import GeographicPlace
from app.services.geonames.parsers import PopulatedPlaceRecord


class CityDatabaseMatchStatus(str, Enum):
    BOTH_IDENTIFIERS_SAME_ROW = "both_identifiers_same_row"
    IDENTITY_ONLY_NULL_GEONAMES_ID = "identity_only_null_geonames_id"
    IDENTITY_ONLY_CONFLICTING_GEONAMES_ID = (
        "identity_only_conflicting_geonames_id"
    )
    GEONAMES_ID_ONLY = "geonames_id_only"
    SPLIT_BRAIN = "split_brain"
    MULTIPLE_IDENTITY_MATCHES = "multiple_identity_matches"
    MULTIPLE_GEONAMES_ID_MATCHES = "multiple_geonames_id_matches"
    MULTIPLE_MATCHES = "multiple_matches"
    NO_MATCH = "no_match"


@dataclass(frozen=True)
class ExpectedCityParent:
    parent_place_id: str
    parent_place_type: str
    resolution_reason: str


@dataclass(frozen=True)
class CityDatabaseRowSnapshot:
    id: str
    identity_key: str
    geonames_id: int | None
    place_type: str
    country_code: str
    parent_place_id: str | None
    subdivision_code: str | None
    is_curated: bool


@dataclass(frozen=True)
class CityDatabaseRowAudit:
    row: CityDatabaseRowSnapshot
    structural_issues: tuple[str, ...]


@dataclass(frozen=True)
class CityDatabaseAuditEntry:
    source: PopulatedPlaceRecord
    match_status: CityDatabaseMatchStatus
    identity_matches: tuple[CityDatabaseRowAudit, ...]
    geonames_id_matches: tuple[CityDatabaseRowAudit, ...]
    expected_parent: ExpectedCityParent

    @property
    def matched_rows(self) -> tuple[CityDatabaseRowAudit, ...]:
        """Return unique matched rows across both identifier lookups."""
        by_id: dict[str, CityDatabaseRowAudit] = {}

        for row_audit in (
            *self.identity_matches,
            *self.geonames_id_matches,
        ):
            by_id.setdefault(row_audit.row.id, row_audit)

        return tuple(by_id.values())

    @property
    def unique_matched_row(self) -> CityDatabaseRowAudit | None:
        rows = self.matched_rows
        return rows[0] if len(rows) == 1 else None


@dataclass(frozen=True)
class CityDatabaseAuditReport:
    entries: tuple[CityDatabaseAuditEntry, ...]
    database_city_row_count: int
    database_only_city_row_count: int
    database_only_city_row_samples: tuple[CityDatabaseRowSnapshot, ...]
    query_batch_size: int


def _snapshot(row: GeographicPlace) -> CityDatabaseRowSnapshot:
    return CityDatabaseRowSnapshot(
        id=str(row.id),
        identity_key=row.identity_key,
        geonames_id=row.geonames_id,
        place_type=row.place_type,
        country_code=row.country_code,
        parent_place_id=(
            str(row.parent_place_id)
            if row.parent_place_id is not None
            else None
        ),
        subdivision_code=row.subdivision_code,
        is_curated=bool(row.is_curated),
    )


def _classify_city_matches(
    identity_matches: list[CityDatabaseRowSnapshot],
    geonames_matches: list[CityDatabaseRowSnapshot],
) -> CityDatabaseMatchStatus:
    if len(identity_matches) > 1 and len(geonames_matches) > 1:
        return CityDatabaseMatchStatus.MULTIPLE_MATCHES

    if len(identity_matches) > 1:
        return CityDatabaseMatchStatus.MULTIPLE_IDENTITY_MATCHES

    if len(geonames_matches) > 1:
        return CityDatabaseMatchStatus.MULTIPLE_GEONAMES_ID_MATCHES

    if identity_matches and geonames_matches:
        if identity_matches[0].id == geonames_matches[0].id:
            return CityDatabaseMatchStatus.BOTH_IDENTIFIERS_SAME_ROW

        return CityDatabaseMatchStatus.SPLIT_BRAIN

    if identity_matches:
        if identity_matches[0].geonames_id is None:
            return CityDatabaseMatchStatus.IDENTITY_ONLY_NULL_GEONAMES_ID

        return (
            CityDatabaseMatchStatus
            .IDENTITY_ONLY_CONFLICTING_GEONAMES_ID
        )

    if geonames_matches:
        return CityDatabaseMatchStatus.GEONAMES_ID_ONLY

    return CityDatabaseMatchStatus.NO_MATCH


def _audit_city_row(
    row: CityDatabaseRowSnapshot,
    source: PopulatedPlaceRecord,
    expected_parent: ExpectedCityParent,
) -> CityDatabaseRowAudit:
    issues: list[str] = []

    if row.place_type != "city":
        issues.append("place_type_not_city")

    if row.country_code != source.country_code:
        issues.append("country_code_mismatch")

    if row.parent_place_id != expected_parent.parent_place_id:
        issues.append("parent_place_id_mismatch")

    if row.subdivision_code is not None:
        issues.append("subdivision_code_not_null")

    # is_curated is recorded, not treated as a structural error.
    return CityDatabaseRowAudit(
        row=row,
        structural_issues=tuple(issues),
    )


def audit_city_database_rows(
    session: Session,
    city_records: Iterable[PopulatedPlaceRecord],
    expected_parents: dict[int, ExpectedCityParent],
    batch_size: int = 500,
    sample_limit: int = 20,
) -> CityDatabaseAuditReport:
    """Audit source city identities and parent relationships.

    The caller MUST establish and verify a PostgreSQL read-only
    transaction before invoking this function.

    All identity and GeoNames-ID matches are queried across every
    place_type. Database-only rows are city rows matching neither
    identifier of any baseline source city.
    """

    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size <= 0
    ):
        raise ValueError("batch_size must be a positive integer.")

    if (
        isinstance(sample_limit, bool)
        or not isinstance(sample_limit, int)
        or sample_limit < 0
    ):
        raise ValueError("sample_limit must be a non-negative integer.")

    records = tuple(city_records)
    source_ids = [record.geoname_id for record in records]

    if len(source_ids) != len(set(source_ids)):
        raise ValueError("Duplicate baseline city GeoNames IDs.")

    source_id_set = set(source_ids)

    if set(expected_parents) != source_id_set:
        missing = source_id_set - set(expected_parents)
        extra = set(expected_parents) - source_id_set
        raise ValueError(
            "Expected parent map does not match source city IDs. "
            f"Missing: {len(missing)}, extra: {len(extra)}."
        )

    for geoname_id, expected in expected_parents.items():
        if (
            not expected.parent_place_id
            or expected.parent_place_type not in {"country", "subdivision"}
            or not expected.resolution_reason
        ):
            raise ValueError(
                f"Invalid expected parent for city GeoNames ID {geoname_id}."
            )

    identity_keys = [
        f"geoname:{record.geoname_id}"
        for record in records
    ]

    source_identity_set = set(identity_keys)

    identity_rows_by_key: dict[
        str, list[CityDatabaseRowSnapshot]
    ] = {key: [] for key in identity_keys}

    geonames_rows_by_id: dict[
        int, list[CityDatabaseRowSnapshot]
    ] = {geoname_id: [] for geoname_id in source_ids}

    # ---------------------------------------------------------
    # 1. Batched lookup across ALL place types.
    # ---------------------------------------------------------
    for offset in range(0, len(records), batch_size):
        chunk = records[offset:offset + batch_size]

        chunk_identity_keys = [
            f"geoname:{record.geoname_id}"
            for record in chunk
        ]
        chunk_geoname_ids = [
            record.geoname_id
            for record in chunk
        ]

        stmt = (
            select(GeographicPlace)
            .where(
                or_(
                    GeographicPlace.identity_key.in_(
                        chunk_identity_keys
                    ),
                    GeographicPlace.geonames_id.in_(
                        chunk_geoname_ids
                    ),
                )
            )
        )

        rows = session.execute(stmt).scalars().all()

        for row in rows:
            snapshot = _snapshot(row)

            if snapshot.identity_key in identity_rows_by_key:
                identity_rows_by_key[snapshot.identity_key].append(
                    snapshot
                )

            if snapshot.geonames_id in geonames_rows_by_id:
                geonames_rows_by_id[snapshot.geonames_id].append(
                    snapshot
                )

    # ---------------------------------------------------------
    # 2. Classify each source city and inspect every matched row.
    # ---------------------------------------------------------
    entries: list[CityDatabaseAuditEntry] = []

    for record in records:
        identity_key = f"geoname:{record.geoname_id}"
        expected_parent = expected_parents[record.geoname_id]

        identity_snapshots = identity_rows_by_key[identity_key]
        geonames_snapshots = geonames_rows_by_id[record.geoname_id]

        status = _classify_city_matches(
            identity_snapshots,
            geonames_snapshots,
        )

        identity_audits = tuple(
            _audit_city_row(row, record, expected_parent)
            for row in identity_snapshots
        )
        geonames_audits = tuple(
            _audit_city_row(row, record, expected_parent)
            for row in geonames_snapshots
        )

        entries.append(
            CityDatabaseAuditEntry(
                source=record,
                match_status=status,
                identity_matches=identity_audits,
                geonames_id_matches=geonames_audits,
                expected_parent=expected_parent,
            )
        )

    # ---------------------------------------------------------
    # 3. Scan all existing city rows for database-only records.
    # ---------------------------------------------------------
    city_stmt = (
        select(
            GeographicPlace.id,
            GeographicPlace.identity_key,
            GeographicPlace.geonames_id,
            GeographicPlace.place_type,
            GeographicPlace.country_code,
            GeographicPlace.parent_place_id,
            GeographicPlace.subdivision_code,
            GeographicPlace.is_curated,
        )
        .where(GeographicPlace.place_type == "city")
        .execution_options(stream_results=True)
    )

    city_result = session.execute(city_stmt)

    database_city_row_count = 0
    database_only_count = 0
    database_only_samples: list[CityDatabaseRowSnapshot] = []

    for row in city_result.yield_per(2000):
        database_city_row_count += 1

        snapshot = CityDatabaseRowSnapshot(
            id=str(row.id),
            identity_key=row.identity_key,
            geonames_id=row.geonames_id,
            place_type=row.place_type,
            country_code=row.country_code,
            parent_place_id=(
                str(row.parent_place_id)
                if row.parent_place_id is not None
                else None
            ),
            subdivision_code=row.subdivision_code,
            is_curated=bool(row.is_curated),
        )

        is_source_referenced = (
            snapshot.identity_key in source_identity_set
            or snapshot.geonames_id in source_id_set
        )

        if not is_source_referenced:
            database_only_count += 1

            if len(database_only_samples) < sample_limit:
                database_only_samples.append(snapshot)

    return CityDatabaseAuditReport(
        entries=tuple(entries),
        database_city_row_count=database_city_row_count,
        database_only_city_row_count=database_only_count,
        database_only_city_row_samples=tuple(database_only_samples),
        query_batch_size=batch_size,
    )


def run_read_only_city_database_audit(
    city_records: Iterable[PopulatedPlaceRecord],
    expected_parents: dict[int, ExpectedCityParent],
    batch_size: int = 500,
    sample_limit: int = 20,
) -> CityDatabaseAuditReport:
    """Run the city audit in a dedicated verified read-only transaction."""

    session = SessionLocal()

    try:
        # MUST be the first SQL statement in this transaction.
        session.execute(text("SET TRANSACTION READ ONLY"))

        read_only = session.execute(
            text("SHOW transaction_read_only")
        ).scalar_one()

        if str(read_only).lower() != "on":
            raise RuntimeError(
                "PostgreSQL read-only verification failed: "
                f"{read_only!r}"
            )

        report = audit_city_database_rows(
            session=session,
            city_records=city_records,
            expected_parents=expected_parents,
            batch_size=batch_size,
            sample_limit=sample_limit,
        )

        if session.new or session.dirty or session.deleted:
            raise RuntimeError(
                "Read-only city audit unexpectedly changed ORM session state."
            )

        return report

    finally:
        # Never commit. End the transaction with rollback.
        session.rollback()
        session.close()