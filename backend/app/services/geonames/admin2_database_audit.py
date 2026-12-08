"""Read-only PostgreSQL reconciliation for Admin2 source parent coverage.

This module audits Admin1 parent records referenced by Admin2 source data.
It never inserts, updates, deletes, or commits database records.
"""

from dataclasses import dataclass
from enum import Enum
from typing import Iterable

from sqlalchemy import and_, or_, select, text
from sqlalchemy.orm import Session

from app.core.database import SessionLocal
from app.models.job import GeographicPlace
from app.services.geonames.parsers import Admin1Record


class Admin1DatabaseMatchStatus(str, Enum):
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
class CountryDatabaseAudit:
    country_code: str
    country_row_ids: tuple[str, ...]
    identity_row_ids: tuple[str, ...]
    canonical_country_row_id: str | None
    issues: tuple[str, ...]


@dataclass(frozen=True)
class Admin1DatabaseAudit:
    source: Admin1Record
    match_status: Admin1DatabaseMatchStatus
    identity_match_ids: tuple[str, ...]
    geonames_id_match_ids: tuple[str, ...]
    unique_candidate_row_id: str | None
    candidate_place_type: str | None
    candidate_country_code: str | None
    candidate_parent_place_id: str | None
    candidate_subdivision_code: str | None
    structural_issues: tuple[str, ...]


@dataclass(frozen=True)
class Admin2DatabaseAuditReport:
    admin1_entries: tuple[Admin1DatabaseAudit, ...]
    country_entries: tuple[CountryDatabaseAudit, ...]
    query_batch_size: int


def _chunks(values: list, size: int):
    for offset in range(0, len(values), size):
        yield values[offset:offset + size]


def _classify_identifier_matches(
    identity_rows: list[GeographicPlace],
    geonames_rows: list[GeographicPlace],
) -> Admin1DatabaseMatchStatus:
    """Classify independent identity and GeoNames ID lookup results."""

    if len(identity_rows) > 1 and len(geonames_rows) > 1:
        return Admin1DatabaseMatchStatus.MULTIPLE_MATCHES

    if len(identity_rows) > 1:
        return Admin1DatabaseMatchStatus.MULTIPLE_IDENTITY_MATCHES

    if len(geonames_rows) > 1:
        return Admin1DatabaseMatchStatus.MULTIPLE_GEONAMES_ID_MATCHES

    if identity_rows and geonames_rows:
        if identity_rows[0].id == geonames_rows[0].id:
            return Admin1DatabaseMatchStatus.BOTH_IDENTIFIERS_SAME_ROW

        return Admin1DatabaseMatchStatus.SPLIT_BRAIN

    if identity_rows:
        if identity_rows[0].geonames_id is None:
            return Admin1DatabaseMatchStatus.IDENTITY_ONLY_NULL_GEONAMES_ID

        return (
            Admin1DatabaseMatchStatus
            .IDENTITY_ONLY_CONFLICTING_GEONAMES_ID
        )

    if geonames_rows:
        return Admin1DatabaseMatchStatus.GEONAMES_ID_ONLY

    return Admin1DatabaseMatchStatus.NO_MATCH


def audit_admin1_database_rows(
    session: Session,
    admin1_records: Iterable[Admin1Record],
    batch_size: int = 500,
    additional_country_codes: Iterable[str] = (),
) -> Admin2DatabaseAuditReport:
    """Audit Admin1 parent identities and hierarchy using an existing session.

    The caller MUST establish and verify a PostgreSQL read-only transaction
    before calling this function.
    """

    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size <= 0
    ):
        raise ValueError("batch_size must be a positive integer.")

    records = tuple(admin1_records)

    identity_keys = [f"geoname:{record.geoname_id}" for record in records]
    geoname_ids = [record.geoname_id for record in records]

    if len(identity_keys) != len(set(identity_keys)):
        raise ValueError("Duplicate Admin1 source identity keys.")

    if len(geoname_ids) != len(set(geoname_ids)):
        raise ValueError("Duplicate Admin1 source GeoNames IDs.")

    # ---------------------------------------------------------
    # 1. Load canonical country candidates.
    # ---------------------------------------------------------
    country_codes = sorted(
    {record.country_code for record in records}
    | {
        code
        for code in additional_country_codes
        if isinstance(code, str) and code
    }
)
    country_identity_keys = [f"country:{code}" for code in country_codes]

    country_rows_by_code: dict[str, list[GeographicPlace]] = {
        code: [] for code in country_codes
    }
    country_identity_rows: dict[str, list[GeographicPlace]] = {
        key: [] for key in country_identity_keys
    }

    if country_codes:
        country_stmt = (
            select(GeographicPlace)
            .where(
                or_(
                    GeographicPlace.identity_key.in_(country_identity_keys),
                    and_(
                        GeographicPlace.place_type == "country",
                        GeographicPlace.country_code.in_(country_codes),
                    ),
                )
            )
        )

        country_rows = session.execute(country_stmt).scalars().all()

        for row in country_rows:
            if row.identity_key in country_identity_rows:
                country_identity_rows[row.identity_key].append(row)

            if (
                row.place_type == "country"
                and row.country_code in country_rows_by_code
            ):
                country_rows_by_code[row.country_code].append(row)

    country_audits: dict[str, CountryDatabaseAudit] = {}

    for country_code in country_codes:
        expected_identity = f"country:{country_code}"
        by_code = country_rows_by_code[country_code]
        by_identity = country_identity_rows[expected_identity]
        issues: list[str] = []

        if not by_code:
            issues.append("country_row_missing")
        elif len(by_code) > 1:
            issues.append("country_rows_ambiguous")

        if not by_identity:
            issues.append("country_identity_missing")
        elif len(by_identity) > 1:
            issues.append("country_identity_ambiguous")

        if (
            len(by_code) == 1
            and len(by_identity) == 1
            and by_code[0].id != by_identity[0].id
        ):
            issues.append("country_identity_split_brain")

        canonical_country = None

        if len(by_code) == 1:
            country = by_code[0]

            if country.identity_key != expected_identity:
                issues.append("country_identity_mismatch")

            if country.country_code != country_code:
                issues.append("country_code_mismatch")

            if country.parent_place_id is not None:
                issues.append("country_parent_not_null")

            if country.subdivision_code is not None:
                issues.append("country_subdivision_code_not_null")

            if (
                len(by_identity) == 1
                and by_identity[0].id == country.id
            ):
                canonical_country = country

        country_audits[country_code] = CountryDatabaseAudit(
            country_code=country_code,
            country_row_ids=tuple(str(row.id) for row in by_code),
            identity_row_ids=tuple(str(row.id) for row in by_identity),
            canonical_country_row_id=(
                str(canonical_country.id)
                if canonical_country is not None
                else None
            ),
            issues=tuple(issues),
        )

    # ---------------------------------------------------------
    # 2. Query all place types by both Admin1 identifiers.
    #    Preserve each independent match collection.
    # ---------------------------------------------------------
    identity_rows_by_key: dict[str, list[GeographicPlace]] = {
        key: [] for key in identity_keys
    }
    geonames_rows_by_id: dict[int, list[GeographicPlace]] = {
        geoname_id: [] for geoname_id in geoname_ids
    }

    for identity_chunk, geoname_chunk in zip(
        _chunks(identity_keys, batch_size),
        _chunks(geoname_ids, batch_size),
    ):
        stmt = (
            select(GeographicPlace)
            .where(
                or_(
                    GeographicPlace.identity_key.in_(identity_chunk),
                    GeographicPlace.geonames_id.in_(geoname_chunk),
                )
            )
        )

        rows = session.execute(stmt).scalars().all()

        for row in rows:
            if row.identity_key in identity_rows_by_key:
                identity_rows_by_key[row.identity_key].append(row)

            if row.geonames_id in geonames_rows_by_id:
                geonames_rows_by_id[row.geonames_id].append(row)

    # ---------------------------------------------------------
    # 3. Classify identifier matches and structural invariants.
    # ---------------------------------------------------------
    admin1_audits: list[Admin1DatabaseAudit] = []

    for record in records:
        expected_identity = f"geoname:{record.geoname_id}"

        identity_matches = identity_rows_by_key[expected_identity]
        geonames_matches = geonames_rows_by_id[record.geoname_id]

        match_status = _classify_identifier_matches(
            identity_matches,
            geonames_matches,
        )

        unique_rows = {
            str(row.id): row
            for row in (*identity_matches, *geonames_matches)
        }

        candidate = next(iter(unique_rows.values())) if len(unique_rows) == 1 else None

        structural_issues: list[str] = []

        if candidate is not None:
            if candidate.place_type != "subdivision":
                structural_issues.append("subdivision_place_type_mismatch")

            if candidate.country_code != record.country_code:
                structural_issues.append("subdivision_country_code_mismatch")

            if candidate.subdivision_code is not None:
                structural_issues.append("subdivision_code_not_null")

            country_audit = country_audits[record.country_code]

            if country_audit.canonical_country_row_id is None:
                structural_issues.append("canonical_country_parent_unresolved")
            elif (
                candidate.parent_place_id is None
                or str(candidate.parent_place_id)
                != country_audit.canonical_country_row_id
            ):
                structural_issues.append("subdivision_parent_place_mismatch")

        admin1_audits.append(
            Admin1DatabaseAudit(
                source=record,
                match_status=match_status,
                identity_match_ids=tuple(
                    str(row.id) for row in identity_matches
                ),
                geonames_id_match_ids=tuple(
                    str(row.id) for row in geonames_matches
                ),
                unique_candidate_row_id=(
                    str(candidate.id) if candidate is not None else None
                ),
                candidate_place_type=(
                    candidate.place_type if candidate is not None else None
                ),
                candidate_country_code=(
                    candidate.country_code if candidate is not None else None
                ),
                candidate_parent_place_id=(
                    str(candidate.parent_place_id)
                    if candidate is not None
                    and candidate.parent_place_id is not None
                    else None
                ),
                candidate_subdivision_code=(
                    candidate.subdivision_code
                    if candidate is not None
                    else None
                ),
                structural_issues=tuple(structural_issues),
            )
        )

    return Admin2DatabaseAuditReport(
        admin1_entries=tuple(admin1_audits),
        country_entries=tuple(
            country_audits[code] for code in country_codes
        ),
        query_batch_size=batch_size,
    )


def run_read_only_admin1_database_audit(
    admin1_records: Iterable[Admin1Record],
    batch_size: int = 500,
    additional_country_codes: Iterable[str] = (),
) -> Admin2DatabaseAuditReport:
    """Run the audit in a dedicated, verified read-only transaction."""

    session = SessionLocal()

    try:
        # This MUST be the first SQL statement in this transaction.
        session.execute(text("SET TRANSACTION READ ONLY"))

        read_only = session.execute(
            text("SHOW transaction_read_only")
        ).scalar_one()

        if str(read_only).lower() != "on":
            raise RuntimeError(
                f"PostgreSQL read-only verification failed: {read_only!r}"
            )

        report = audit_admin1_database_rows(
            session=session,
            admin1_records=admin1_records,
            batch_size=batch_size,
            additional_country_codes=additional_country_codes,
        )

        if session.new or session.dirty or session.deleted:
            raise RuntimeError(
                "Read-only audit unexpectedly changed SQLAlchemy session state."
            )

        return report

    finally:
        # Never commit. End the read-only transaction with rollback.
        session.rollback()
        session.close()