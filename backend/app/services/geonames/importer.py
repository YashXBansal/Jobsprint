"""Database persistence importers for GeoNames datasets."""

from dataclasses import dataclass
import logging
from pathlib import Path
from sqlalchemy import and_, or_, select
from sqlalchemy.orm import Session

from app.models.job import GeographicPlace
from app.services.geonames.exceptions import (
    DistrictInsertionNotAuthorizedError,
    PersistenceConflictError,
)
from app.services.geonames.normalization import normalize_geographic_name
from app.services.geonames.parsers import (
    Admin1Record,
    Admin2Record,
    parse_admin1_divisions,
    parse_admin2_divisions,
    parse_countries,
    parse_populated_places,
)
from app.services.geonames.admin1_fallbacks import (
    ADMIN1_COUNTRY_FALLBACKS,
    FALLBACK_POLICY_SNAPSHOT_ID,
)
from app.services.geonames.populated_place_policy import (
    CITY_IMPORT_FEATURE_CODES,
    DEFERRED_POPULATED_PLACE_FEATURE_CODES,
)

logger = logging.getLogger(__name__)

SPECIAL_REVIEW_ADMIN2_00_REASON = "SPECIAL_REVIEW_ADMIN2_00"
EXCLUDED_ADMIN2_CODES = frozenset({"00"})


def import_countries(session: Session, file_path: Path | str) -> int:
    """Stream and persist country records from countryInfo.txt into GeographicPlace.

    Reconciles records against existing database entries using identity_key and geonames_id.
    Flushes pending changes to the session without committing or rolling back.
    Returns the total number of source records processed.
    """
    processed_count = 0

    with parse_countries(file_path) as records:
        for record in records:
            identity_key = f"country:{record.iso_alpha2}"
            normalized_name = normalize_geographic_name(record.name)

            # Query existing rows matching either identity_key or geonames_id with row-level lock
            stmt = (
                select(GeographicPlace)
                .where(
                    or_(
                        GeographicPlace.identity_key == identity_key,
                        GeographicPlace.geonames_id == record.geoname_id,
                    )
                )
                .with_for_update()
            )
            matches = list(session.execute(stmt).scalars().all())

            # Case 6: Two distinct rows match the two identifiers -> split-brain conflict
            if len(matches) > 1:
                raise PersistenceConflictError(
                    f"Split-brain conflict for country '{record.iso_alpha2}' (geoname_id={record.geoname_id}): "
                    f"matched {len(matches)} distinct rows."
                )

            if len(matches) == 0:
                # Case 1: No identifier match -> insert
                place = GeographicPlace(
                    identity_key=identity_key,
                    geonames_id=record.geoname_id,
                    country_code=record.iso_alpha2,
                    subdivision_code=None,
                    parent_place_id=None,
                    name=record.name,
                    normalized_name=normalized_name,
                    population=record.population,
                    latitude=None,
                    longitude=None,
                    place_type="country",
                    is_curated=False,
                )
                session.add(place)
                session.flush()
                processed_count += 1
                continue

            existing = matches[0]
            id_matches = existing.identity_key == identity_key
            geo_matches = existing.geonames_id == record.geoname_id

            if id_matches and geo_matches:
                # Case 2: Both identifiers match the same row
                pass
            elif id_matches and not geo_matches:
                if existing.geonames_id is None:
                    # Case 3: Identity matches, existing GeoNames ID is NULL -> safely claim
                    pass
                else:
                    # Case 4: Identity matches, existing non-NULL GeoNames ID differs -> abort
                    raise PersistenceConflictError(
                        f"Conflict for identity '{identity_key}': existing geonames_id={existing.geonames_id} "
                        f"differs from incoming geoname_id={record.geoname_id}."
                    )
            elif geo_matches and not id_matches:
                # Case 5: Only GeoNames ID matches but identity differs -> abort (never rekey countries)
                raise PersistenceConflictError(
                    f"Conflict for geonames_id={record.geoname_id}: existing identity '{existing.identity_key}' "
                    f"differs from incoming '{identity_key}'."
                )

            # --- Validation of Existing Country Structural Invariants ---
            if existing.place_type != "country":
                raise PersistenceConflictError(
                    f"Structural invariant violation for incoming ISO2 '{record.iso_alpha2}' (place ID {existing.id}): "
                    f"expected place_type='country', found place_type='{existing.place_type}'."
                )
            if existing.country_code != record.iso_alpha2:
                raise PersistenceConflictError(
                    f"Structural invariant violation for incoming ISO2 '{record.iso_alpha2}' (place ID {existing.id}): "
                    f"expected country_code='{record.iso_alpha2}', found country_code='{existing.country_code}'."
                )
            if existing.parent_place_id is not None:
                raise PersistenceConflictError(
                    f"Structural invariant violation for incoming ISO2 '{record.iso_alpha2}' (place ID {existing.id}): "
                    f"expected parent_place_id=None, found parent_place_id={existing.parent_place_id}."
                )
            if existing.subdivision_code is not None:
                raise PersistenceConflictError(
                    f"Structural invariant violation for incoming ISO2 '{record.iso_alpha2}' (place ID {existing.id}): "
                    f"expected subdivision_code=None, found subdivision_code='{existing.subdivision_code}'."
                )

            # Case 7: Curated row protection (executed after invariant & conflict validation)
            if existing.is_curated:
                processed_count += 1
                continue

            # Synchronize importer-managed fields on existing non-curated country
            existing.name = record.name
            existing.normalized_name = normalized_name
            existing.population = record.population  # Source-authoritative population snapshot policy
            if existing.geonames_id is None:
                existing.geonames_id = record.geoname_id

            session.flush()
            processed_count += 1

    return processed_count

def import_admin1_divisions(session: Session, file_path: Path | str) -> int:
    """Stream and persist Admin1 subdivision records from admin1CodesASCII.txt into GeographicPlace.

    Resolves parent country with .with_for_update(), validates canonical identity and strict structural invariants,
    enforces identity/geonames_id reconciliation, and flushes without committing or rolling back.
    Returns the total number of source records processed.
    """
    processed_count = 0

    with parse_admin1_divisions(file_path) as records:
        for record in records:
            identity_key = f"geoname:{record.geoname_id}"
            normalized_name = normalize_geographic_name(record.name)

            # 1. Resolve parent country UUID using .with_for_update() (require exactly one valid country)
            parent_stmt = (
                select(GeographicPlace)
                .where(
                    GeographicPlace.country_code == record.country_code,
                    GeographicPlace.place_type == "country",
                )
                .with_for_update()
            )
            parent_matches = list(session.execute(parent_stmt).scalars().all())

            if len(parent_matches) == 0:
                raise PersistenceConflictError(
                    f"Missing parent country for subdivision '{record.code}' (country_code='{record.country_code}')."
                )
            if len(parent_matches) > 1:
                raise PersistenceConflictError(
                    f"Ambiguous parent country resolution for subdivision '{record.code}': "
                    f"found {len(parent_matches)} countries matching country_code='{record.country_code}'."
                )

            parent_country = parent_matches[0]
            expected_parent_identity = f"country:{record.country_code}"

            # --- Validation of Parent Country Canonical Identity & Structural Invariants ---
            if parent_country.identity_key != expected_parent_identity:
                raise PersistenceConflictError(
                    f"Parent country canonical identity violation for subdivision '{record.code}' (place ID {parent_country.id}): "
                    f"expected identity_key='{expected_parent_identity}', found identity_key='{parent_country.identity_key}'."
                )
            if parent_country.place_type != "country":
                raise PersistenceConflictError(
                    f"Parent country invariant violation for subdivision '{record.code}' (place ID {parent_country.id}): "
                    f"expected place_type='country', found place_type='{parent_country.place_type}'."
                )
            if parent_country.country_code != record.country_code:
                raise PersistenceConflictError(
                    f"Parent country invariant violation for subdivision '{record.code}' (place ID {parent_country.id}): "
                    f"expected country_code='{record.country_code}', found country_code='{parent_country.country_code}'."
                )
            if parent_country.parent_place_id is not None:
                raise PersistenceConflictError(
                    f"Parent country invariant violation for subdivision '{record.code}' (place ID {parent_country.id}): "
                    f"expected parent_place_id=None, found parent_place_id={parent_country.parent_place_id}."
                )
            if parent_country.subdivision_code is not None:
                raise PersistenceConflictError(
                    f"Parent country invariant violation for subdivision '{record.code}' (place ID {parent_country.id}): "
                    f"expected subdivision_code=None, found subdivision_code='{parent_country.subdivision_code}'."
                )

            # 2. Query existing rows matching identity_key or geonames_id with row-level lock
            stmt = (
                select(GeographicPlace)
                .where(
                    or_(
                        GeographicPlace.identity_key == identity_key,
                        GeographicPlace.geonames_id == record.geoname_id,
                    )
                )
                .with_for_update()
            )
            matches = list(session.execute(stmt).scalars().all())

            # Case 6: Two distinct rows match the two identifiers -> split-brain conflict
            if len(matches) > 1:
                raise PersistenceConflictError(
                    f"Split-brain conflict for subdivision geonames_id={record.geoname_id}: "
                    f"matched {len(matches)} distinct rows."
                )

            if len(matches) == 0:
                # Insert new subdivision
                place = GeographicPlace(
                    identity_key=identity_key,
                    geonames_id=record.geoname_id,
                    country_code=record.country_code,
                    subdivision_code=None,
                    parent_place_id=parent_country.id,
                    name=record.name,
                    normalized_name=normalized_name,
                    population=None,
                    latitude=None,
                    longitude=None,
                    place_type="subdivision",
                    is_curated=False,
                )
                session.add(place)
                session.flush()
                processed_count += 1
                continue

            existing = matches[0]
            id_matches = existing.identity_key == identity_key
            geo_matches = existing.geonames_id == record.geoname_id

            if id_matches and geo_matches:
                pass
            elif id_matches and not geo_matches:
                if existing.geonames_id is None:
                    # Safely claim incoming GeoNames ID when existing is NULL
                    pass
                else:
                    raise PersistenceConflictError(
                        f"Conflict for identity '{identity_key}': existing geonames_id={existing.geonames_id} "
                        f"differs from incoming geoname_id={record.geoname_id}."
                    )
            elif geo_matches and not id_matches:
                raise PersistenceConflictError(
                    f"Conflict for geonames_id={record.geoname_id}: existing identity '{existing.identity_key}' "
                    f"differs from incoming '{identity_key}'."
                )

            # 3. Validate existing subdivision structural invariants
            if existing.place_type != "subdivision":
                raise PersistenceConflictError(
                    f"Structural invariant violation for subdivision geoname_id={record.geoname_id} (place ID {existing.id}): "
                    f"expected place_type='subdivision', found place_type='{existing.place_type}'."
                )
            if existing.country_code != record.country_code:
                raise PersistenceConflictError(
                    f"Structural invariant violation for subdivision geoname_id={record.geoname_id} (place ID {existing.id}): "
                    f"expected country_code='{record.country_code}', found country_code='{existing.country_code}'."
                )
            if existing.parent_place_id != parent_country.id:
                raise PersistenceConflictError(
                    f"Structural invariant violation for subdivision geoname_id={record.geoname_id} (place ID {existing.id}): "
                    f"expected parent_place_id={parent_country.id}, found parent_place_id={existing.parent_place_id}."
                )
            if existing.subdivision_code is not None:
                raise PersistenceConflictError(
                    f"Structural invariant violation for subdivision geoname_id={record.geoname_id} (place ID {existing.id}): "
                    f"expected subdivision_code=None, found subdivision_code='{existing.subdivision_code}'."
                )

            # 4. Curated record protection (after all invariants & conflict checks)
            if existing.is_curated:
                processed_count += 1
                continue

            # 5. Synchronize importer-managed name fields and claim geonames_id if NULL (preserving population/coordinates)
            existing.name = record.name
            existing.normalized_name = normalized_name
            if existing.geonames_id is None:
                existing.geonames_id = record.geoname_id

            session.flush()
            processed_count += 1

    return processed_count

def import_populated_places(
    session: Session,
    archive_path: Path | str,
    admin1_file_path: Path | str,
    batch_size: int = 500,
    snapshot_id: str | None = None,
) -> int:
    """Import GeoNames populated places into GeographicPlace.

    Parent resolution:
    - Empty Admin1 code: parent is the country.
    - Non-empty Admin1 code: resolve the exact country/code pair.
    - Code '00': use its exact subdivision when available; otherwise
      fall back to the country.
    - Unknown non-'00' codes or missing required subdivisions fail.
    - Explicit country fallbacks are allowed only for pairs declared
      in admin1_fallbacks.py.
    - Those fallbacks require the exact matching snapshot_id.
    - Unknown non-zero codes still fail.

    Uses bounded database queries and batch flushes.
    Does not commit or roll back. The caller owns the transaction.
    """
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size <= 0
    ):
        raise ValueError("batch_size must be a positive integer.")

    # ---------------------------------------------------------
    # 1. Build the Admin1 source index.
    # ---------------------------------------------------------
    admin1_geonames_by_key = {}

    with parse_admin1_divisions(admin1_file_path) as admin1_records:
        for record in admin1_records:
            key = (record.country_code, record.admin1_code)
            admin1_geonames_by_key[key] = record.geoname_id

    # ---------------------------------------------------------
    # 2. Load existing country records.
    # ---------------------------------------------------------
    country_rows = session.execute(
        select(GeographicPlace)
        .where(GeographicPlace.place_type == "country")
        .with_for_update()
    ).scalars().all()

    countries_by_code = {}

    for country in country_rows:
        countries_by_code.setdefault(country.country_code, []).append(country)

    # ---------------------------------------------------------
    # 3. Resolve existing Admin1 records in bounded queries.
    # ---------------------------------------------------------
    admin1_matches_by_key = {
        key: []
        for key in admin1_geonames_by_key
    }

    admin1_entries = list(admin1_geonames_by_key.items())

    lookup_batch_size = 500

    for offset in range(0, len(admin1_entries), lookup_batch_size):
        chunk = admin1_entries[
            offset:offset + lookup_batch_size
        ]

        identity_to_key = {
            f"geoname:{geoname_id}": key
            for key, geoname_id in chunk
        }

        geoname_to_key = {
            geoname_id: key
            for key, geoname_id in chunk
        }

        identity_keys = list(identity_to_key.keys())
        geoname_ids = list(geoname_to_key.keys())

        stmt = (
            select(GeographicPlace)
            .where(
                or_(
                    GeographicPlace.identity_key.in_(identity_keys),
                    GeographicPlace.geonames_id.in_(geoname_ids),
                )
            )
            .with_for_update()
        )

        rows = session.execute(stmt).scalars().all()

        for row in rows:
            matched_keys = set()

            identity_key_match = identity_to_key.get(
                row.identity_key
            )
            if identity_key_match is not None:
                matched_keys.add(identity_key_match)

            geoname_id_match = geoname_to_key.get(
                row.geonames_id
            )
            if geoname_id_match is not None:
                matched_keys.add(geoname_id_match)

            for key in matched_keys:
                matches = admin1_matches_by_key[key]

                if row not in matches:
                    matches.append(row)

    # ---------------------------------------------------------
    # 4. Parent resolver with structural validation.
    # ---------------------------------------------------------
    validated_countries = {}
    resolved_parents = {}

    def resolve_parent(record) -> GeographicPlace:
        country_code = record.country_code
        admin1_code = record.admin1_code
        cache_key = (country_code, admin1_code)

        if cache_key in resolved_parents:
            return resolved_parents[cache_key]

        # Resolve the canonical country.
        if country_code not in validated_countries:
            country_matches = countries_by_code.get(country_code, [])

            if not country_matches:
                raise PersistenceConflictError(
                    f"Missing parent country for populated place "
                    f"geoname_id={record.geoname_id} "
                    f"(country_code='{country_code}')."
                )

            if len(country_matches) > 1:
                raise PersistenceConflictError(
                    f"Ambiguous parent country resolution for "
                    f"country_code='{country_code}': "
                    f"found {len(country_matches)} countries."
                )

            country = country_matches[0]

            expected_identity = f"country:{country_code}"

            if country.identity_key != expected_identity:
                raise PersistenceConflictError(
                    f"Parent country canonical identity violation: "
                    f"expected '{expected_identity}', "
                    f"found '{country.identity_key}'."
                )

            if country.country_code != country_code:
                raise PersistenceConflictError(
                    f"Parent country invariant violation: "
                    f"expected country_code='{country_code}', "
                    f"found '{country.country_code}'."
                )

            if country.parent_place_id is not None:
                raise PersistenceConflictError(
                    f"Parent country invariant violation: "
                    f"expected parent_place_id=None, "
                    f"found {country.parent_place_id}."
                )

            if country.subdivision_code is not None:
                raise PersistenceConflictError(
                    f"Parent country invariant violation: "
                    f"expected subdivision_code=None, "
                    f"found '{country.subdivision_code}'."
                )

            validated_countries[country_code] = country

        country = validated_countries[country_code]

        # No Admin1 value: attach directly to country.
        if admin1_code is None:
            resolved_parents[cache_key] = country
            return country

        admin1_key = (country_code, admin1_code)

        # No corresponding source reference.
        if admin1_key not in admin1_geonames_by_key:
            if admin1_code == "00":
                resolved_parents[cache_key] = country
                return country

            fallback_reason = ADMIN1_COUNTRY_FALLBACKS.get(
                admin1_key
            )

            if fallback_reason is not None:
                if snapshot_id != FALLBACK_POLICY_SNAPSHOT_ID:
                    raise PersistenceConflictError(
                        f"Country fallback for Admin1 "
                        f"'{country_code}.{admin1_code}' requires "
                        f"snapshot_id='{FALLBACK_POLICY_SNAPSHOT_ID}', "
                        f"received '{snapshot_id}'."
                    )

                resolved_parents[cache_key] = country
                return country

            raise PersistenceConflictError(
                f"Unknown Admin1 mapping for populated place "
                f"geoname_id={record.geoname_id}: "
                f"'{country_code}.{admin1_code}'."
            )

        admin1_geoname_id = admin1_geonames_by_key[admin1_key]
        expected_identity = f"geoname:{admin1_geoname_id}"

        matches = admin1_matches_by_key[admin1_key]

        if len(matches) > 1:
            raise PersistenceConflictError(
                f"Split-brain conflict for Admin1 parent "
                f"'{country_code}.{admin1_code}' "
                f"(geonames_id={admin1_geoname_id})."
            )

        if not matches:
            if admin1_code == "00":
                resolved_parents[cache_key] = country
                return country

            raise PersistenceConflictError(
                f"Missing parent subdivision for populated place "
                f"geoname_id={record.geoname_id}: "
                f"'{country_code}.{admin1_code}' "
                f"(geonames_id={admin1_geoname_id})."
            )

        subdivision = matches[0]

        # A general "00" feature can resolve to the canonical
        # country itself when its GeoNames ID is the country ID.
        if (
            admin1_code == "00"
            and subdivision.id == country.id
            and subdivision.identity_key == country.identity_key
        ):
            resolved_parents[cache_key] = country
            return country

        if subdivision.identity_key != expected_identity:
            raise PersistenceConflictError(
                f"Admin1 parent identity conflict for "
                f"'{country_code}.{admin1_code}': "
                f"expected '{expected_identity}', "
                f"found '{subdivision.identity_key}'."
            )

        if (
            subdivision.geonames_id is not None
            and subdivision.geonames_id != admin1_geoname_id
        ):
            raise PersistenceConflictError(
                f"Admin1 parent GeoNames ID conflict for "
                f"'{country_code}.{admin1_code}': "
                f"expected {admin1_geoname_id}, "
                f"found {subdivision.geonames_id}."
            )

        if subdivision.place_type != "subdivision":
            raise PersistenceConflictError(
                f"Admin1 parent structural invariant violation: "
                f"expected place_type='subdivision', "
                f"found '{subdivision.place_type}'."
            )

        if subdivision.country_code != country_code:
            raise PersistenceConflictError(
                f"Admin1 parent structural invariant violation: "
                f"expected country_code='{country_code}', "
                f"found '{subdivision.country_code}'."
            )

        if subdivision.parent_place_id != country.id:
            raise PersistenceConflictError(
                f"Admin1 parent structural invariant violation: "
                f"expected parent_place_id={country.id}, "
                f"found {subdivision.parent_place_id}."
            )

        if subdivision.subdivision_code is not None:
            raise PersistenceConflictError(
                f"Admin1 parent structural invariant violation: "
                f"expected subdivision_code=None, "
                f"found '{subdivision.subdivision_code}'."
            )

        resolved_parents[cache_key] = subdivision
        return subdivision

    # ---------------------------------------------------------
    # 5. Persist one bounded batch of populated places.
    # ---------------------------------------------------------
    def persist_batch(batch) -> int:
        if not batch:
            return 0

        identity_keys = [
            f"geoname:{record.geoname_id}"
            for record, _, _ in batch
        ]

        geoname_ids = [
            record.geoname_id
            for record, _, _ in batch
        ]

        stmt = (
            select(GeographicPlace)
            .where(
                or_(
                    GeographicPlace.identity_key.in_(identity_keys),
                    GeographicPlace.geonames_id.in_(geoname_ids),
                )
            )
            .with_for_update()
        )

        existing_rows = session.execute(stmt).scalars().all()

        existing_by_identity = {
            row.identity_key: row
            for row in existing_rows
            if row.identity_key in identity_keys
        }

        existing_by_geoname = {
            row.geonames_id: row
            for row in existing_rows
            if row.geonames_id in geoname_ids
        }

        for record, normalized_name, parent in batch:
            identity_key = f"geoname:{record.geoname_id}"

            identity_match = existing_by_identity.get(identity_key)
            geoname_match = existing_by_geoname.get(record.geoname_id)

            if (
                identity_match is not None
                and geoname_match is not None
                and identity_match is not geoname_match
            ):
                raise PersistenceConflictError(
                    f"Split-brain conflict for populated place "
                    f"geonames_id={record.geoname_id}."
                )

            existing = identity_match or geoname_match

            if existing is None:
                place = GeographicPlace(
                    identity_key=identity_key,
                    geonames_id=record.geoname_id,
                    country_code=record.country_code,
                    subdivision_code=None,
                    parent_place_id=parent.id,
                    name=record.name,
                    normalized_name=normalized_name,
                    population=record.population,
                    latitude=record.latitude,
                    longitude=record.longitude,
                    place_type="city",
                    is_curated=False,
                )

                session.add(place)

                continue

            if existing.identity_key != identity_key:
                raise PersistenceConflictError(
                    f"Conflict for geonames_id={record.geoname_id}: "
                    f"existing identity '{existing.identity_key}' "
                    f"differs from incoming '{identity_key}'."
                )

            if (
                existing.geonames_id is not None
                and existing.geonames_id != record.geoname_id
            ):
                raise PersistenceConflictError(
                    f"Conflict for identity '{identity_key}': "
                    f"existing geonames_id={existing.geonames_id} "
                    f"differs from incoming geoname_id={record.geoname_id}."
                )

            # Validate structural invariants before curated protection.
            if existing.place_type != "city":
                raise PersistenceConflictError(
                    f"Structural invariant violation for populated place "
                    f"geonames_id={record.geoname_id}: "
                    f"expected place_type='city', "
                    f"found '{existing.place_type}'."
                )

            if existing.country_code != record.country_code:
                raise PersistenceConflictError(
                    f"Structural invariant violation for populated place "
                    f"geonames_id={record.geoname_id}: "
                    f"expected country_code='{record.country_code}', "
                    f"found '{existing.country_code}'."
                )

            if existing.parent_place_id != parent.id:
                raise PersistenceConflictError(
                    f"Structural invariant violation for populated place "
                    f"geonames_id={record.geoname_id}: "
                    f"expected parent_place_id={parent.id}, "
                    f"found {existing.parent_place_id}."
                )

            if existing.subdivision_code is not None:
                raise PersistenceConflictError(
                    f"Structural invariant violation for populated place "
                    f"geonames_id={record.geoname_id}: "
                    f"expected subdivision_code=None, "
                    f"found '{existing.subdivision_code}'."
                )

            # Curated rows remain source-independent.
            if existing.is_curated:
                continue

            existing.name = record.name
            existing.normalized_name = normalized_name
            existing.population = record.population
            existing.latitude = record.latitude
            existing.longitude = record.longitude

            if existing.geonames_id is None:
                existing.geonames_id = record.geoname_id

        # Flush once per batch, never commit or rollback here.
        session.flush()

        return len(batch)

    # ---------------------------------------------------------
    # 6. Stream and import populated places.
    # ---------------------------------------------------------
    processed_count = 0
    batch = []

    with parse_populated_places(archive_path) as records:
        for record in records:
            feature_code = record.feature_code

            if feature_code in DEFERRED_POPULATED_PLACE_FEATURE_CODES:
                continue

            if feature_code not in CITY_IMPORT_FEATURE_CODES:
                raise PersistenceConflictError(
                    f"No import policy defined for GeoNames feature code "
                    f"'{feature_code}' (geoname_id={record.geoname_id})."
                )

            normalized_name = normalize_geographic_name(record.name)
            parent = resolve_parent(record)

            batch.append(
                (record, normalized_name, parent)
            )

            if len(batch) >= batch_size:
                processed_count += persist_batch(batch)
                batch.clear()

        if batch:
            processed_count += persist_batch(batch)

    return processed_count


@dataclass(frozen=True)
class Admin2ExcludedRecord:
    """Audit record for an Admin2 source row requiring special review."""

    code: str
    country_code: str
    admin1_code: str
    admin2_code: str
    name: str
    ascii_name: str
    geoname_id: int
    reason: str


@dataclass(frozen=True)
class Admin2ImportReport:
    """Read-only report of prospective non-00 records and special-review exclusions."""

    total_source_records: int
    prospective_non00_records: int
    processed_districts: int
    excluded_records: tuple[Admin2ExcludedRecord, ...]
    authorization_granted: bool
    report_only: bool

    @property
    def excluded_count(self) -> int:
        return len(self.excluded_records)


def classify_admin2_classification(record: Admin2Record) -> str:
    """Classify Admin2 '00' for special review and all others as prospective only."""
    if record.admin2_code in EXCLUDED_ADMIN2_CODES:
        return SPECIAL_REVIEW_ADMIN2_00_REASON
    return "PROSPECTIVE_NON00_REQUIRES_REVIEW"


def _require_strict_bool(value: object, name: str) -> bool:
    """Reject truthy non-bool values so authorization flags fail closed."""
    if not isinstance(value, bool):
        raise TypeError(
            f"Invalid {name}={value!r}: expected a strict bool (True or False)."
        )
    return value


def _validate_admin2_parent_country(
    country: GeographicPlace,
    country_code: str,
    admin2_code: str,
) -> None:
    expected_identity = f"country:{country_code}"
    if country.identity_key != expected_identity:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent country identity mismatch: "
            f"expected '{expected_identity}', got '{country.identity_key}'."
        )
    if country.place_type != "country":
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent country type invalid: "
            f"expected 'country', got '{country.place_type}'."
        )
    if country.country_code != country_code:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent country_code mismatch: "
            f"expected '{country_code}', got '{country.country_code}'."
        )
    if country.parent_place_id is not None:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent country must have parent_place_id=None, "
            f"got {country.parent_place_id}."
        )
    if country.subdivision_code is not None:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent country must have subdivision_code=None, "
            f"got '{country.subdivision_code}'."
        )


def _validate_admin2_parent_admin1(
    subdivision: GeographicPlace,
    expected_record: Admin1Record,
    parent_country: GeographicPlace,
    admin2_code: str,
) -> None:
    expected_identity = f"geoname:{expected_record.geoname_id}"
    if subdivision.identity_key != expected_identity:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent Admin1 identity mismatch: "
            f"expected '{expected_identity}', got '{subdivision.identity_key}'."
        )
    if subdivision.geonames_id != expected_record.geoname_id:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent Admin1 geonames_id mismatch: "
            f"expected {expected_record.geoname_id}, got {subdivision.geonames_id}."
        )
    if subdivision.place_type != "subdivision":
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent Admin1 type invalid: "
            f"expected 'subdivision', got '{subdivision.place_type}'."
        )
    if subdivision.country_code != expected_record.country_code:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent Admin1 country_code mismatch: "
            f"expected '{expected_record.country_code}', got '{subdivision.country_code}'."
        )
    if subdivision.parent_place_id != parent_country.id:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent Admin1 parent_place_id mismatch: "
            f"expected {parent_country.id}, got {subdivision.parent_place_id}."
        )
    if subdivision.subdivision_code is not None:
        raise PersistenceConflictError(
            f"Admin2 '{admin2_code}' parent Admin1 subdivision_code must be None, "
            f"got '{subdivision.subdivision_code}'."
        )


def _validate_existing_place_invariants_readonly(
    existing: GeographicPlace,
    record: Admin2Record,
    expected_parent_id: object,
) -> None:
    """Validate a matching row without changing it or its parent relationship."""
    if existing.place_type != "district":
        raise PersistenceConflictError(
            f"Existing place for geoname_id={record.geoname_id} structural violation: "
            f"expected place_type='district', got '{existing.place_type}'."
        )
    if existing.country_code != record.country_code:
        raise PersistenceConflictError(
            f"Existing place for geoname_id={record.geoname_id} structural violation: "
            f"expected country_code='{record.country_code}', got '{existing.country_code}'."
        )
    if existing.parent_place_id != expected_parent_id:
        raise PersistenceConflictError(
            f"Existing place for geoname_id={record.geoname_id} structural violation: "
            f"expected parent_place_id={expected_parent_id}, got {existing.parent_place_id}."
        )
    if existing.subdivision_code is not None:
        raise PersistenceConflictError(
            f"Existing place for geoname_id={record.geoname_id} structural violation: "
            f"expected subdivision_code=None, got '{existing.subdivision_code}'."
        )


def _group_unique_rows_by_key(
    rows: list[GeographicPlace],
) -> tuple[dict[str, list[GeographicPlace]], dict[int, list[GeographicPlace]]]:
    """Group queried rows without overwriting duplicate identity or GeoNames matches."""
    rows_by_identity: dict[str, list[GeographicPlace]] = {}
    rows_by_geo_id: dict[int, list[GeographicPlace]] = {}

    for row in rows:
        if row.identity_key is not None:
            bucket = rows_by_identity.setdefault(row.identity_key, [])
            if all(existing is not row for existing in bucket):
                bucket.append(row)
        if row.geonames_id is not None:
            geo_bucket = rows_by_geo_id.setdefault(row.geonames_id, [])
            if all(existing is not row for existing in geo_bucket):
                geo_bucket.append(row)

    return rows_by_identity, rows_by_geo_id


def _resolve_admin1_parent_map_readonly(
    session: Session,
    required_parent_keys: set[tuple[str, str]],
    admin1_source_by_key: dict[tuple[str, str], Admin1Record],
    batch_size: int,
) -> dict[tuple[str, str], GeographicPlace]:
    """Resolve and validate country/Admin1 parents using read-only, no-autoflush queries."""
    expected_records: dict[tuple[str, str], Admin1Record] = {}
    required_country_codes: set[str] = set()
    for key in required_parent_keys:
        src_rec = admin1_source_by_key.get(key)
        if src_rec is None:
            raise PersistenceConflictError(
                f"Missing Admin1 source record for parent key {key[0]}.{key[1]}."
            )
        expected_records[key] = src_rec
        required_country_codes.add(key[0])

    countries_by_code: dict[str, GeographicPlace] = {}
    resolved_parents: dict[tuple[str, str], GeographicPlace] = {}

    # no_autoflush is deliberate: even pending caller-owned ORM changes must not
    # be flushed as a side effect of this report-only inspection.
    with session.no_autoflush:
        sorted_country_codes = sorted(required_country_codes)
        for idx in range(0, len(sorted_country_codes), batch_size):
            code_chunk = sorted_country_codes[idx : idx + batch_size]
            expected_country_keys = [f"country:{cc}" for cc in code_chunk]
            country_stmt = select(GeographicPlace).where(
                or_(
                    GeographicPlace.identity_key.in_(expected_country_keys),
                    and_(
                        GeographicPlace.country_code.in_(code_chunk),
                        GeographicPlace.place_type == "country",
                    ),
                )
            )
            country_rows = list(session.execute(country_stmt).scalars().all())

            for country_code in code_chunk:
                expected_country_key = f"country:{country_code}"
                identity_rows = [
                    row for row in country_rows
                    if row.identity_key == expected_country_key
                ]
                country_code_rows = [
                    row for row in country_rows
                    if row.country_code == country_code and row.place_type == "country"
                ]

                if len(identity_rows) > 1 or len(country_code_rows) > 1:
                    raise PersistenceConflictError(
                        f"Ambiguous parent country rows for country_code='{country_code}'."
                    )
                if not identity_rows or not country_code_rows:
                    raise PersistenceConflictError(
                        f"Missing or incomplete parent country resolution for country_code='{country_code}'."
                    )
                if identity_rows[0] is not country_code_rows[0]:
                    raise PersistenceConflictError(
                        f"Split-brain parent country conflict for country_code='{country_code}': "
                        f"identity row {identity_rows[0].id} != country row {country_code_rows[0].id}."
                    )

                country_row = identity_rows[0]
                _validate_admin2_parent_country(country_row, country_code, f"{country_code}.*")
                countries_by_code[country_code] = country_row

        sorted_keys = sorted(required_parent_keys)
        for idx in range(0, len(sorted_keys), batch_size):
            key_chunk = sorted_keys[idx : idx + batch_size]
            chunk_records = [expected_records[key] for key in key_chunk]
            chunk_identities = [f"geoname:{record.geoname_id}" for record in chunk_records]
            chunk_geo_ids = [record.geoname_id for record in chunk_records]

            admin1_stmt = select(GeographicPlace).where(
                or_(
                    GeographicPlace.identity_key.in_(chunk_identities),
                    GeographicPlace.geonames_id.in_(chunk_geo_ids),
                )
            )
            admin1_rows = list(session.execute(admin1_stmt).scalars().all())
            rows_by_identity, rows_by_geo_id = _group_unique_rows_by_key(admin1_rows)

            for key in key_chunk:
                source_record = expected_records[key]
                expected_identity = f"geoname:{source_record.geoname_id}"
                identity_matches = rows_by_identity.get(expected_identity, [])
                geo_matches = rows_by_geo_id.get(source_record.geoname_id, [])

                if len(identity_matches) > 1:
                    raise PersistenceConflictError(
                        f"Duplicate Admin1 DB rows matching identity_key='{expected_identity}' "
                        f"for {key[0]}.{key[1]} (count={len(identity_matches)})."
                    )
                if len(geo_matches) > 1:
                    raise PersistenceConflictError(
                        f"Duplicate Admin1 DB rows matching geonames_id={source_record.geoname_id} "
                        f"for {key[0]}.{key[1]} (count={len(geo_matches)})."
                    )

                row_by_identity = identity_matches[0] if identity_matches else None
                row_by_geo_id = geo_matches[0] if geo_matches else None

                if (
                    row_by_identity is not None
                    and row_by_geo_id is not None
                    and row_by_identity is not row_by_geo_id
                ):
                    raise PersistenceConflictError(
                        f"Split-brain Admin1 DB parent conflict for {key[0]}.{key[1]} "
                        f"(geonames_id={source_record.geoname_id})."
                    )

                if row_by_geo_id is not None and row_by_geo_id.identity_key != expected_identity:
                    raise PersistenceConflictError(
                        f"Admin1 DB parent identity conflict for {key[0]}.{key[1]}: "
                        f"expected '{expected_identity}', got '{row_by_geo_id.identity_key}'."
                    )

                if row_by_identity is None or row_by_geo_id is None:
                    raise PersistenceConflictError(
                        f"Missing Admin1 DB parent for {key[0]}.{key[1]} "
                        f"(expected identity='{expected_identity}', geonames_id={source_record.geoname_id})."
                    )
                if row_by_geo_id.geonames_id != source_record.geoname_id:
                    raise PersistenceConflictError(
                        f"Admin1 DB parent geonames_id mismatch for {key[0]}.{key[1]}."
                    )

                parent_country = countries_by_code[key[0]]
                _validate_admin2_parent_admin1(
                    row_by_geo_id,
                    source_record,
                    parent_country,
                    f"{key[0]}.{key[1]}.*",
                )
                resolved_parents[key] = row_by_geo_id

    return resolved_parents


def _inspect_admin2_batch_readonly(
    session: Session,
    batch_items: list[tuple[Admin2Record, str, GeographicPlace]],
) -> None:
    """Validate prospective Admin2 matches without writes or implicit autoflush."""
    if not batch_items:
        return

    batch_identities = [f"geoname:{record.geoname_id}" for record, _, _ in batch_items]
    batch_geo_ids = [record.geoname_id for record, _, _ in batch_items]

    with session.no_autoflush:
        existing_stmt = select(GeographicPlace).where(
            or_(
                GeographicPlace.identity_key.in_(batch_identities),
                GeographicPlace.geonames_id.in_(batch_geo_ids),
            )
        )
        existing_rows = list(session.execute(existing_stmt).scalars().all())

    rows_by_identity, rows_by_geonames_id = _group_unique_rows_by_key(existing_rows)

    for record, _, parent_admin1 in batch_items:
        expected_identity = f"geoname:{record.geoname_id}"
        identity_matches = rows_by_identity.get(expected_identity, [])
        geo_matches = rows_by_geonames_id.get(record.geoname_id, [])

        if len(identity_matches) > 1:
            raise PersistenceConflictError(
                f"Duplicate DB rows matching identity_key='{expected_identity}' "
                f"for prospective Admin2 geoname_id={record.geoname_id} (count={len(identity_matches)})."
            )
        if len(geo_matches) > 1:
            raise PersistenceConflictError(
                f"Duplicate DB rows matching geonames_id={record.geoname_id} "
                f"for prospective Admin2 (count={len(geo_matches)})."
            )

        match_by_identity = identity_matches[0] if identity_matches else None
        match_by_geo_id = geo_matches[0] if geo_matches else None

        if (
            match_by_identity is not None
            and match_by_geo_id is not None
            and match_by_identity is not match_by_geo_id
        ):
            raise PersistenceConflictError(
                f"Split-brain conflict for prospective Admin2 geoname_id={record.geoname_id} "
                f"(identity '{expected_identity}' -> {match_by_identity.id}, "
                f"geonames_id -> {match_by_geo_id.id})."
            )

        if (
            match_by_geo_id is not None
            and match_by_geo_id.identity_key != expected_identity
        ):
            raise PersistenceConflictError(
                f"Identity conflict for prospective Admin2 geoname_id={record.geoname_id}: "
                f"existing identity_key='{match_by_geo_id.identity_key}' != '{expected_identity}'."
            )

        if match_by_identity is None and match_by_geo_id is None:
            continue

        existing = match_by_identity if match_by_identity is not None else match_by_geo_id
        assert existing is not None

        if (
            match_by_identity is not None
            and existing.geonames_id is not None
            and existing.geonames_id != record.geoname_id
        ):
            raise PersistenceConflictError(
                f"GeoNames ID conflict for identity '{expected_identity}': "
                f"existing geonames_id={existing.geonames_id} != {record.geoname_id}."
            )

        _validate_existing_place_invariants_readonly(existing, record, parent_admin1.id)


def import_admin2_divisions_with_report(
    session: Session,
    file_path: Path | str,
    admin1_file_path: Path | str,
    batch_size: int = 500,
    *,
    report_only: bool = True,
) -> Admin2ImportReport:
    """Inspect Admin2 records in strictly read-only mode; never authorize districts.

    ``report_only`` is validated first. False immediately raises the authorization
    exception before batch-size validation, file access, or database access. For
    report-only inspection, every ORM read is protected by ``session.no_autoflush``.
    No rows are added, updated, deleted, flushed, committed, rolled back, or re-parented.
    """
    strict_report_only = _require_strict_bool(report_only, "report_only")
    if not strict_report_only:
        raise DistrictInsertionNotAuthorizedError(
            "Admin2 automatic district insertion and city re-parenting are prohibited; "
            "report_only=False is not permitted."
        )

    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError(
            f"Invalid batch_size={batch_size}: must be a positive integer."
        )

    admin1_source_by_key: dict[tuple[str, str], Admin1Record] = {}
    with parse_admin1_divisions(admin1_file_path) as admin1_records:
        for admin1_record in admin1_records:
            parent_key = (admin1_record.country_code, admin1_record.admin1_code)
            if parent_key in admin1_source_by_key:
                raise PersistenceConflictError(
                    f"Duplicate Admin1 source record for key {parent_key[0]}.{parent_key[1]}."
                )
            admin1_source_by_key[parent_key] = admin1_record

    required_parent_keys: set[tuple[str, str]] = set()
    seen_admin2_codes: set[str] = set()
    seen_admin2_geoname_ids: set[int] = set()
    excluded_records: list[Admin2ExcludedRecord] = []
    total_source_records = 0
    prospective_non00_records = 0

    with parse_admin2_divisions(file_path) as records:
        for record in records:
            total_source_records += 1

            if record.code in seen_admin2_codes:
                raise PersistenceConflictError(
                    f"Duplicate Admin2 source code '{record.code}' in source stream."
                )
            seen_admin2_codes.add(record.code)

            if record.geoname_id in seen_admin2_geoname_ids:
                raise PersistenceConflictError(
                    f"Duplicate Admin2 source geoname_id={record.geoname_id} in source stream."
                )
            seen_admin2_geoname_ids.add(record.geoname_id)

            parent_key = (record.country_code, record.admin1_code)
            if parent_key not in admin1_source_by_key:
                raise PersistenceConflictError(
                    f"Admin2 record '{record.code}' (geoname_id={record.geoname_id}) "
                    f"references missing Admin1 source parent '{parent_key[0]}.{parent_key[1]}'."
                )

            classification = classify_admin2_classification(record)
            if classification == SPECIAL_REVIEW_ADMIN2_00_REASON:
                excluded_record = Admin2ExcludedRecord(
                    code=record.code,
                    country_code=record.country_code,
                    admin1_code=record.admin1_code,
                    admin2_code=record.admin2_code,
                    name=record.name,
                    ascii_name=record.ascii_name,
                    geoname_id=record.geoname_id,
                    reason=SPECIAL_REVIEW_ADMIN2_00_REASON,
                )
                excluded_records.append(excluded_record)
                logger.warning(
                    "Admin2 record requires special review (not automatically imported): "
                    "code=%s geoname_id=%s name=%r ascii_name=%r reason=%s",
                    excluded_record.code,
                    excluded_record.geoname_id,
                    excluded_record.name,
                    excluded_record.ascii_name,
                    excluded_record.reason,
                )
                continue

            prospective_non00_records += 1
            required_parent_keys.add(parent_key)

    resolved_admin1_parents = _resolve_admin1_parent_map_readonly(
        session=session,
        required_parent_keys=required_parent_keys,
        admin1_source_by_key=admin1_source_by_key,
        batch_size=batch_size,
    )

    pending_batch: list[tuple[Admin2Record, str, GeographicPlace]] = []
    with parse_admin2_divisions(file_path) as records:
        for record in records:
            if classify_admin2_classification(record) == SPECIAL_REVIEW_ADMIN2_00_REASON:
                continue

            normalized_name = normalize_geographic_name(record.name)
            parent_key = (record.country_code, record.admin1_code)
            parent_admin1 = resolved_admin1_parents.get(parent_key)
            if parent_admin1 is None:
                raise PersistenceConflictError(
                    f"Admin2 record '{record.code}' (geoname_id={record.geoname_id}) "
                    f"missing resolved Admin1 parent for key '{parent_key[0]}.{parent_key[1]}'."
                )

            pending_batch.append((record, normalized_name, parent_admin1))
            if len(pending_batch) >= batch_size:
                _inspect_admin2_batch_readonly(session, pending_batch)
                pending_batch.clear()

        if pending_batch:
            _inspect_admin2_batch_readonly(session, pending_batch)

    return Admin2ImportReport(
        total_source_records=total_source_records,
        prospective_non00_records=prospective_non00_records,
        processed_districts=0,
        excluded_records=tuple(excluded_records),
        authorization_granted=False,
        report_only=True,
    )


def import_admin2_divisions(
    session: Session,
    file_path: Path | str,
    admin1_file_path: Path | str,
    batch_size: int = 500,
) -> int:
    """Unconditionally reject persistence of Admin2 districts and city re-parenting."""
    raise DistrictInsertionNotAuthorizedError(
        "Automatic Admin2 district insertion and city re-parenting are prohibited; "
        "import_admin2_divisions() cannot persist districts."
    )

