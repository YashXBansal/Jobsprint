"""Database persistence importers for GeoNames datasets."""

from pathlib import Path
from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.models.job import GeographicPlace
from app.services.geonames.exceptions import PersistenceConflictError
from app.services.geonames.normalization import normalize_geographic_name
from app.services.geonames.parsers import (
    parse_admin1_divisions,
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
