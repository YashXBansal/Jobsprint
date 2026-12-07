"""Database persistence importers for GeoNames datasets."""

from pathlib import Path
from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.models.job import GeographicPlace
from app.services.geonames.exceptions import PersistenceConflictError
from app.services.geonames.normalization import normalize_geographic_name
from app.services.geonames.parsers import (parse_admin1_divisions, parse_countries)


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