"""Database persistence importers for GeoNames datasets."""

from pathlib import Path
from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.models.job import GeographicPlace
from app.services.geonames.exceptions import PersistenceConflictError
from app.services.geonames.normalization import normalize_geographic_name
from app.services.geonames.parsers import parse_countries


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