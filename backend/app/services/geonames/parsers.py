"""Memory-efficient streaming parsers for GeoNames country and administrative subdivision datasets."""

import math
import re
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional, Tuple
from datetime import date
from decimal import Decimal, InvalidOperation

from app.services.geonames.exceptions import MalformedDatasetError
from app.services.geonames.readers import stream_tsv, stream_zip_tsv


@dataclass(frozen=True)
class CountryRecord:
    iso_alpha2: str
    iso_alpha3: str
    iso_numeric: str | None
    fips_code: str | None
    name: str
    capital: str | None
    area_sq_km: float | None
    population: int | None
    continent: str | None
    tld: str | None
    currency_code: str | None
    currency_name: str | None
    phone: str | None
    postal_code_format: str | None
    postal_code_regex: str | None
    languages: tuple[str, ...]
    geoname_id: int
    neighbours: tuple[str, ...]
    equivalent_fips_code: str | None


@dataclass(frozen=True)
class Admin1Record:
    code: str
    country_code: str
    admin1_code: str
    name: str
    ascii_name: str
    geoname_id: int

@dataclass(frozen=True)
class Admin2Record:
    code: str
    country_code: str
    admin1_code: str
    admin2_code: str
    name: str
    ascii_name: str
    geoname_id: int

def _parse_comma_list(val: str) -> tuple[str, ...]:
    if not val or not val.strip():
        return ()
    tokens = [t.strip() for t in val.split(",")]
    return tuple(t for t in tokens if t)


def _parse_optional_str(val: str) -> str | None:
    if not val or not val.strip():
        return None
    return val.strip()


@contextmanager
def parse_countries(
    file_path: Path | str,
) -> Iterator[Iterator[CountryRecord]]:
    """Context-managed streaming parser for countryInfo.txt.

    Yields an iterator of CountryRecord objects with guaranteed deterministic resource cleanup
    and robust setup-time and BaseException protection.
    """
    source_label = str(file_path)
    cm = stream_tsv(file_path, expected_cols=19, skip_comments=True, skip_blanks=True)
    entered = False
    caller_exception = False

    try:
        rows_iter = cm.__enter__()
        entered = True

        seen_iso2 = set()
        seen_iso3 = set()
        seen_geoname_ids = set()

        def _generator():
            for line_num, fields in rows_iter:
                # 1. ISO (alpha-2)
                iso = fields[0].strip()
                if not re.match(r"^[A-Z]{2}$", iso):
                    raise MalformedDatasetError(
                        f"Invalid ISO alpha-2 country code '{iso}' in '{source_label}' at line {line_num}"
                    )
                if iso in seen_iso2:
                    raise MalformedDatasetError(
                        f"Duplicate ISO alpha-2 country code '{iso}' in '{source_label}' at line {line_num}"
                    )
                seen_iso2.add(iso)

                # 2. ISO3 (alpha-3)
                iso3 = fields[1].strip()
                if not re.match(r"^[A-Z]{3}$", iso3):
                    raise MalformedDatasetError(
                        f"Invalid ISO alpha-3 country code '{iso3}' in '{source_label}' at line {line_num}"
                    )
                if iso3 in seen_iso3:
                    raise MalformedDatasetError(
                        f"Duplicate ISO alpha-3 country code '{iso3}' in '{source_label}' at line {line_num}"
                    )
                seen_iso3.add(iso3)

                # 3. ISO-Numeric
                iso_num_raw = fields[2].strip()
                iso_numeric = None
                if iso_num_raw:
                    if not iso_num_raw.isdigit():
                        raise MalformedDatasetError(
                            f"Invalid ISO-Numeric value '{iso_num_raw}' in '{source_label}' at line {line_num}"
                        )
                    iso_numeric = iso_num_raw

                # 4. fips
                fips_code = _parse_optional_str(fields[3])

                # 5. Country (name)
                name = fields[4].strip()
                if not name:
                    raise MalformedDatasetError(
                        f"Missing country name in '{source_label}' at line {line_num}"
                    )

                # 6. Capital
                capital = _parse_optional_str(fields[5])

                # 7. Area(in sq km)
                area_raw = fields[6].strip()
                area_sq_km = None
                if area_raw:
                    try:
                        area_sq_km = float(area_raw)
                        if not math.isfinite(area_sq_km) or area_sq_km < 0:
                            raise ValueError
                    except ValueError:
                        raise MalformedDatasetError(
                            f"Invalid area value '{area_raw}' in '{source_label}' at line {line_num}"
                        )

                # 8. Population
                pop_raw = fields[7].strip()
                population = None
                if pop_raw:
                    try:
                        population = int(pop_raw)
                        if population < 0:
                            raise ValueError
                    except ValueError:
                        raise MalformedDatasetError(
                            f"Invalid population value '{pop_raw}' in '{source_label}' at line {line_num}"
                        )

                # 9. Continent
                continent = _parse_optional_str(fields[8])

                # 10. tld
                tld = _parse_optional_str(fields[9])

                # 11. Currency
                currency_code = _parse_optional_str(fields[10])

                # 12. CurrencyName
                currency_name = _parse_optional_str(fields[11])

                # 13. Phone
                phone = _parse_optional_str(fields[12])

                # 14. Postal Code Format
                postal_code_format = _parse_optional_str(fields[13])

                # 15. Postal Code Regex
                postal_code_regex = _parse_optional_str(fields[14])

                # 16. Languages
                languages = _parse_comma_list(fields[15])

                # 17. geonameid
                geoname_id_raw = fields[16].strip()
                try:
                    geoname_id = int(geoname_id_raw)
                    if geoname_id <= 0:
                        raise ValueError
                except ValueError:
                    raise MalformedDatasetError(
                        f"Invalid geonameid '{geoname_id_raw}' in '{source_label}' at line {line_num}"
                    )
                if geoname_id in seen_geoname_ids:
                    raise MalformedDatasetError(
                        f"Duplicate geonameid '{geoname_id}' in '{source_label}' at line {line_num}"
                    )
                seen_geoname_ids.add(geoname_id)

                # 18. neighbours
                neighbours = _parse_comma_list(fields[17])

                # 19. EquivalentFipsCode
                equivalent_fips_code = _parse_optional_str(fields[18])

                yield CountryRecord(
                    iso_alpha2=iso,
                    iso_alpha3=iso3,
                    iso_numeric=iso_numeric,
                    fips_code=fips_code,
                    name=name,
                    capital=capital,
                    area_sq_km=area_sq_km,
                    population=population,
                    continent=continent,
                    tld=tld,
                    currency_code=currency_code,
                    currency_name=currency_name,
                    phone=phone,
                    postal_code_format=postal_code_format,
                    postal_code_regex=postal_code_regex,
                    languages=languages,
                    geoname_id=geoname_id,
                    neighbours=neighbours,
                    equivalent_fips_code=equivalent_fips_code,
                )

        yield _generator()
    except BaseException:
        caller_exception = True
        raise
    finally:
        if entered:
            try:
                cm.__exit__(None, None, None)
            except BaseException:
                if not caller_exception:
                    raise


@contextmanager
def parse_admin1_divisions(
    file_path: Path | str,
    valid_country_codes: Iterable[str] | None = None,
) -> Iterator[Iterator[Admin1Record]]:
    """Context-managed streaming parser for admin1CodesASCII.txt.

    Validates parent country codes against valid_country_codes if provided.
    Yields an iterator of Admin1Record objects with guaranteed deterministic resource cleanup
    and robust setup-time and BaseException protection.
    """
    source_label = str(file_path)
    valid_countries_set = None
    if valid_country_codes is not None:
        valid_countries_set = {c.strip() for c in valid_country_codes if c and c.strip()}

    cm = stream_tsv(file_path, expected_cols=4, skip_comments=True, skip_blanks=True)
    entered = False
    caller_exception = False

    try:
        rows_iter = cm.__enter__()
        entered = True

        seen_codes = set()
        seen_geoname_ids = set()

        def _generator():
            for line_num, fields in rows_iter:
                # 1. code (compound code like US.NY)
                code = fields[0].strip()
                if not code or "." not in code:
                    raise MalformedDatasetError(
                        f"Invalid compound admin1 code '{code}' in '{source_label}' at line {line_num}"
                    )
                parts = code.split(".", 1)
                country_code = parts[0]
                admin1_code = parts[1]

                if not re.match(r"^[A-Z]{2}$", country_code):
                    raise MalformedDatasetError(
                        f"Invalid country component '{country_code}' in compound code '{code}' in '{source_label}' at line {line_num}"
                    )
                if not admin1_code or any(c.isspace() for c in admin1_code):
                    raise MalformedDatasetError(
                        f"Empty or whitespace subdivision component in compound code '{code}' in '{source_label}' at line {line_num}"
                    )

                if code in seen_codes:
                    raise MalformedDatasetError(
                        f"Duplicate admin1 compound code '{code}' in '{source_label}' at line {line_num}"
                    )
                seen_codes.add(code)

                # Validate against valid_country_codes if provided
                if valid_countries_set is not None:
                    if country_code not in valid_countries_set:
                        raise MalformedDatasetError(
                            f"Unknown parent country code '{country_code}' for admin1 code '{code}' in '{source_label}' at line {line_num}"
                        )

                # 2. name
                name = fields[1].strip()
                if not name:
                    raise MalformedDatasetError(
                        f"Missing admin1 name in '{source_label}' at line {line_num}"
                    )

                # 3. asciiname
                ascii_name = fields[2].strip()
                if not ascii_name:
                    raise MalformedDatasetError(
                        f"Missing admin1 ascii_name in '{source_label}' at line {line_num}"
                    )

                # 4. geonameid
                geoname_id_raw = fields[3].strip()
                try:
                    geoname_id = int(geoname_id_raw)
                    if geoname_id <= 0:
                        raise ValueError
                except ValueError:
                    raise MalformedDatasetError(
                        f"Invalid geonameid '{geoname_id_raw}' in '{source_label}' at line {line_num}"
                    )
                if geoname_id in seen_geoname_ids:
                    raise MalformedDatasetError(
                        f"Duplicate geonameid '{geoname_id}' in '{source_label}' at line {line_num}"
                    )
                seen_geoname_ids.add(geoname_id)

                yield Admin1Record(
                    code=code,
                    country_code=country_code,
                    admin1_code=admin1_code,
                    name=name,
                    ascii_name=ascii_name,
                    geoname_id=geoname_id,
                )

        yield _generator()
    except BaseException:
        caller_exception = True
        raise
    finally:
        if entered:
            try:
                cm.__exit__(None, None, None)
            except BaseException:
                if not caller_exception:
                    raise

@contextmanager
def parse_admin2_divisions(
    file_path: Path | str,
) -> Iterator[Iterator[Admin2Record]]:
    """Context-managed streaming parser for admin2Codes.txt.

    Validates the three-part compound code, names, and GeoNames ID.
    Preserves Admin1 and Admin2 code components exactly as strings.
    Parent resolution is intentionally deferred to the audit layer.
    """
    source_label = str(file_path)
    cm = stream_tsv(file_path, expected_cols=4, skip_comments=True, skip_blanks=True)
    entered = False
    caller_exception = False

    try:
        rows_iter = cm.__enter__()
        entered = True

        seen_codes = set()
        seen_geoname_ids = set()

        def _generator():
            for line_num, fields in rows_iter:
                # 1. Compound code: CC.ADMIN1.ADMIN2
                code = fields[0].strip()
                parts = code.split(".")

                if len(parts) != 3 or any(not part for part in parts):
                    raise MalformedDatasetError(
                        f"Invalid compound admin2 code '{code}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                country_code, admin1_code, admin2_code = parts

                if not re.fullmatch(r"[A-Z]{2}", country_code):
                    raise MalformedDatasetError(
                        f"Invalid country component '{country_code}' "
                        f"in compound code '{code}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                if any(c.isspace() for c in admin1_code):
                    raise MalformedDatasetError(
                        f"Invalid admin1 component '{admin1_code}' "
                        f"in compound code '{code}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                if any(c.isspace() for c in admin2_code):
                    raise MalformedDatasetError(
                        f"Invalid admin2 component '{admin2_code}' "
                        f"in compound code '{code}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                if code in seen_codes:
                    raise MalformedDatasetError(
                        f"Duplicate admin2 compound code '{code}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                seen_codes.add(code)

                # 2. Name
                name = fields[1].strip()
                if not name:
                    raise MalformedDatasetError(
                        f"Missing admin2 name in '{source_label}' at line {line_num}"
                    )

                # 3. ASCII name
                ascii_name = fields[2].strip()
                if not ascii_name:
                    raise MalformedDatasetError(
                        f"Missing admin2 ascii_name in '{source_label}' "
                        f"at line {line_num}"
                    )

                # 4. GeoNames ID: positive ASCII decimal integer
                geoname_id_raw = fields[3].strip()

                if not re.fullmatch(r"[0-9]+", geoname_id_raw):
                    raise MalformedDatasetError(
                        f"Invalid geonameid '{geoname_id_raw}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                geoname_id = int(geoname_id_raw)

                if geoname_id <= 0:
                    raise MalformedDatasetError(
                        f"Invalid geonameid '{geoname_id_raw}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                if geoname_id in seen_geoname_ids:
                    raise MalformedDatasetError(
                        f"Duplicate geonameid '{geoname_id}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                seen_geoname_ids.add(geoname_id)

                yield Admin2Record(
                    code=code,
                    country_code=country_code,
                    admin1_code=admin1_code,
                    admin2_code=admin2_code,
                    name=name,
                    ascii_name=ascii_name,
                    geoname_id=geoname_id,
                )

        yield _generator()

    except BaseException:
        caller_exception = True
        raise

    finally:
        if entered:
            try:
                cm.__exit__(None, None, None)
            except BaseException:
                if not caller_exception:
                    raise

@dataclass(frozen=True)
class PopulatedPlaceRecord:
    geoname_id: int
    name: str
    ascii_name: str | None
    latitude: Decimal
    longitude: Decimal
    feature_class: str
    feature_code: str
    country_code: str
    admin1_code: str | None
    population: int | None
    timezone: str | None
    modification_date: date
    admin2_code: str | None = None


@contextmanager
def parse_populated_places(
    archive_path: Path | str,
    valid_country_codes: Iterable[str] | None = None,
) -> Iterator[Iterator[PopulatedPlaceRecord]]:
    """Stream and validate populated-place records from cities500.zip.

    Reads cities500.txt from the ZIP archive.
    The source has 19 tab-separated columns.

    Validates identifiers, names, coordinates, feature classification,
    country references, population, timezone and modification date.

    Admin1 and Admin2 codes are preserved exactly as supplied. Parent resolution
    is the responsibility of the persistence importer.
    """
    source_label = str(archive_path)

    valid_countries_set = None
    if valid_country_codes is not None:
        valid_countries_set = {
            code.strip()
            for code in valid_country_codes
            if code and code.strip()
        }

    cm = stream_zip_tsv(
        archive_path,
        member_name="cities500.txt",
        expected_members=("cities500.txt",),
        expected_cols=19,
        skip_comments=True,
        skip_blanks=True,
    )

    entered = False
    caller_exception = False

    try:
        rows_iter = cm.__enter__()
        entered = True

        seen_geoname_ids = set()

        def _generator():
            for line_num, fields in rows_iter:
                # 1. GeoNames ID
                geoname_id_raw = fields[0].strip()

                try:
                    geoname_id = int(geoname_id_raw)
                    if geoname_id <= 0:
                        raise ValueError
                except ValueError:
                    raise MalformedDatasetError(
                        f"Invalid geonameid '{geoname_id_raw}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                if geoname_id in seen_geoname_ids:
                    raise MalformedDatasetError(
                        f"Duplicate geonameid '{geoname_id}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                seen_geoname_ids.add(geoname_id)

                # 2. Display name
                name = fields[1].strip()

                if not name:
                    raise MalformedDatasetError(
                        f"Missing populated-place name "
                        f"in '{source_label}' at line {line_num}"
                    )

                # 3. ASCII name
                ascii_name = _parse_optional_str(fields[2])

                # 4. Latitude
                latitude_raw = fields[4].strip()

                try:
                    latitude = Decimal(latitude_raw)

                    if (
                        not latitude.is_finite()
                        or latitude < Decimal("-90")
                        or latitude > Decimal("90")
                    ):
                        raise ValueError

                except (InvalidOperation, ValueError):
                    raise MalformedDatasetError(
                        f"Invalid latitude '{latitude_raw}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                # 5. Longitude
                longitude_raw = fields[5].strip()

                try:
                    longitude = Decimal(longitude_raw)

                    if (
                        not longitude.is_finite()
                        or longitude < Decimal("-180")
                        or longitude > Decimal("180")
                    ):
                        raise ValueError

                except (InvalidOperation, ValueError):
                    raise MalformedDatasetError(
                        f"Invalid longitude '{longitude_raw}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                # 6. Feature class
                feature_class = fields[6].strip()

                if feature_class != "P":
                    raise MalformedDatasetError(
                        f"Invalid populated-place feature class "
                        f"'{feature_class}' in '{source_label}' "
                        f"at line {line_num}; expected 'P'"
                    )

                # 7. Feature code
                feature_code = fields[7].strip()

                if not re.fullmatch(r"[A-Z][A-Z0-9]{0,9}", feature_code):
                    raise MalformedDatasetError(
                        f"Invalid feature code '{feature_code}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                # 8. Country code
                country_code = fields[8].strip()

                if not re.fullmatch(r"[A-Z]{2}", country_code):
                    raise MalformedDatasetError(
                        f"Invalid country code '{country_code}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                if (
                    valid_countries_set is not None
                    and country_code not in valid_countries_set
                ):
                    raise MalformedDatasetError(
                        f"Unknown parent country code '{country_code}' "
                        f"for populated place '{geoname_id}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                # 9. Admin1 code (field index 10)
                # Preserve "00" as a real source value.
                admin1_code = _parse_optional_str(fields[10])

                # 10. Admin2 code (field index 11)
                # Preserve leading zeros and alphanumeric source codes.
                admin2_code = _parse_optional_str(fields[11])

                # 11. Population
                population_raw = fields[14].strip()
                population = None

                if population_raw:
                    try:
                        population = int(population_raw)

                        if population < 0 or population > (2**63 - 1):
                            raise ValueError

                    except ValueError:
                        raise MalformedDatasetError(
                            f"Invalid population '{population_raw}' "
                            f"in '{source_label}' at line {line_num}"
                        )

                # 11. Timezone
                timezone = _parse_optional_str(fields[17])

                if timezone is not None and len(timezone) > 40:
                    raise MalformedDatasetError(
                        f"Timezone exceeds 40-character limit "
                        f"in '{source_label}' at line {line_num}"
                    )

                # 12. Modification date
                modification_date_raw = fields[18].strip()

                try:
                    if not re.fullmatch(
                        r"\d{4}-\d{2}-\d{2}",
                        modification_date_raw,
                    ):
                        raise ValueError

                    modification_date = date.fromisoformat(
                        modification_date_raw
                    )

                except ValueError:
                    raise MalformedDatasetError(
                        f"Invalid modification date "
                        f"'{modification_date_raw}' "
                        f"in '{source_label}' at line {line_num}"
                    )

                yield PopulatedPlaceRecord(
                    geoname_id=geoname_id,
                    name=name,
                    ascii_name=ascii_name,
                    latitude=latitude,
                    longitude=longitude,
                    feature_class=feature_class,
                    feature_code=feature_code,
                    country_code=country_code,
                    admin1_code=admin1_code,
                    population=population,
                    timezone=timezone,
                    modification_date=modification_date,
                    admin2_code=admin2_code,
                )

        yield _generator()

    except BaseException:
        caller_exception = True
        raise

    finally:
        if entered:
            try:
                cm.__exit__(None, None, None)
            except BaseException:
                if not caller_exception:
                    raise
