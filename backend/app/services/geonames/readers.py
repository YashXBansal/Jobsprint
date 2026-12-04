"""Memory-efficient streaming TSV and ZIP readers for GeoNames dataset infrastructure."""

import csv
import io
import zipfile
import zlib
from contextlib import contextmanager
from pathlib import Path, PureWindowsPath
from typing import Any, Iterable, Iterator, Optional, Tuple

from app.services.geonames.exceptions import (
    ArchiveError,
    DatasetNotFoundError,
    GeographicDatasetError,
    MalformedDatasetError,
)


def _validate_archive_basename(name: str) -> None:
    """Validate that a ZIP archive member name is a safe, flat filename.

    Rejects absolute paths, relative path components (., ..), path separators (/ and \\),
    Windows drive prefixes, empty/whitespace names, and nested directories.
    """
    if not isinstance(name, str) or not name.strip():
        raise ArchiveError("ZIP member name must be a non-empty string.")
    if "\0" in name:
        raise ArchiveError("ZIP member name contains NUL character.")
    if name in (".", ".."):
        raise ArchiveError(f"Invalid ZIP member name: {name}")
    if "/" in name or "\\" in name:
        raise ArchiveError(f"Nested paths and path separators are not allowed in ZIP members: {name}")
    if ":" in name:
        raise ArchiveError(f"Drive prefixes are not allowed in ZIP members: {name}")
    if Path(name).name != name or PureWindowsPath(name).name != name:
        raise ArchiveError(f"ZIP member must be a simple flat basename: {name}")


def _materialize_expected_members(expected_members: Iterable[str]) -> Tuple[str, ...]:
    """Materialize an expected_members iterable into an immutable tuple, rejecting strings and duplicates."""
    if isinstance(expected_members, (str, bytes)):
        raise ArchiveError("expected_members must be an iterable of filenames, not a string.")
    
    try:
        members_list = list(expected_members)
    except Exception as exc:
        raise ArchiveError(f"Failed to materialize expected_members iterable: {exc}") from exc

    if not members_list:
        raise ArchiveError("expected_members collection cannot be empty.")

    seen = set()
    materialized = []
    for m in members_list:
        if not isinstance(m, str) or not m.strip():
            raise ArchiveError(f"Invalid member name in expected_members: {m!r}")
        _validate_archive_basename(m)
        if m in seen:
            raise ArchiveError(f"Duplicate expected member name declared: {m}")
        seen.add(m)
        materialized.append(m)

    return tuple(materialized)


def validate_zip_archive(archive_path: Path | str, expected_members: Iterable[str]) -> None:
    """Validate a ZIP archive structure against manifest expectations without extraction.

    Checks existence, ZIP validity, duplicate archive entries, flat basenames,
    decompression/CRC integrity via testzip(), and presence of all expected members.
    """
    path = Path(archive_path)
    if not path.exists():
        raise DatasetNotFoundError(f"ZIP archive not found: {path}")
    if not path.is_file():
        raise DatasetNotFoundError(f"Path is not a valid regular file: {path}")

    expected_tuple = _materialize_expected_members(expected_members)

    if not zipfile.is_zipfile(path):
        raise ArchiveError(f"File is not a valid ZIP archive: {path}")

    try:
        with zipfile.ZipFile(path, "r") as zfile:
            namelist = zfile.namelist()
            
            # Check for duplicate archive members in namelist
            seen_names = set()
            for name in namelist:
                _validate_archive_basename(name)
                if name in seen_names:
                    raise ArchiveError(f"ZIP archive contains duplicate member entry: {name}")
                seen_names.add(name)

            # Preflight decompression and CRC integrity check for all members
            try:
                corrupt_member = zfile.testzip()
            except (zipfile.BadZipFile, zipfile.LargeZipFile, RuntimeError, zlib.error, EOFError) as exc:
                raise ArchiveError(f"ZIP integrity verification failed for '{path}': {exc}") from exc

            if corrupt_member is not None:
                raise ArchiveError(f"ZIP archive contains corrupt member or CRC mismatch: '{corrupt_member}' in '{path}'")

            # Verify all expected members are present
            for req in expected_tuple:
                if req not in namelist:
                    raise ArchiveError(f"Required manifest member '{req}' missing from ZIP archive '{path}'.")

    except (zipfile.BadZipFile, zipfile.LargeZipFile, zlib.error, EOFError) as exc:
        raise ArchiveError(f"Corrupt or invalid ZIP archive '{path}': {exc}") from exc
    except ArchiveError:
        raise
    except OSError as exc:
        raise GeographicDatasetError(f"Filesystem error accessing ZIP archive '{path}': {exc}") from exc
    except Exception as exc:
        raise ArchiveError(f"Unexpected error validating ZIP archive '{path}': {exc}") from exc


def _iter_tsv_rows(
    reader: Any,
    source_label: str,
    expected_cols: Optional[int] = None,
    skip_comments: bool = True,
    skip_blanks: bool = True,
) -> Iterator[Tuple[int, list[str]]]:
    """Iterate over TSV rows from a CSV reader with precise, non-broad exception boundaries."""
    for row in reader:
        line_num = getattr(reader, "line_num", 0)

        # Handle blank lines
        if not row or all(not col.strip() for col in row):
            if skip_blanks:
                continue

        # Handle comment lines
        if skip_comments and row and row[0].startswith("#"):
            continue

        # Validate column counts if requested
        if expected_cols is not None and len(row) != expected_cols:
            raise MalformedDatasetError(
                f"Column count mismatch in '{source_label}' at line {line_num}: "
                f"expected {expected_cols} columns, found {len(row)} columns (row: {row})"
            )

        yield line_num, row


def _iter_zip_tsv_rows(
    reader: Any,
    source_label: str,
    expected_cols: Optional[int] = None,
    skip_comments: bool = True,
    skip_blanks: bool = True,
) -> Iterator[Tuple[int, list[str]]]:
    """Wrapper iterator for ZIP-compressed TSV streams translating runtime errors to domain exceptions."""
    try:
        yield from _iter_tsv_rows(reader, source_label, expected_cols, skip_comments, skip_blanks)
    except UnicodeDecodeError as exc:
        raise MalformedDatasetError(f"Invalid UTF-8 encoding in '{source_label}': {exc}") from exc
    except csv.Error as exc:
        raise MalformedDatasetError(f"CSV parsing error in '{source_label}': {exc}") from exc
    except OSError as exc:
        raise GeographicDatasetError(f"Filesystem error reading '{source_label}': {exc}") from exc
    except (zipfile.BadZipFile, zipfile.LargeZipFile, zlib.error, EOFError, RuntimeError) as exc:
        raise ArchiveError(f"ZIP decompression or archive read error in '{source_label}': {exc}") from exc


@contextmanager
def stream_tsv(
    file_path: Path | str,
    expected_cols: Optional[int] = None,
    skip_comments: bool = True,
    skip_blanks: bool = True,
) -> Iterator[Iterator[Tuple[int, list[str]]]]:
    """Context-managed streaming reader for plain-text TSV files.

    Guarantees deterministic resource cleanup on normal completion, early exit, or exceptions.
    Yields an iterator of (line_number, fields). Caller-side exceptions propagate unchanged.
    """
    path = Path(file_path)
    if not path.exists():
        raise DatasetNotFoundError(f"TSV file not found: {path}")
    if not path.is_file():
        raise DatasetNotFoundError(f"Path is not a valid regular file: {path}")

    try:
        file_obj = open(path, "r", encoding="utf-8", errors="strict", newline="")
    except OSError as exc:
        raise GeographicDatasetError(f"Failed to open TSV file '{path}': {exc}") from exc

    try:
        reader = csv.reader(file_obj, delimiter="\t", quoting=csv.QUOTE_NONE)

        def _wrapped_tsv_iter():
            try:
                yield from _iter_tsv_rows(reader, str(path), expected_cols, skip_comments, skip_blanks)
            except UnicodeDecodeError as exc:
                raise MalformedDatasetError(f"Invalid UTF-8 encoding in '{path}': {exc}") from exc
            except csv.Error as exc:
                raise MalformedDatasetError(f"CSV parsing error in '{path}': {exc}") from exc
            except OSError as exc:
                raise GeographicDatasetError(f"Filesystem error reading '{path}': {exc}") from exc

        yield _wrapped_tsv_iter()
    finally:
        file_obj.close()


@contextmanager
def stream_zip_tsv(
    archive_path: Path | str,
    member_name: str,
    expected_members: Iterable[str],
    expected_cols: Optional[int] = None,
    skip_comments: bool = True,
    skip_blanks: bool = True,
) -> Iterator[Iterator[Tuple[int, list[str]]]]:
    """Context-managed streaming reader for ZIP-compressed TSV members.

    Opens and validates the ZIP archive once, verifies member declarations and integrity,
    and yields an iterator of (line_number, fields) with guaranteed resource cleanup.
    Caller-side exceptions propagate unchanged.
    """
    path = Path(archive_path)
    if not path.exists():
        raise DatasetNotFoundError(f"ZIP archive not found: {path}")
    if not path.is_file():
        raise DatasetNotFoundError(f"Path is not a valid regular file: {path}")

    expected_tuple = _materialize_expected_members(expected_members)
    _validate_archive_basename(member_name)

    if member_name not in expected_tuple:
        raise ArchiveError(f"Requested member '{member_name}' is not declared in expected_members.")

    try:
        archive_obj = zipfile.ZipFile(path, "r")
    except (zipfile.BadZipFile, zipfile.LargeZipFile, zlib.error, EOFError) as exc:
        raise ArchiveError(f"Corrupt or invalid ZIP archive '{path}': {exc}") from exc
    except OSError as exc:
        raise GeographicDatasetError(f"Filesystem error reading ZIP archive '{path}': {exc}") from exc

    member_obj = None
    text_wrapper = None

    try:
        try:
            namelist = archive_obj.namelist()

            seen_names = set()
            for name in namelist:
                _validate_archive_basename(name)
                if name in seen_names:
                    raise ArchiveError(f"ZIP archive contains duplicate member entry: {name}")
                seen_names.add(name)

            corrupt_member = archive_obj.testzip()
            if corrupt_member is not None:
                raise ArchiveError(f"ZIP archive contains corrupt member or CRC mismatch: '{corrupt_member}' in '{path}'")

            for req in expected_tuple:
                if req not in namelist:
                    raise ArchiveError(f"Required manifest member '{req}' missing from ZIP archive '{path}'.")

            if member_name not in namelist:
                raise ArchiveError(f"Requested ZIP member '{member_name}' not found in archive '{path}'.")

            member_obj = archive_obj.open(member_name, "r")
            text_wrapper = io.TextIOWrapper(member_obj, encoding="utf-8", errors="strict", newline="")
            reader = csv.reader(text_wrapper, delimiter="\t", quoting=csv.QUOTE_NONE)

        except (DatasetNotFoundError, ArchiveError, MalformedDatasetError, GeographicDatasetError):
            raise
        except (zipfile.BadZipFile, zipfile.LargeZipFile, zlib.error, EOFError, RuntimeError) as exc:
            raise ArchiveError(f"ZIP integrity verification or archive read failed for '{path}': {exc}") from exc
        except KeyError as exc:
            raise ArchiveError(f"ZIP member '{member_name}' not found in archive '{path}': {exc}") from exc
        except OSError as exc:
            raise GeographicDatasetError(f"Filesystem error reading ZIP archive '{path}': {exc}") from exc
        except Exception as exc:
            raise ArchiveError(f"Unexpected error validating ZIP archive '{path}': {exc}") from exc

        yield _iter_zip_tsv_rows(reader, f"{path.name}::{member_name}", expected_cols, skip_comments, skip_blanks)

    finally:
        if text_wrapper is not None:
            try:
                text_wrapper.close()
            except OSError:
                pass
        if member_obj is not None:
            try:
                member_obj.close()
            except OSError:
                pass
        if archive_obj is not None:
            try:
                archive_obj.close()
            except OSError:
                pass