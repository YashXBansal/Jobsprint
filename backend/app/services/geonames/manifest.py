"""Manifest loading, schema validation, and chunked SHA-256 integrity verification for GeoNames datasets."""

import hashlib
import ipaddress
import json
import re
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath
from typing import Any, Iterable, Optional

from app.services.geonames.exceptions import (
    ChecksumMismatchError,
    DatasetNotFoundError,
    GeographicDatasetError,
    ManifestError,
)

ROOT_KEYS = {"schema_version", "snapshot_id", "retrieved_at", "files"}
NON_ZIP_KEYS = {"source_url", "sha256", "size_bytes"}
ZIP_KEYS = {"source_url", "sha256", "size_bytes", "expected_members"}


@dataclass(frozen=True)
class FileEntry:
    """Validated metadata for an individual dataset file declared in the manifest."""

    source_url: str
    sha256: str
    size_bytes: int
    expected_members: Optional[tuple[str, ...]] = None


@dataclass(frozen=True)
class Manifest:
    """Typed representation of a validated GeoNames dataset manifest."""

    schema_version: str
    snapshot_id: str
    retrieved_at: datetime
    files: dict[str, FileEntry]


def _check_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Object pairs hook to reject duplicate JSON object keys."""
    seen = {}
    for key, val in pairs:
        if key in seen:
            raise ManifestError(f"Duplicate JSON key detected in manifest: {key}")
        seen[key] = val
    return seen


def _validate_safe_basename(name: str) -> None:
    """Strict platform-independent basename validation.

    Rejects absolute paths, path separators (/ and \), Windows drive prefixes,
    '.' and '..', empty/whitespace names, NUL characters, and non-basenames.
    """
    if not isinstance(name, str) or not name.strip():
        raise ManifestError("Filename or member name must be a non-empty string.")
    if "\0" in name:
        raise ManifestError("Filename or member name contains NUL character.")
    if name in (".", ".."):
        raise ManifestError(f"Invalid filename or member name: {name}")
    if "/" in name or "\\" in name:
        raise ManifestError(f"Path separators are not allowed in filename or member name: {name}")
    if ":" in name:
        raise ManifestError(f"Drive prefixes are not allowed in filename or member name: {name}")
    
    if Path(name).name != name or PureWindowsPath(name).name != name:
        raise ManifestError(f"Name must be a simple safe basename: {name}")


def _validate_url(source_url: str, filename: str) -> None:
    """Robust URL validation using urllib.parse.urlsplit and ipaddress.

    Requires HTTPS scheme, absolute path, valid hostname/IPv4/IPv6 authority, no credentials,
    rejection of explicitly empty/trailing colon ports, port range 1-65535, and narrow exception handling.
    """
    if not isinstance(source_url, str) or not source_url.strip():
        raise ManifestError(f"File entry '{filename}' missing or invalid 'source_url'.")
    if any(c.isspace() for c in source_url):
        raise ManifestError(f"File entry '{filename}' source_url must not contain whitespace: {source_url}")

    try:
        parsed = urllib.parse.urlsplit(source_url)
        if parsed.scheme.lower() != "https":
            raise ManifestError(f"File entry '{filename}' source_url must use 'https' scheme: {source_url}")
        if parsed.username or parsed.password or "@" in parsed.netloc:
            raise ManifestError(f"File entry '{filename}' source_url must not contain embedded credentials: {source_url}")
        if not parsed.path or not parsed.path.startswith("/"):
            raise ManifestError(f"File entry '{filename}' source_url must be an absolute URL with a path: {source_url}")

        # Explicitly reject empty / trailing colon ports (e.g. example.com: or [2001:db8::1]:)
        if parsed.netloc.endswith(":"):
            raise ManifestError(f"File entry '{filename}' source_url has an empty port declaration: {source_url}")

        hostname = parsed.hostname
        if not hostname:
            raise ManifestError(f"File entry '{filename}' source_url missing valid hostname: {source_url}")

        # Validate IP address or robust DNS hostname
        try:
            ipaddress.ip_address(hostname)
        except ValueError:
            # Not an IP address, validate as DNS hostname with strict length and label checks
            if len(hostname) > 253:
                raise ManifestError(f"Hostname exceeds maximum length of 253 characters: {hostname}")
            try:
                ascii_host = hostname.encode("idna").decode("ascii")
            except (UnicodeError, LookupError) as exc:
                raise ManifestError(f"Invalid internationalized domain name (IDN): {hostname}") from exc

            if len(ascii_host) > 253:
                raise ManifestError(f"ASCII-converted hostname exceeds maximum length of 253 characters: {ascii_host}")

            labels = ascii_host.split(".")
            for label in labels:
                if not label or len(label) > 63:
                    raise ManifestError(f"Invalid DNS label length (must be 1-63 chars): '{label}' in {hostname}")
                if label.startswith("-") or label.endswith("-"):
                    raise ManifestError(f"DNS label cannot start or end with a hyphen: '{label}' in {hostname}")
                if not re.fullmatch(r"[a-zA-Z0-9-]+", label):
                    raise ManifestError(f"DNS label contains invalid characters: '{label}' in {hostname}")

        # Port validation via parsed.port (raises ValueError for out-of-range or malformed ports)
        port = parsed.port
        if port is not None and not (1 <= port <= 65535):
            raise ManifestError(f"File entry '{filename}' source_url has port out of range (1-65535): {port}")
    except ManifestError:
        raise
    except (ValueError, TypeError, AttributeError) as exc:
        raise ManifestError(f"File entry '{filename}' source_url has invalid port or authority format: {source_url}") from exc


def load_manifest(manifest_path: Path | str | None = None) -> Manifest:
    """Load, parse, and strictly validate a GeoNames dataset manifest JSON file.

    Raises ManifestError if the file is missing, contains invalid JSON, duplicate keys,
    unsupported schema version, non-zero UTC offset timestamps, malformed UTF-8, or malformed entries.
    """
    if manifest_path is None:
        manifest_path = Path(__file__).resolve().parents[3] / "data" / "geonames" / "manifest.json"

    try:
        path = Path(manifest_path).resolve()
        if not path.exists() or not path.is_file():
            raise ManifestError(f"Manifest file not found at: {path}")
    except (OSError, RuntimeError) as exc:
        raise ManifestError(f"Failed to resolve manifest path at '{manifest_path}': {exc}") from exc

    try:
        with open(path, "r", encoding="utf-8", errors="strict") as f:
            data = json.load(f, object_pairs_hook=_check_duplicate_keys)
    except UnicodeDecodeError as exc:
        raise ManifestError(f"Manifest file contains invalid UTF-8 encoding: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ManifestError(f"Manifest JSON parsing failed: {exc}") from exc
    except ManifestError:
        raise
    except (OSError, RuntimeError) as exc:
        raise ManifestError(f"Failed to read manifest file at '{path}': {exc}") from exc

    if not isinstance(data, dict):
        raise ManifestError("Manifest root must be a JSON object.")

    root_keys = set(data.keys())
    if root_keys != ROOT_KEYS:
        unknown = root_keys - ROOT_KEYS
        missing = ROOT_KEYS - root_keys
        raise ManifestError(f"Manifest root has invalid keys. Missing: {missing}, Unknown: {unknown}")

    # 1. Validate schema_version
    schema_version = data.get("schema_version")
    if not isinstance(schema_version, str) or not schema_version.strip():
        raise ManifestError("Manifest missing or invalid 'schema_version'.")
    if schema_version != "1.0":
        raise ManifestError(f"Unsupported manifest schema_version: {schema_version}")

    # 2. Validate snapshot_id
    snapshot_id = data.get("snapshot_id")
    if not isinstance(snapshot_id, str) or not snapshot_id.strip():
        raise ManifestError("Manifest missing or invalid 'snapshot_id'.")

    # 3. Validate retrieved_at (Strict UTC ISO-8601 offset zero requirement)
    retrieved_at_raw = data.get("retrieved_at")
    if not isinstance(retrieved_at_raw, str) or not retrieved_at_raw.strip():
        raise ManifestError("Manifest missing or invalid 'retrieved_at' timestamp.")
    try:
        dt = datetime.fromisoformat(retrieved_at_raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            raise ValueError("Missing timezone information.")
        if dt.utcoffset() is None or dt.utcoffset().total_seconds() != 0:
            raise ManifestError(f"Timestamp 'retrieved_at' must have a UTC offset of zero (e.g., Z or +00:00): {retrieved_at_raw}")
        dt_utc = dt.astimezone(timezone.utc)
    except ManifestError:
        raise
    except (ValueError, TypeError) as exc:
        raise ManifestError(f"Invalid ISO-8601 UTC timestamp for 'retrieved_at': {retrieved_at_raw}") from exc

    # 4. Validate files dictionary
    files_raw = data.get("files")
    if not isinstance(files_raw, dict) or not files_raw:
        raise ManifestError("Manifest 'files' must be a non-empty JSON object.")

    files_map: dict[str, FileEntry] = {}
    for filename, entry_data in files_raw.items():
        _validate_safe_basename(filename)

        if not isinstance(entry_data, dict):
            raise ManifestError(f"File entry for '{filename}' must be a JSON object.")

        is_zip = filename.lower().endswith(".zip")
        allowed_keys = ZIP_KEYS if is_zip else NON_ZIP_KEYS
        entry_keys = set(entry_data.keys())

        if entry_keys != allowed_keys:
            unknown = entry_keys - allowed_keys
            missing = allowed_keys - entry_keys
            raise ManifestError(
                f"File entry '{filename}' has invalid keys. Missing: {missing}, Unknown: {unknown}"
            )

        # source_url validation
        source_url = entry_data.get("source_url")
        _validate_url(source_url, filename)

        # sha256 validation (exact 64-character hex)
        sha256 = entry_data.get("sha256")
        if not isinstance(sha256, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", sha256):
            raise ManifestError(f"File entry '{filename}' has invalid or missing 64-character hex sha256.")
        sha256 = sha256.lower()

        # size_bytes validation (non-negative int, reject bool)
        size_bytes = entry_data.get("size_bytes")
        if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
            raise ManifestError(f"File entry '{filename}' has invalid or negative 'size_bytes'.")

        # expected_members validation for ZIP entries stored as immutable tuple
        expected_members = None
        if is_zip:
            expected_members_raw = entry_data.get("expected_members")
            if not isinstance(expected_members_raw, list) or not expected_members_raw:
                raise ManifestError(f"ZIP file entry '{filename}' must declare a non-empty 'expected_members' list.")
            seen_members = set()
            members_list = []
            for m in expected_members_raw:
                _validate_safe_basename(m)
                if m in seen_members:
                    raise ManifestError(f"ZIP file entry '{filename}' contains duplicate member name: {m}")
                seen_members.add(m)
                members_list.append(m)
            expected_members = tuple(members_list)

        files_map[filename] = FileEntry(
            source_url=source_url,
            sha256=sha256,
            size_bytes=size_bytes,
            expected_members=expected_members,
        )

    return Manifest(
        schema_version=schema_version,
        snapshot_id=snapshot_id,
        retrieved_at=dt_utc,
        files=files_map,
    )


def compute_file_sha256(file_path: Path | str, chunk_size: int = 65536) -> tuple[str, int]:
    """Compute the SHA-256 hash and byte count of a file using memory-efficient chunked streaming.

    Raises ValueError if chunk_size is invalid.
    """
    if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
        raise ValueError("chunk_size must be a positive integer.")

    path = Path(file_path)
    sha256_hash = hashlib.sha256()
    bytes_processed = 0

    try:
        with open(path, "rb") as f:
            while chunk := f.read(chunk_size):
                sha256_hash.update(chunk)
                bytes_processed += len(chunk)
    except OSError as exc:
        raise GeographicDatasetError(f"Failed to read file for hashing at '{path}': {exc}") from exc

    return sha256_hash.hexdigest().lower(), bytes_processed


def verify_manifest_files(
    manifest: Manifest,
    dataset_dir: Path | str | None = None,
    required_filenames: Iterable[str] | None = None,
) -> dict[str, Path]:
    """Verify dataset directory validity, physical existence, regular file status, size, and SHA-256 hash.

    Validates dataset_dir exists and is a directory. Explicitly materializes required_filenames iterable
    and preflight validates all requested files before hashing begins.
    Strictly protects filesystem checks against OSError/RuntimeError, converting them to DatasetNotFoundError.
    Raises DatasetNotFoundError if directory is missing/invalid, file is missing, not a regular file, or is a symlink.
    Raises ChecksumMismatchError if size or hash does not match manifest declarations.
    Raises ManifestError if any requested required_filenames are malformed, undeclared, or duplicated.
    Returns a mapping of verified filenames to their resolved absolute Path objects.
    """
    if dataset_dir is None:
        dataset_dir = Path(__file__).resolve().parents[3] / "data" / "geonames"

    try:
        dataset_path = Path(dataset_dir)
        if not dataset_path.exists():
            raise DatasetNotFoundError(f"Dataset directory does not exist: {dataset_path}")
        if not dataset_path.is_dir() or dataset_path.is_symlink():
            raise DatasetNotFoundError(f"Dataset path is not a valid directory: {dataset_path}")
        dataset_resolved = dataset_path.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        if isinstance(exc, DatasetNotFoundError):
            raise
        raise DatasetNotFoundError(f"Invalid dataset directory path '{dataset_dir}': {exc}") from exc

    manifest_files = manifest.files

    # Explicitly materialize required_filenames iterable and complete preflight validation before hashing
    if required_filenames is not None:
        required_list = list(required_filenames)
        seen_req = set()
        for req in required_list:
            _validate_safe_basename(req)
            if req not in manifest_files:
                raise ManifestError(f"Required file '{req}' is not declared in the manifest.")
            if req in seen_req:
                raise ManifestError(f"Duplicate required filename requested: {req}")
            seen_req.add(req)
        filenames_to_verify = required_list
    else:
        filenames_to_verify = list(manifest_files.keys())
        for filename in filenames_to_verify:
            _validate_safe_basename(filename)

    verified_map: dict[str, Path] = {}

    for filename in filenames_to_verify:
        entry = manifest_files[filename]
        file_path = dataset_resolved / filename

        try:
            # Strictly reject symlinks before resolving
            if file_path.is_symlink():
                raise DatasetNotFoundError(f"Symlinks are strictly rejected for dataset files: {filename}")

            if not file_path.exists():
                raise DatasetNotFoundError(f"Required dataset file not found: {file_path}")
            if not file_path.is_file():
                raise DatasetNotFoundError(f"Path is not a valid regular file: {file_path}")

            # Resolve path safely and ensure containment inside dataset root
            resolved_path = file_path.resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            if isinstance(exc, DatasetNotFoundError):
                raise
            raise DatasetNotFoundError(f"Filesystem error or invalid path for file '{filename}': {exc}") from exc

        try:
            resolved_path.relative_to(dataset_resolved)
        except ValueError:
            raise DatasetNotFoundError(f"File path '{filename}' escapes the dataset root directory.")

        # Compute actual hash and size
        try:
            actual_sha256, actual_size = compute_file_sha256(resolved_path)
        except GeographicDatasetError:
            raise
        except OSError as exc:
            raise GeographicDatasetError(f"Unexpected file system error reading file '{filename}': {exc}") from exc

        # Validate size
        if actual_size != entry.size_bytes:
            raise ChecksumMismatchError(
                f"Size mismatch for '{filename}': expected {entry.size_bytes} bytes, found {actual_size} bytes."
            )

        # Validate SHA-256 digest
        if actual_sha256 != entry.sha256:
            raise ChecksumMismatchError(
                f"SHA-256 checksum mismatch for '{filename}': expected {entry.sha256}, found {actual_sha256}."
            )

        verified_map[filename] = resolved_path

    return verified_map