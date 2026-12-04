"""Comprehensive automated pytest regression suite for GeoNames Manifest infrastructure."""

import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
import pytest

from app.services.geonames.manifest import (
    load_manifest,
    compute_file_sha256,
    verify_manifest_files,
    Manifest,
    FileEntry,
)
from app.services.geonames.exceptions import (
    ManifestError,
    DatasetNotFoundError,
    ChecksumMismatchError,
)


def make_valid_manifest_dict(file_entries: dict | None = None) -> dict:
    """Helper to generate a valid manifest dictionary adhering strictly to the approved schema."""
    if file_entries is None:
        file_entries = {
            "cities15000.zip": {
                "source_url": "https://download.geonames.org/export/dump/cities15000.zip",
                "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                "size_bytes": 100,
                "expected_members": ["cities15000.txt"],
            }
        }
    return {
        "schema_version": "1.0",
        "snapshot_id": "geonames-2026-12-01",
        "retrieved_at": "2026-12-01T00:00:00Z",
        "files": file_entries,
    }


def write_manifest_file(tmp_path: Path, data: dict, filename: str = "manifest.json") -> Path:
    p = tmp_path / filename
    p.write_text(json.dumps(data), encoding="utf-8")
    return p


def test_load_manifest_valid_and_checksum_case(tmp_path: Path):
    """Test valid manifest loading with both lowercase and uppercase hex SHA-256 digests."""
    data = make_valid_manifest_dict({
        "lower.zip": {
            "source_url": "https://download.geonames.org/export/dump/lower.zip",
            "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "size_bytes": 10,
            "expected_members": ["lower.txt"],
        },
        "upper.zip": {
            "source_url": "https://download.geonames.org/export/dump/upper.zip",
            "sha256": "E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855",
            "size_bytes": 10,
            "expected_members": ["upper.txt"],
        }
    })
    path = write_manifest_file(tmp_path, data)
    manifest = load_manifest(path)
    
    assert isinstance(manifest, Manifest)
    assert manifest.schema_version == "1.0"
    assert manifest.snapshot_id == "geonames-2026-12-01"
    assert manifest.retrieved_at == datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    assert "lower.zip" in manifest.files
    assert isinstance(manifest.files["lower.zip"], FileEntry)
    assert manifest.files["lower.zip"].sha256 == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    assert manifest.files["upper.zip"].sha256 == (
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    )


@pytest.mark.parametrize("invalid_json", [
    "{invalid json...",
    "not a json object",
    '{"schema_version": "1.0", }',
])
def test_load_manifest_invalid_json(tmp_path: Path, invalid_json: str):
    p = tmp_path / "manifest.json"
    p.write_text(invalid_json, encoding="utf-8")
    with pytest.raises(ManifestError):
        load_manifest(p)


def test_load_manifest_invalid_utf8_bytes(tmp_path: Path):
    """Test that invalid UTF-8 byte sequences in manifest files raise ManifestError."""
    p = tmp_path / "manifest.json"
    p.write_bytes(b'{"schema_version": "1.0", \xff\xfe invalid utf8}')
    with pytest.raises(ManifestError):
        load_manifest(p)


def test_load_manifest_duplicate_keys(tmp_path: Path):
    """Test that duplicate JSON keys raise ManifestError via object_pairs_hook."""
    json_str = '{"schema_version": "1.0", "schema_version": "2.0", "snapshot_id": "geonames-2026", "retrieved_at": "2026-12-01T00:00:00Z", "files": {}}'
    p = tmp_path / "manifest.json"
    p.write_text(json_str, encoding="utf-8")
    with pytest.raises(ManifestError):
        load_manifest(p)


@pytest.mark.parametrize("bad_field_data,missing_field", [
    ({"snapshot_id": "geonames-2026", "retrieved_at": "2026-12-01T00:00:00Z", "files": {}}, "schema_version"),
    ({"schema_version": "1.0", "retrieved_at": "2026-12-01T00:00:00Z", "files": {}}, "snapshot_id"),
    ({"schema_version": "1.0", "snapshot_id": "geonames-2026", "files": {}}, "retrieved_at"),
    ({"schema_version": "1.0", "snapshot_id": "geonames-2026", "retrieved_at": "2026-12-01T00:00:00Z"}, "files"),
])
def test_load_manifest_missing_root_fields(tmp_path: Path, bad_field_data: dict, missing_field: str):
    path = write_manifest_file(tmp_path, bad_field_data)
    with pytest.raises(ManifestError):
        load_manifest(path)


def test_load_manifest_unknown_root_keys(tmp_path: Path):
    data = make_valid_manifest_dict()
    data["unknown_extra_key"] = "not_allowed"
    path = write_manifest_file(tmp_path, data)
    with pytest.raises(ManifestError):
        load_manifest(path)


@pytest.mark.parametrize("bad_sha", [
    "not_hex_at_all_short",
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855a",  # 65 chars
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b85",   # 63 chars
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b8g"   # invalid hex 'g'
])
def test_load_manifest_invalid_sha256_format(tmp_path: Path, bad_sha: str):
    data = make_valid_manifest_dict({
        "test.zip": {
            "source_url": "https://download.geonames.org/export/dump/test.zip",
            "sha256": bad_sha,
            "size_bytes": 10,
            "expected_members": ["test.txt"],
        }
    })
    path = write_manifest_file(tmp_path, data)
    with pytest.raises(ManifestError):
        load_manifest(path)


@pytest.mark.parametrize("bad_timestamp", [
    "2026-12-01 00:00:00",
    "2026-12-01T00:00:00+05:30",  # Non-UTC offset
    "not-a-date",
])
def test_load_manifest_invalid_timestamps(tmp_path: Path, bad_timestamp: str):
    data = make_valid_manifest_dict()
    data["retrieved_at"] = bad_timestamp
    path = write_manifest_file(tmp_path, data)
    with pytest.raises(ManifestError):
        load_manifest(path)


@pytest.mark.parametrize("bad_url", [
    "http://download.geonames.org/export/dump/test.zip",  # HTTP instead of HTTPS
    "ftp://download.geonames.org/export/dump/test.zip",
    "https:///test.zip",
    "https://example.com:0/test.zip",                   # invalid port 0
    "https://example.com:70000/test.zip",                 # invalid port > 65535
    "https://user:pass@example.com/test.zip",             # credentials prohibited
])
def test_load_manifest_invalid_urls(tmp_path: Path, bad_url: str):
    data = make_valid_manifest_dict({
        "test.zip": {
            "source_url": bad_url,
            "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "size_bytes": 10,
            "expected_members": ["test.txt"],
        }
    })
    path = write_manifest_file(tmp_path, data)
    with pytest.raises(ManifestError):
        load_manifest(path)


@pytest.mark.parametrize("missing_entry_field", ["source_url", "sha256", "size_bytes", "expected_members"])
def test_load_manifest_missing_file_entry_fields(tmp_path: Path, missing_entry_field: str):
    entry_dict = {
        "source_url": "https://download.geonames.org/export/dump/test.zip",
        "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "size_bytes": 10,
        "expected_members": ["test.txt"],
    }
    del entry_dict[missing_entry_field]
    data = make_valid_manifest_dict({"test.zip": entry_dict})
    path = write_manifest_file(tmp_path, data)
    with pytest.raises(ManifestError):
        load_manifest(path)


def test_load_manifest_unknown_file_entry_key(tmp_path: Path):
    data = make_valid_manifest_dict({
        "test.zip": {
            "source_url": "https://download.geonames.org/export/dump/test.zip",
            "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "size_bytes": 10,
            "expected_members": ["test.txt"],
            "invalid_key": "not_allowed"
        }
    })
    path = write_manifest_file(tmp_path, data)
    with pytest.raises(ManifestError):
        load_manifest(path)


def test_verify_manifest_files_success_and_paths(tmp_path: Path):
    """Verify that successful verify_manifest_files() calls return expected resolved paths."""
    dataset_dir = tmp_path / "data"
    dataset_dir.mkdir()
    
    file_content = b"geonames test content"
    target_file = dataset_dir / "cities15000.zip"
    target_file.write_bytes(file_content)
    
    digest = hashlib.sha256(file_content).hexdigest()
    size = len(file_content)
    
    data = make_valid_manifest_dict({
        "cities15000.zip": {
            "source_url": "https://download.geonames.org/export/dump/cities15000.zip",
            "sha256": digest,
            "size_bytes": size,
            "expected_members": ["cities15000.txt"]
        }
    })
    manifest_path = write_manifest_file(tmp_path, data)
    manifest = load_manifest(manifest_path)
    
    resolved_paths = verify_manifest_files(manifest, dataset_dir)
    assert isinstance(resolved_paths, dict)
    assert "cities15000.zip" in resolved_paths
    assert resolved_paths["cities15000.zip"] == target_file.resolve()


def test_verify_manifest_missing_files(tmp_path: Path):
    dataset_dir = tmp_path / "data"
    dataset_dir.mkdir()
    data = make_valid_manifest_dict()
    manifest_path = write_manifest_file(tmp_path, data)
    manifest = load_manifest(manifest_path)
    
    with pytest.raises(DatasetNotFoundError):
        verify_manifest_files(manifest, dataset_dir)


def test_verify_manifest_size_mismatch(tmp_path: Path):
    dataset_dir = tmp_path / "data"
    dataset_dir.mkdir()
    target = dataset_dir / "cities15000.zip"
    target.write_bytes(b"short")
    
    data = make_valid_manifest_dict({
        "cities15000.zip": {
            "source_url": "https://download.geonames.org/export/dump/cities15000.zip",
            "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "size_bytes": 999,  # Size mismatch
            "expected_members": ["cities15000.txt"]
        }
    })
    manifest_path = write_manifest_file(tmp_path, data)
    manifest = load_manifest(manifest_path)
    
    with pytest.raises(ChecksumMismatchError):
        verify_manifest_files(manifest, dataset_dir)


def test_verify_manifest_checksum_mismatch(tmp_path: Path):
    """Test checksum mismatch separately with a file whose size matches but whose digest does not."""
    dataset_dir = tmp_path / "data"
    dataset_dir.mkdir()
    content = b"exact size content"
    target = dataset_dir / "cities15000.zip"
    target.write_bytes(content)
    
    data = make_valid_manifest_dict({
        "cities15000.zip": {
            "source_url": "https://download.geonames.org/export/dump/cities15000.zip",
            "sha256": "0000000000000000000000000000000000000000000000000000000000000000",  # Wrong hash
            "size_bytes": len(content),  # Correct size
            "expected_members": ["cities15000.txt"]
        }
    })
    manifest_path = write_manifest_file(tmp_path, data)
    manifest = load_manifest(manifest_path)
    
    with pytest.raises(ChecksumMismatchError):
        verify_manifest_files(manifest, dataset_dir)


@pytest.mark.parametrize("unsafe_name", [
    "../escape.zip",
    "/absolute.zip",
    "sub/file.zip",
    "sub\\file.zip",
])
def test_manifest_unsafe_filenames(tmp_path: Path, unsafe_name: str):
    data = make_valid_manifest_dict({
        unsafe_name: {
            "source_url": "https://download.geonames.org/export/dump/test.zip",
            "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "size_bytes": 10,
            "expected_members": ["test.txt"],
        }
    })
    path = write_manifest_file(tmp_path, data)
    with pytest.raises(ManifestError):
        load_manifest(path)


def test_verify_manifest_symlink_rejection(tmp_path: Path):
    dataset_dir = tmp_path / "data"
    dataset_dir.mkdir()
    real_file = tmp_path / "real.zip"
    real_file.write_bytes(b"data")
    
    symlink_file = dataset_dir / "cities15000.zip"
    try:
        symlink_file.symlink_to(real_file)
    except OSError:
        pytest.skip("Symlinks not supported in test environment")
        
    data = make_valid_manifest_dict({
        "cities15000.zip": {
            "source_url": "https://download.geonames.org/export/dump/cities15000.zip",
            "sha256": hashlib.sha256(b"data").hexdigest(),
            "size_bytes": 4,
            "expected_members": ["cities15000.txt"]
        }
    })
    manifest_path = write_manifest_file(tmp_path, data)
    manifest = load_manifest(manifest_path)
    
    with pytest.raises(DatasetNotFoundError):
        verify_manifest_files(manifest, dataset_dir)


@pytest.mark.parametrize("bad_root", ["nonexistent", "regular_file"])
def test_verify_manifest_invalid_dataset_root(tmp_path: Path, bad_root: str):
    """Test manifest verification when dataset_dir is nonexistent or a regular file."""
    data = make_valid_manifest_dict()
    manifest_path = write_manifest_file(tmp_path, data)
    manifest = load_manifest(manifest_path)

    if bad_root == "nonexistent":
        target_dir = tmp_path / "does_not_exist"
    else:
        target_dir = tmp_path / "reg_file.txt"
        target_dir.write_text("I am a file, not a dir", encoding="utf-8")

    with pytest.raises(DatasetNotFoundError):
        verify_manifest_files(manifest, target_dir)


def test_verify_manifest_required_filenames_preflight(tmp_path: Path):
    """Test that preflight validation of required_filenames occurs before hashing."""
    dataset_dir = tmp_path / "data"
    dataset_dir.mkdir()
    
    data = make_valid_manifest_dict({
        "file1.zip": {
            "source_url": "https://download.geonames.org/export/dump/file1.zip",
            "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "size_bytes": 10,
            "expected_members": ["file1.txt"]
        }
    })
    manifest_path = write_manifest_file(tmp_path, data)
    manifest = load_manifest(manifest_path)
    
    with patch("app.services.geonames.manifest.compute_file_sha256") as mock_compute:
        # 1. Test undeclared required filename
        with pytest.raises(ManifestError):
            verify_manifest_files(manifest, dataset_dir, required_filenames=["file1.zip", "undeclared.zip"])
        mock_compute.assert_not_called()

        # 2. Test duplicate required filenames
        with pytest.raises(ManifestError):
            verify_manifest_files(manifest, dataset_dir, required_filenames=["file1.zip", "file1.zip"])
        mock_compute.assert_not_called()


def test_compute_file_sha256_chunked(tmp_path: Path):
    p = tmp_path / "chunk.bin"
    content = b"A" * (1024 * 5 + 13)  # multi-chunk size
    p.write_bytes(content)
    
    computed_hash, bytes_processed = compute_file_sha256(p, chunk_size=1024)
    expected = hashlib.sha256(content).hexdigest()
    assert computed_hash == expected
    assert bytes_processed == len(content)

def test_verify_manifest_symlinked_dataset_root(tmp_path: Path):
    real_dir = tmp_path / "real_data"
    real_dir.mkdir()

    linked_dir = tmp_path / "linked_data"

    try:
        linked_dir.symlink_to(real_dir, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("Directory symlinks not supported")

    manifest_path = write_manifest_file(
        tmp_path,
        make_valid_manifest_dict()
    )
    manifest = load_manifest(manifest_path)

    with pytest.raises(DatasetNotFoundError):
        verify_manifest_files(manifest, linked_dir)