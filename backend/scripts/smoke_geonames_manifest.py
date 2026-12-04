"""Standalone smoke-test script for GeoNames Manifest Infrastructure."""

import tempfile
import json
from pathlib import Path
from unittest.mock import patch
from app.services.geonames.manifest import (
    load_manifest,
    compute_file_sha256,
    verify_manifest_files,
)
from app.services.geonames.exceptions import (
    ManifestError,
    DatasetNotFoundError,
    ChecksumMismatchError,
)


def run_smoke_tests() -> None:
    print("Running GeoNames Manifest Infrastructure Standalone Smoke Tests...")

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # Create valid test file with multi-chunk content
        test_content = b"GeoNames verified dump content for testing integrity across multiple chunks."
        test_file = tmp_path / "countryInfo.txt"
        test_file.write_bytes(test_content)

        digest, size = compute_file_sha256(test_file, chunk_size=16)
        assert size == len(test_content)

        # 1. Valid Manifest & IPv6 URL support
        valid_data = {
            "schema_version": "1.0",
            "snapshot_id": "snapshot-2026-12",
            "retrieved_at": "2026-12-04T12:00:00Z",
            "files": {
                "countryInfo.txt": {
                    "source_url": "https://[2001:db8::1]/export/dump/countryInfo.txt",
                    "sha256": digest,
                    "size_bytes": size,
                }
            },
        }

        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(json.dumps(valid_data), encoding="utf-8")

        manifest = load_manifest(manifest_path)
        verified = verify_manifest_files(manifest, dataset_dir=tmp_path)
        assert "countryInfo.txt" in verified
        print(" [PASS] 1. Valid Manifest, IPv6 URL & Small-Chunk SHA-256 Verification")

        # 2. Malformed UTF-8 Manifest File
        with open(manifest_path, "wb") as bf:
            bf.write(b'{"schema_version": "1.0",\xff\xfe invalid utf8}')
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for malformed UTF-8")
        except ManifestError:
            print(" [PASS] 2. Malformed UTF-8 Manifest Rejected")

        # Restore valid manifest JSON (with standard domain)
        valid_data["files"]["countryInfo.txt"]["source_url"] = "https://download.geonames.org/export/dump/countryInfo.txt"
        manifest_path.write_text(json.dumps(valid_data), encoding="utf-8")

        # 3. Invalid Hostname in URL
        invalid_host_data = valid_data.copy()
        invalid_host_files = valid_data["files"].copy()
        invalid_host_files["countryInfo.txt"] = invalid_host_files["countryInfo.txt"].copy()
        invalid_host_files["countryInfo.txt"]["source_url"] = "https://bad_host_with_underscore.org/path.txt"
        invalid_host_data["files"] = invalid_host_files
        manifest_path.write_text(json.dumps(invalid_host_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for invalid hostname")
        except ManifestError:
            print(" [PASS] 3. Invalid Hostname Rejected")

        # 4. Invalid Port, Empty Port & Port 0 Rejection
        invalid_port_data = valid_data.copy()
        invalid_port_files = valid_data["files"].copy()
        invalid_port_files["countryInfo.txt"] = invalid_port_files["countryInfo.txt"].copy()
        invalid_port_files["countryInfo.txt"]["source_url"] = "https://download.geonames.org:99999/path.txt"
        invalid_port_data["files"] = invalid_port_files
        manifest_path.write_text(json.dumps(invalid_port_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for invalid port")
        except ManifestError:
            print(" [PASS] 4a. Out-of-Range Port Rejected")

        # Test explicitly empty / trailing colon port
        empty_port_files = invalid_port_files.copy()
        empty_port_files["countryInfo.txt"] = empty_port_files["countryInfo.txt"].copy()
        empty_port_files["countryInfo.txt"]["source_url"] = "https://download.geonames.org:/path.txt"
        invalid_port_data["files"] = empty_port_files
        manifest_path.write_text(json.dumps(invalid_port_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for empty port")
        except ManifestError:
            print(" [PASS] 4b. Empty Port Rejected")

        # Test IPv6 empty port
        ipv6_empty_port_files = invalid_port_files.copy()
        ipv6_empty_port_files["countryInfo.txt"] = ipv6_empty_port_files["countryInfo.txt"].copy()
        ipv6_empty_port_files["countryInfo.txt"]["source_url"] = "https://[2001:db8::1]:/path.txt"
        invalid_port_data["files"] = ipv6_empty_port_files
        manifest_path.write_text(json.dumps(invalid_port_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for IPv6 empty port")
        except ManifestError:
            print(" [PASS] 4c. IPv6 Empty Port Rejected")

        # Test Port 0 Rejection
        port_zero_files = invalid_port_files.copy()
        port_zero_files["countryInfo.txt"] = port_zero_files["countryInfo.txt"].copy()
        port_zero_files["countryInfo.txt"]["source_url"] = "https://download.geonames.org:0/path.txt"
        invalid_port_data["files"] = port_zero_files
        manifest_path.write_text(json.dumps(invalid_port_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for port 0")
        except ManifestError:
            print(" [PASS] 4d. Port 0 Rejected")

        # Restore valid manifest JSON
        manifest_path.write_text(json.dumps(valid_data), encoding="utf-8")

        # 5. Non-UTC Timestamp Rejected
        non_utc_data = valid_data.copy()
        non_utc_data["retrieved_at"] = "2026-12-04T12:00:00+05:30"
        manifest_path.write_text(json.dumps(non_utc_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for non-UTC timestamp")
        except ManifestError:
            print(" [PASS] 5. Non-UTC Timestamp Rejected")

        # Restore valid manifest JSON
        manifest_path.write_text(json.dumps(valid_data), encoding="utf-8")
        manifest = load_manifest(manifest_path)

        # 6. Missing File Detected
        test_file.unlink()
        try:
            verify_manifest_files(manifest, dataset_dir=tmp_path)
            raise AssertionError("Expected DatasetNotFoundError for missing file")
        except DatasetNotFoundError:
            print(" [PASS] 6. Missing File Detected")

        # Restore file
        test_file.write_bytes(test_content)

        # 7. Checksum Mismatch Detected
        bad_hash_data = valid_data.copy()
        bad_hash_files = valid_data["files"].copy()
        bad_hash_files["countryInfo.txt"] = bad_hash_files["countryInfo.txt"].copy()
        bad_hash_files["countryInfo.txt"]["sha256"] = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        bad_hash_data["files"] = bad_hash_files
        manifest_path.write_text(json.dumps(bad_hash_data), encoding="utf-8")
        bad_manifest = load_manifest(manifest_path)
        try:
            verify_manifest_files(bad_manifest, dataset_dir=tmp_path)
            raise AssertionError("Expected ChecksumMismatchError")
        except ChecksumMismatchError:
            print(" [PASS] 7. Checksum Mismatch Detected")

        # 8. Size Mismatch Detected
        bad_size_data = valid_data.copy()
        bad_size_files = valid_data["files"].copy()
        bad_size_files["countryInfo.txt"] = bad_size_files["countryInfo.txt"].copy()
        bad_size_files["countryInfo.txt"]["size_bytes"] = size + 50
        bad_size_data["files"] = bad_size_files
        manifest_path.write_text(json.dumps(bad_size_data), encoding="utf-8")
        bad_size_manifest = load_manifest(manifest_path)
        try:
            verify_manifest_files(bad_size_manifest, dataset_dir=tmp_path)
            raise AssertionError("Expected ChecksumMismatchError for size mismatch")
        except ChecksumMismatchError:
            print(" [PASS] 8. Size Mismatch Detected")

        # Restore valid manifest JSON
        manifest_path.write_text(json.dumps(valid_data), encoding="utf-8")

        # 9. Path Traversal Rejection
        traversal_data = {
            "schema_version": "1.0",
            "snapshot_id": "snapshot-2026-12",
            "retrieved_at": "2026-12-04T12:00:00Z",
            "files": {
                "../secret.txt": {
                    "source_url": "https://download.geonames.org/export/dump/secret.txt",
                    "sha256": digest,
                    "size_bytes": size,
                }
            },
        }
        manifest_path.write_text(json.dumps(traversal_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for path traversal")
        except ManifestError:
            print(" [PASS] 9. Path Traversal Filename Rejected")

        # Restore valid manifest JSON
        manifest_path.write_text(json.dumps(valid_data), encoding="utf-8")
        manifest = load_manifest(manifest_path)

        # 10. Invalid Dataset Directory Handled (Non-existent directory & Regular file supplied)
        non_existent_dir = tmp_path / "non_existent_subdir"
        try:
            verify_manifest_files(manifest, dataset_dir=non_existent_dir)
            raise AssertionError("Expected DatasetNotFoundError for non-existent directory")
        except DatasetNotFoundError:
            print(" [PASS] 10a. Non-Existent Dataset Directory Rejected")

        regular_file_as_dir = tmp_path / "regular_file.txt"
        regular_file_as_dir.write_text("I am a file", encoding="utf-8")
        try:
            verify_manifest_files(manifest, dataset_dir=regular_file_as_dir)
            raise AssertionError("Expected DatasetNotFoundError when dataset_dir is a file")
        except DatasetNotFoundError:
            print(" [PASS] 10b. Dataset Directory as Regular File Rejected")

        # 11. Duplicate JSON Keys Rejected
        dup_keys_json = '{"schema_version": "1.0", "schema_version": "1.0", "snapshot_id": "s1", "retrieved_at": "2026-12-04T12:00:00Z", "files": {}}'
        manifest_path.write_text(dup_keys_json, encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for duplicate keys")
        except ManifestError:
            print(" [PASS] 11. Duplicate JSON Keys Rejected")

        # 12. ZIP Entry Missing expected_members Rejected
        zip_missing_members_data = {
            "schema_version": "1.0",
            "snapshot_id": "snapshot-2026-12",
            "retrieved_at": "2026-12-04T12:00:00Z",
            "files": {
                "cities1000.zip": {
                    "source_url": "https://download.geonames.org/export/dump/cities1000.zip",
                    "sha256": digest,
                    "size_bytes": size,
                }
            },
        }
        manifest_path.write_text(json.dumps(zip_missing_members_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for ZIP missing expected_members")
        except ManifestError:
            print(" [PASS] 12. ZIP Entry Missing expected_members Rejected")

        # 13. Unknown Root Key Rejected
        unknown_root_data = valid_data.copy()
        unknown_root_data["bad_root_key"] = "x"
        manifest_path.write_text(json.dumps(unknown_root_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for unknown root key")
        except ManifestError:
            print(" [PASS] 13. Unknown Root Key Rejected")

        # 14. Unknown File-Entry Key Rejected
        unknown_entry_data = {
            "schema_version": "1.0",
            "snapshot_id": "snapshot-2026-12",
            "retrieved_at": "2026-12-04T12:00:00Z",
            "files": {
                "countryInfo.txt": {
                    "source_url": "https://download.geonames.org/export/dump/countryInfo.txt",
                    "sha256": digest,
                    "size_bytes": size,
                    "unknown_field": "invalid"
                }
            }
        }
        manifest_path.write_text(json.dumps(unknown_entry_data), encoding="utf-8")
        try:
            load_manifest(manifest_path)
            raise AssertionError("Expected ManifestError for unknown file entry key")
        except ManifestError:
            print(" [PASS] 14. Unknown File-Entry Key Rejected")

        # Restore valid manifest JSON
        manifest_path.write_text(json.dumps(valid_data), encoding="utf-8")
        manifest = load_manifest(manifest_path)

        # 15. Preflight Precedes Hashing Test (Undeclared file in required_filenames)
        extended_files_data = valid_data.copy()
        extended_files_data["files"]["other.txt"] = {
            "source_url": "https://download.geonames.org/export/dump/other.txt",
            "sha256": digest,
            "size_bytes": size,
        }
        manifest_path.write_text(json.dumps(extended_files_data), encoding="utf-8")
        extended_manifest = load_manifest(manifest_path)

        with patch("app.services.geonames.manifest.compute_file_sha256") as mock_compute:
            try:
                verify_manifest_files(
                    extended_manifest,
                    dataset_dir=tmp_path,
                    required_filenames=["countryInfo.txt", "undeclared_file.txt"],
                )
                raise AssertionError("Expected ManifestError for undeclared required filename")
            except ManifestError:
                mock_compute.assert_not_called()
                print(" [PASS] 15. Preflight Precedes Hashing Verified")

        # 16. Duplicate required filename test
        try:
            verify_manifest_files(
                extended_manifest,
                dataset_dir=tmp_path,
                required_filenames=["countryInfo.txt", "countryInfo.txt"],
            )
            raise AssertionError("Expected ManifestError for duplicate required filename")
        except ManifestError:
            print(" [PASS] 16. Duplicate Required Filename Rejected")

        # 17. Symlink Dataset File Rejection (Safe skip if OS doesn't support symlinks)
        manifest_path.write_text(json.dumps(valid_data), encoding="utf-8")
        manifest = load_manifest(manifest_path)
        symlink_target = tmp_path / "countryInfo.txt"
        symlink_path = tmp_path / "symlink_file.txt"
        try:
            symlink_path.symlink_to(symlink_target)
            symlink_manifest_data = {
                "schema_version": "1.0",
                "snapshot_id": "snapshot-2026-12",
                "retrieved_at": "2026-12-04T12:00:00Z",
                "files": {
                    "symlink_file.txt": {
                        "source_url": "https://download.geonames.org/export/dump/symlink_file.txt",
                        "sha256": digest,
                        "size_bytes": size,
                    }
                },
            }
            manifest_path.write_text(json.dumps(symlink_manifest_data), encoding="utf-8")
            symlink_manifest = load_manifest(manifest_path)
            try:
                verify_manifest_files(symlink_manifest, dataset_dir=tmp_path)
                raise AssertionError("Expected DatasetNotFoundError for symlink file")
            except DatasetNotFoundError:
                print(" [PASS] 17. Symlink Dataset File Rejected")
        except (OSError, NotImplementedError):
            print(" [SKIP] 17. Symlink creation not supported in this test environment")

    print("\nAll standalone GeoNames Manifest smoke tests passed successfully!")


if __name__ == "__main__":
    run_smoke_tests()