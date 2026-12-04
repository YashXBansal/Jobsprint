"""Standalone smoke-test script for GeoNames Streaming TSV and ZIP Readers."""

import tempfile
import zipfile
from pathlib import Path
from unittest.mock import patch
from app.services.geonames.readers import stream_tsv, stream_zip_tsv, validate_zip_archive
from app.services.geonames.exceptions import (
    ArchiveError,
    DatasetNotFoundError,
    MalformedDatasetError,
)


def run_smoke_tests() -> None:
    print("Running GeoNames Readers Standalone Smoke Tests...")

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # -------------------------------------------------------------
        # 1. Valid TSV Streaming (Comments, Blanks, CRLF, No Trailing Newline, Non-ASCII)
        # -------------------------------------------------------------
        tsv_content = (
            b"# This is a comment line\n"
            b"\n"  # blank line
            b"IN\tIndia\tNew Delhi\t1400000000\n"
            b"BR\tBrazil\tS\xc3\xa3o Paulo\t214000000\r\n"  # CRLF + Non-ASCII (São Paulo)
            b"DE\tGermany\tBerlin\t83000000"  # No trailing newline
        )
        tsv_file = tmp_path / "countries.txt"
        tsv_file.write_bytes(tsv_content)

        with stream_tsv(tsv_file, expected_cols=4, skip_comments=True, skip_blanks=True) as rows:
            parsed_rows = list(rows)
            assert len(parsed_rows) == 3
            assert parsed_rows[0] == (3, ["IN", "India", "New Delhi", "1400000000"])
            assert parsed_rows[1] == (4, ["BR", "Brazil", "São Paulo", "214000000"])
            assert parsed_rows[2] == (5, ["DE", "Germany", "Berlin", "83000000"])
        print(" [PASS] 1. Valid TSV Streaming (Comments, Blanks, CRLF, No Trailing Newline, Non-ASCII)")

        # -------------------------------------------------------------
        # 2. Empty TSV
        # -------------------------------------------------------------
        empty_tsv = tmp_path / "empty.txt"
        empty_tsv.write_bytes(b"")
        with stream_tsv(empty_tsv) as rows:
            assert list(rows) == []
        print(" [PASS] 2. Empty TSV Streaming")

        # 3. Column Count Mismatch
        bad_col_tsv = tmp_path / "bad_cols.txt"
        bad_col_tsv.write_bytes(b"A\tB\n")
        try:
            with stream_tsv(bad_col_tsv, expected_cols=3) as rows:
                list(rows)
            raise AssertionError("Expected MalformedDatasetError for column mismatch")
        except MalformedDatasetError:
            print(" [PASS] 3. Column Count Mismatch Detected")

        # 4. Invalid UTF-8 TSV
        bad_utf8_tsv = tmp_path / "bad_utf8.txt"
        bad_utf8_tsv.write_bytes(b"US\tUnited States\t\xff\xfe\n")
        try:
            with stream_tsv(bad_utf8_tsv) as rows:
                list(rows)
            raise AssertionError("Expected MalformedDatasetError for invalid UTF-8")
        except MalformedDatasetError:
            print(" [PASS] 4. Invalid UTF-8 TSV Detected")

        # -------------------------------------------------------------
        # 5. Valid ZIP Archive & ZIP-TSV Streaming
        # -------------------------------------------------------------
        zip_path = tmp_path / "cities1000.zip"
        inner_content = b"1\tBengaluru\t1277333\n2\tDelhi\t1273294\n"
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("cities1000.txt", inner_content)
            zf.writestr("readme.txt", b"Auxiliary doc file")  # Valid unexpected flat member

        # Validate ZIP archive explicitly via standalone public validator
        validate_zip_archive(zip_path, expected_members=["cities1000.txt"])

        with stream_zip_tsv(zip_path, "cities1000.txt", expected_members=["cities1000.txt"], expected_cols=3) as rows:
            zip_rows = list(rows)
            assert len(zip_rows) == 2
            assert zip_rows[0] == (1, ["1", "Bengaluru", "1277333"])
            assert zip_rows[1] == (2, ["2", "Delhi", "1273294"])
        print(" [PASS] 5. Valid ZIP Validation & Streaming (with auxiliary flat member)")

        # 6. Undeclared Requested ZIP Member
        try:
            with stream_zip_tsv(zip_path, "readme.txt", expected_members=["cities1000.txt"]):
                pass
            raise AssertionError("Expected ArchiveError for undeclared requested member")
        except ArchiveError:
            print(" [PASS] 6. Undeclared Requested ZIP Member Rejected")

        # 7. Missing Declared Member in ZIP
        missing_mem_zip = tmp_path / "missing_mem.zip"
        with zipfile.ZipFile(missing_mem_zip, "w") as zf:
            zf.writestr("other.txt", b"data")
        try:
            validate_zip_archive(missing_mem_zip, expected_members=["cities1000.txt"])
            raise AssertionError("Expected ArchiveError for missing declared member")
        except ArchiveError:
            print(" [PASS] 7. Missing Declared ZIP Member Detected")

        # 8. Unsafe Nested Archive Path / Traversal in ZIP
        unsafe_zip = tmp_path / "unsafe.zip"
        with zipfile.ZipFile(unsafe_zip, "w") as zf:
            zf.writestr("../passwd", b"root:x")
        try:
            validate_zip_archive(unsafe_zip, expected_members=["../passwd"])
            raise AssertionError("Expected ArchiveError for unsafe traversal path")
        except ArchiveError:
            print(" [PASS] 8. Unsafe Nested Archive Path Rejected")

        # 9a. Duplicate Expected Members Validation
        try:
            validate_zip_archive(zip_path, expected_members=["cities1000.txt", "cities1000.txt"])
            raise AssertionError("Expected ArchiveError for duplicate expected members")
        except ArchiveError:
            print(" [PASS] 9a. Duplicate Expected Members Rejected")

        # 9b. Real Duplicate Archive Members in ZIP
        duplicate_zip_path = tmp_path / "duplicate_entries.zip"
        with zipfile.ZipFile(duplicate_zip_path, "w", zipfile.ZIP_STORED) as zf:
            zf.writestr("duplicate.txt", b"row1\n")
            zf.writestr("duplicate.txt", b"row2\n")

        try:
            validate_zip_archive(duplicate_zip_path, expected_members=["duplicate.txt"])
            raise AssertionError("Expected ArchiveError for duplicate archive members")
        except ArchiveError:
            print(" [PASS] 9b. Real Duplicate Archive Members Rejected")

        # 10. Corrupt ZIP (Invalid Header & Real CRC Mismatch via testzip())
        corrupt_zip = tmp_path / "corrupt.zip"
        corrupt_zip.write_bytes(b"PK\x03\x04" + b"\x00" * 100)
        try:
            validate_zip_archive(corrupt_zip, expected_members=["any.txt"])
            raise AssertionError("Expected ArchiveError for corrupt ZIP header")
        except ArchiveError:
            print(" [PASS] 10a. Corrupt ZIP Header Detected")

        # Real CRC mismatch test using same-length replacement
        crc_zip = tmp_path / "crc_mismatch.zip"
        with zipfile.ZipFile(crc_zip, "w", zipfile.ZIP_STORED) as zf:
            zf.writestr("data.txt", b"Original content here!")
        
        zip_bytes = crc_zip.read_bytes()
        corrupted_bytes = zip_bytes.replace(b"Original", b"Corrupt!")
        crc_zip.write_bytes(corrupted_bytes)
        
        assert zipfile.is_zipfile(crc_zip)
        try:
            validate_zip_archive(crc_zip, expected_members=["data.txt"])
            raise AssertionError("Expected ArchiveError for CRC mismatch via testzip()")
        except ArchiveError:
            print(" [PASS] 10b. Real CRC Mismatch / testzip() Integrity Check Verified")

        # 11. Invalid UTF-8 Inside ZIP
        bad_utf8_zip = tmp_path / "bad_utf8_zip.zip"
        with zipfile.ZipFile(bad_utf8_zip, "w") as zf:
            zf.writestr("bad.txt", b"col1\tcol2\t\xff\xfe\n")
        try:
            with stream_zip_tsv(bad_utf8_zip, "bad.txt", expected_members=["bad.txt"]) as rows:
                list(rows)
            raise AssertionError("Expected MalformedDatasetError for invalid UTF-8 inside ZIP")
        except MalformedDatasetError:
            print(" [PASS] 11. Invalid UTF-8 Inside ZIP Detected")

        # 12a. TSV Deterministic Resource Cleanup & Early Exit Assertion
        opened_files = []
        original_open = open

        def tracking_open(*args, **kwargs):
            f = original_open(*args, **kwargs)
            opened_files.append(f)
            return f

        with patch("builtins.open", side_effect=tracking_open):
            with stream_tsv(tsv_file, expected_cols=4) as rows:
                for _, _ in rows:
                    break  # Early exit

        assert opened_files, "Expected file to be opened"
        assert opened_files[0].closed, "Expected TSV file handle to be closed after early exit"
        print(" [PASS] 12a. TSV Deterministic Resource Cleanup Verified")

        # 12b. ZIP Deterministic Resource Cleanup & Handle Closure Assertion (Targeting requested stream via testzip preflight tracking)
        captured_archives = []
        captured_members = []
        real_zip_init = zipfile.ZipFile.__init__
        real_zip_open = zipfile.ZipFile.open

        def patched_zip_init(self, *args, **kwargs):
            real_zip_init(self, *args, **kwargs)
            captured_archives.append(self)

        def patched_zip_open(self, name, *args, **kwargs):
            m = real_zip_open(self, name, *args, **kwargs)
            captured_members.append((name, m))
            return m

        with patch.object(zipfile.ZipFile, "__init__", patched_zip_init), \
             patch.object(zipfile.ZipFile, "open", patched_zip_open):
            with stream_zip_tsv(zip_path, "cities1000.txt", expected_members=["cities1000.txt"]) as rows:
                for _, _ in rows:
                    break  # Early exit

        assert captured_archives, "Expected ZipFile instance to be captured"
        assert captured_members, "Expected ZIP member stream(s) to be captured"

        target_member_streams = [m for name, m in captured_members if name == "cities1000.txt"]
        assert len(target_member_streams) >= 2, "Expected at least preflight testzip stream and requested stream"
        requested_stream = target_member_streams[-1]
        assert requested_stream.closed, "Expected requested ZIP member stream to be closed after context exit"
        for _, m in captured_members:
            assert m.closed, "Expected all captured member streams to be closed"
        assert captured_archives[0].fp is None, "Expected ZipFile archive handle to be closed (fp is None)"
        print(" [PASS] 12b. ZIP Deterministic Resource Cleanup & Handle Closure Verified")

        # 13. Caller-side Exception Propagation Tests
        try:
            with stream_tsv(tsv_file, expected_cols=4) as rows:
                raise ValueError("Caller TSV processing error")
        except ValueError as e:
            assert str(e) == "Caller TSV processing error"
            print(" [PASS] 13a. Caller-side TSV exception propagated unchanged")

        try:
            with stream_zip_tsv(zip_path, "cities1000.txt", expected_members=["cities1000.txt"]) as rows:
                raise ValueError("Caller ZIP processing error")
        except ValueError as e:
            assert str(e) == "Caller ZIP processing error"
            print(" [PASS] 13b. Caller-side ZIP exception propagated unchanged")

    print("\nAll standalone GeoNames Readers smoke tests passed successfully!")


if __name__ == "__main__":
    run_smoke_tests()