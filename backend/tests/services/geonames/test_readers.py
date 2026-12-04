"""Comprehensive automated pytest regression suite for GeoNames TSV and ZIP Reader infrastructure."""

import tempfile
import zipfile
import warnings
from pathlib import Path
from unittest.mock import patch
import pytest

from app.services.geonames.readers import (
    stream_tsv,
    stream_zip_tsv,
    validate_zip_archive,
)
from app.services.geonames.exceptions import (
    ArchiveError,
    DatasetNotFoundError,
    MalformedDatasetError,
)


def test_stream_tsv_valid_and_filtering(tmp_path: Path):
    """Test valid TSV streaming with comment, blank, CRLF, non-ASCII, and no-trailing-newline handling."""
    tsv_content = (
        b"# Comment line\n"
        b"\n"  # blank line
        b"IN\tIndia\tNew Delhi\t1400000000\n"
        b"BR\tBrazil\tS\xc3\xa3o Paulo\t214000000\r\n"  # CRLF + non-ASCII (São Paulo)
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


def test_stream_tsv_disabled_filtering(tmp_path: Path):
    """Test that disabling comment and blank filtering preserves comments and blanks."""
    tsv_content = b"# Comment\n\nData\tRow\n"
    tsv_file = tmp_path / "filter.txt"
    tsv_file.write_bytes(tsv_content)

    with stream_tsv(tsv_file, skip_comments=False, skip_blanks=False) as rows:
        parsed_rows = list(rows)
        assert len(parsed_rows) == 3
        assert parsed_rows[0] == (1, ["# Comment"])
        assert parsed_rows[1] == (2, [])
        assert parsed_rows[2] == (3, ["Data", "Row"])


def test_stream_tsv_empty(tmp_path: Path):
    empty_file = tmp_path / "empty.txt"
    empty_file.write_bytes(b"")
    with stream_tsv(empty_file) as rows:
        assert list(rows) == []


def test_stream_tsv_column_mismatch(tmp_path: Path):
    tsv_file = tmp_path / "bad.txt"
    tsv_file.write_bytes(b"col1\tcol2\n")
    with pytest.raises(MalformedDatasetError) as exc_info:
        with stream_tsv(tsv_file, expected_cols=3) as rows:
            list(rows)
    err_msg = str(exc_info.value)
    assert "line 1" in err_msg
    assert "bad.txt" in err_msg


def test_stream_tsv_invalid_utf8(tmp_path: Path):
    tsv_file = tmp_path / "utf8.txt"
    tsv_file.write_bytes(b"US\tUnited States\t\xff\xfe\n")
    with pytest.raises(MalformedDatasetError):
        with stream_tsv(tsv_file) as rows:
            list(rows)


def test_validate_and_stream_zip_valid(tmp_path: Path):
    zip_path = tmp_path / "cities.zip"
    inner_content = b"1\tBengaluru\t1277333\n2\tDelhi\t1273294\n"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("cities.txt", inner_content)
        zf.writestr("readme.txt", b"Auxiliary flat file")

    validate_zip_archive(zip_path, expected_members=["cities.txt"])

    with stream_zip_tsv(zip_path, "cities.txt", expected_members=["cities.txt"], expected_cols=3) as rows:
        zip_rows = list(rows)
        assert len(zip_rows) == 2
        assert zip_rows[0] == (1, ["1", "Bengaluru", "1277333"])
        assert zip_rows[1] == (2, ["2", "Delhi", "1273294"])


@pytest.mark.parametrize("expected_members,error_type", [
    ([], ArchiveError),                               # Empty collection
    ("cities.txt", ArchiveError),                     # Incorrectly typed (string instead of iterable)
    (["cities.txt", "cities.txt"], ArchiveError),     # Duplicate expected members
])
def test_expected_members_validation_edge_cases(tmp_path: Path, expected_members, error_type):
    zip_path = tmp_path / "test.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("cities.txt", b"data")

    with pytest.raises(error_type):
        validate_zip_archive(zip_path, expected_members=expected_members)


def test_zip_undeclared_member(tmp_path: Path):
    zip_path = tmp_path / "test.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("cities.txt", b"data")
        zf.writestr("readme.txt", b"docs")

    with pytest.raises(ArchiveError):
        with stream_zip_tsv(zip_path, "readme.txt", expected_members=["cities.txt"]):
            pass


def test_zip_missing_declared_member(tmp_path: Path):
    zip_path = tmp_path / "test.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("other.txt", b"data")

    with pytest.raises(ArchiveError):
        validate_zip_archive(zip_path, expected_members=["cities.txt"])


@pytest.mark.parametrize("unsafe_name", [
    "../escape.txt",
    "/absolute.txt",
    "sub/file.txt",
    "sub\\file.txt",
])
def test_zip_unsafe_member_path(tmp_path: Path, unsafe_name: str):
    zip_path = tmp_path / "unsafe.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(unsafe_name, b"data")

    with pytest.raises(ArchiveError):
        validate_zip_archive(zip_path, expected_members=[unsafe_name])


def test_zip_duplicate_archive_members_warning_capture(tmp_path: Path):
    """Test duplicate archive member detection, capturing the local zipfile UserWarning."""
    zip_path = tmp_path / "dupe_archive.zip"
    with pytest.warns(UserWarning, match="Duplicate name"):
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_STORED) as zf:
            zf.writestr("file.txt", b"row1\n")
            zf.writestr("file.txt", b"row2\n")

    with pytest.raises(ArchiveError):
        validate_zip_archive(zip_path, expected_members=["file.txt"])


def test_zip_crc_corruption(tmp_path: Path):
    zip_path = tmp_path / "crc.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_STORED) as zf:
        zf.writestr("data.txt", b"Original content here!")

    zip_bytes = zip_path.read_bytes()
    corrupted = zip_bytes.replace(b"Original", b"Corrupt!")
    zip_path.write_bytes(corrupted)

    with pytest.raises(ArchiveError):
        validate_zip_archive(zip_path, expected_members=["data.txt"])


def test_zip_invalid_utf8(tmp_path: Path):
    zip_path = tmp_path / "bad_utf8.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("bad.txt", b"col1\tcol2\t\xff\xfe\n")

    with pytest.raises(MalformedDatasetError):
        with stream_zip_tsv(zip_path, "bad.txt", expected_members=["bad.txt"]) as rows:
            list(rows)


def test_stream_tsv_resource_cleanup_and_exception_propagation(tmp_path: Path):
    tsv_file = tmp_path / "cleanup.txt"
    tsv_file.write_bytes(b"A\tB\nC\tD\n")

    # 1. Early exit cleanup tracking
    opened_files_early = []
    original_open = open

    def tracking_open_early(*args, **kwargs):
        f = original_open(*args, **kwargs)
        opened_files_early.append(f)
        return f

    with patch("builtins.open", side_effect=tracking_open_early):
        with stream_tsv(tsv_file, expected_cols=2) as rows:
            for _, _ in rows:
                break

    assert opened_files_early, "Expected file to be opened"
    assert opened_files_early[0].closed, "Expected TSV file handle to be closed after early exit"

    # 2. Caller-side exception propagation & separate cleanup tracking
    opened_files_exc = []

    def tracking_open_exc(*args, **kwargs):
        f = original_open(*args, **kwargs)
        opened_files_exc.append(f)
        return f

    with patch("builtins.open", side_effect=tracking_open_exc):
        with pytest.raises(ValueError, match="App error"):
            with stream_tsv(tsv_file, expected_cols=2) as rows:
                raise ValueError("App error")

    assert opened_files_exc, "Expected file to be opened during exception test"
    assert opened_files_exc[0].closed, "Expected TSV file handle to be closed even when caller raises exception"


def test_stream_zip_tsv_resource_cleanup_and_exception_propagation(tmp_path: Path):
    zip_path = tmp_path / "cleanup.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("data.txt", b"1\t2\n3\t4\n")

    real_init = zipfile.ZipFile.__init__
    real_open = zipfile.ZipFile.open

    # 1. Early exit cleanup tracking
    captured_archives_early = []
    captured_members_early = []

    def patched_init_early(self, *args, **kwargs):
        real_init(self, *args, **kwargs)
        captured_archives_early.append(self)

    def patched_open_early(self, name, *args, **kwargs):
        m = real_open(self, name, *args, **kwargs)
        captured_members_early.append((name, m))
        return m

    with patch.object(zipfile.ZipFile, "__init__", patched_init_early), \
         patch.object(zipfile.ZipFile, "open", patched_open_early):
        with stream_zip_tsv(zip_path, "data.txt", expected_members=["data.txt"]) as rows:
            for _, _ in rows:
                break

    assert captured_archives_early, "Expected ZipFile instance to be captured"
    target_streams_early = [m for name, m in captured_members_early if name == "data.txt"]
    assert len(target_streams_early) >= 2
    assert target_streams_early[-1].closed, "Expected requested ZIP member stream to be closed"
    for _, m in captured_members_early:
        assert m.closed, "Expected all captured member streams to be closed"
    assert captured_archives_early[0].fp is None, "Expected ZipFile handle closed (fp is None)"

    # 2. Caller-side exception propagation & separate cleanup tracking
    captured_archives_exc = []
    captured_members_exc = []

    def patched_init_exc(self, *args, **kwargs):
        real_init(self, *args, **kwargs)
        captured_archives_exc.append(self)

    def patched_open_exc(self, name, *args, **kwargs):
        m = real_open(self, name, *args, **kwargs)
        captured_members_exc.append((name, m))
        return m

    with patch.object(zipfile.ZipFile, "__init__", patched_init_exc), \
         patch.object(zipfile.ZipFile, "open", patched_open_exc):
        with pytest.raises(ValueError, match="Zip app error"):
            with stream_zip_tsv(zip_path, "data.txt", expected_members=["data.txt"]) as rows:
                raise ValueError("Zip app error")

    assert captured_archives_exc, "Expected ZipFile instance to be captured during exception test"
    assert captured_archives_exc[0].fp is None, "Expected ZipFile handle closed even when caller raises exception"
    assert captured_members_exc, "Expected member streams to be captured during exception test"
    for _, m in captured_members_exc:
        assert m.closed, "Expected all captured member streams to be closed even when caller raises exception"

def test_validate_zip_missing_archive(tmp_path: Path):
    missing_zip = tmp_path / "missing.zip"

    with pytest.raises(DatasetNotFoundError):
        validate_zip_archive(
            missing_zip,
            expected_members=["cities.txt"]
        )