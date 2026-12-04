"""Comprehensive automated pytest suite for script-aware geographic name normalization."""

import unicodedata
import pytest
from app.services.geonames.normalization import normalize_geographic_name
from app.services.geonames.exceptions import MalformedDatasetError


def test_normalize_geographic_name_valid():
    """Test valid normalization across accents, Indic (Devanagari, Bengali), Greek, Cyrillic scripts, and ligatures."""
    assert normalize_geographic_name("München") == "munchen"
    assert normalize_geographic_name("São Paulo") == "sao paulo"
    assert normalize_geographic_name("Łódź") == "łodz"
    assert normalize_geographic_name("दिल्ली") == "दिल्ली"          # Devanagari with Mc/Mn vowel signs preserved
    assert normalize_geographic_name("नई दिल्ली") == "नई दिल्ली"
    assert normalize_geographic_name("ঢাকা") == "ঢাকা"             # Bengali script preserved
    assert normalize_geographic_name("Ελλάδα") == unicodedata.normalize("NFKD", "ελλάδα")  # Greek lowercase NFKD
    assert normalize_geographic_name("Ки́ев") == "ки́ев"    # Cyrillic lowercase with combining acute preserved
    assert normalize_geographic_name("  New   York \n ") == "new york"
    assert normalize_geographic_name("ﬃ") == "ffi"


def test_normalize_geographic_name_enclosing_mark():
    """Test that enclosing marks (Me) are preserved even on Latin bases."""
    enclosing = "a\u20dd"
    assert normalize_geographic_name(enclosing) == unicodedata.normalize("NFKD", enclosing)


def test_normalize_geographic_name_post_normalization_expansion():
    """Test that names expanding past 120 characters post-normalization raise MalformedDatasetError."""
    expanded_input = "\ufb03" * 41  # 41 ligatures expand to 123 characters under NFKD
    assert len(expanded_input) == 41
    with pytest.raises(MalformedDatasetError, match="Normalized name exceeds 120 character limit"):
        normalize_geographic_name(expanded_input)


def test_normalize_geographic_name_whitespace_handling():
    """Test internal tabs, newlines, carriage returns, and mixed whitespace conversion to ASCII spaces."""
    assert normalize_geographic_name("New\tYork") == "new york"
    assert normalize_geographic_name("New\nYork") == "new york"
    assert normalize_geographic_name("New\r\nYork") == "new york"
    assert normalize_geographic_name("New\t \n York") == "new york"


def test_normalize_geographic_name_devanagari_virama_zwj_zwnj():
    """Test actual Devanagari sequences containing virama and ZWJ/ZWNJ preservation."""
    zwj_text = "क्\u200dष"
    zwnj_text = "क्\u200cष"
    assert normalize_geographic_name(zwj_text) == zwj_text
    assert normalize_geographic_name(zwnj_text) == zwnj_text


def test_normalize_geographic_name_multiple_latin_marks():
    """Test multiple combining marks attached to a single Latin base letter are stripped."""
    # 'a' + combining acute (U+0301) + combining tilde (U+0303)
    multi_accent = "a\u0301\u0303"
    assert normalize_geographic_name(multi_accent) == "a"


def test_normalize_geographic_name_compatibility_and_punctuation():
    """Test handling of compatibility characters, punctuation, and symbols."""
    assert normalize_geographic_name("St. John's") == "st john s"
    assert normalize_geographic_name("A-B_C") == "a b c"
    assert normalize_geographic_name("Ｔｏｋｙｏ") == "tokyo"


def test_normalize_geographic_name_empty_symbols_or_marks_raises():
    """Test that empty strings, whitespace, symbol-only, and unattached mark inputs raise MalformedDatasetError."""
    with pytest.raises(MalformedDatasetError):
        normalize_geographic_name("")

    with pytest.raises(MalformedDatasetError):
        normalize_geographic_name("   \t\n  ")

    with pytest.raises(MalformedDatasetError):
        normalize_geographic_name("!@#$%^&*()")

    with pytest.raises(MalformedDatasetError):
        normalize_geographic_name("\u0301\u0303")


def test_normalize_geographic_name_non_string_raises():
    """Test that non-string inputs raise MalformedDatasetError."""
    with pytest.raises(MalformedDatasetError):
        normalize_geographic_name(123)  # type: ignore


def test_normalize_geographic_name_idempotency():
    """Test that normalization is strictly idempotent: f(f(x)) == f(x)."""
    samples = ["München", "दिल्ली", "नई दिल्ली", "ঢাকা", "Ελλάδα", "Ки́ев", "St. John's", "Łódź", "Tokyo", "New\tYork"]
    for sample in samples:
        once = normalize_geographic_name(sample)
        twice = normalize_geographic_name(once)
        assert once == twice


def test_normalize_geographic_name_length_boundaries():
    """Test exact 120-character limit boundary (pass) versus 121 characters (raise)."""
    valid_120 = "a" * 120
    assert normalize_geographic_name(valid_120) == valid_120

    invalid_121 = "a" * 121
    with pytest.raises(MalformedDatasetError, match="exceeds 120 character limit"):
        normalize_geographic_name(invalid_121)

    assert len(normalize_geographic_name(valid_120)) == 120