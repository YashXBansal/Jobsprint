"""Geographic name normalization utility implementing script-aware NFKD pipeline."""

import unicodedata
from app.services.geonames.exceptions import MalformedDatasetError


def _is_latin_base(char: str) -> bool:
    """Return True if the character is a Latin base letter using unicodedata.name()."""
    try:
        name = unicodedata.name(char, "")
        return "LATIN" in name
    except ValueError:
        return False


def normalize_geographic_name(name: str) -> str:
    """Normalize a geographic place name according to the script-aware frozen contract.

    Pipeline:
    1. Validate input type and length.
    2. NFKD decomposition -> casefold -> NFKD decomposition.
    3. Explicit preservation of ZWJ (U+200D) and ZWNJ (U+200C).
    4. Convert all whitespace (spaces, tabs, newlines, carriage returns) to ASCII spaces.
    5. Script-aware combining mark handling (Mn, Mc, Me):
       - Discard unattached marks (no preceding base).
       - Strip Mn marks attached to Latin bases (accent-insensitive matching).
       - Preserve Mc, Me, and non-Latin Mn marks attached to base characters.
    6. Replace Unicode punctuation (P) and symbol (S) characters with spaces.
    7. Handle remaining Control (C) categories.
    8. Collapse whitespace and strip leading/trailing edges.
    9. Validate final non-empty result, letter/number presence, and length.
    """
    if not isinstance(name, str):
        raise MalformedDatasetError(f"Invalid name type: {type(name)}. Expected string.")

    if len(name) > 120:
        raise MalformedDatasetError(
            f"Display name exceeds 120 character limit (length {len(name)})."
        )

    stripped = name.strip()
    if not stripped:
        raise MalformedDatasetError("Name cannot be empty or whitespace-only.")

    # Step 2: NFKD -> casefold -> NFKD
    nfkd_1 = unicodedata.normalize("NFKD", stripped)
    casefolded = nfkd_1.casefold()
    nfkd_2 = unicodedata.normalize("NFKD", casefolded)

    chars = []
    current_base_is_latin = False
    has_base = False

    for char in nfkd_2:
        code = ord(char)
        # 3. Explicit ZWJ (U+200D) and ZWNJ (U+200C) format control preservation
        if code in (0x200D, 0x200C):
            chars.append(char)
            continue

        # 4. Detect whitespace (spaces, tabs, newlines, carriage returns, etc.)
        if char.isspace():
            chars.append(" ")
            has_base = False
            current_base_is_latin = False
            continue

        category = unicodedata.category(char)
        # 5. Handle all Unicode Mark (M) categories (Mn, Mc, Me)
        if category.startswith("M"):
            if not has_base:
                # Discard unattached combining marks
                continue
            
            # If it's a non-spacing mark (Mn) on a Latin base, strip it for accent-insensitivity
            if category == "Mn" and current_base_is_latin:
                continue
            
            # Otherwise (Mc, Me, or non-Latin Mn), preserve attached mark
            chars.append(char)
            continue

        # 6. Replace Unicode punctuation (P) and symbol (S) characters with spaces
        if category.startswith("P") or category.startswith("S"):
            chars.append(" ")
            has_base = False
            current_base_is_latin = False
            continue

        # 7. Handle remaining Control (C) categories (discard format/control chars unless explicitly handled)
        if category.startswith("C"):
            has_base = False
            current_base_is_latin = False
            continue

        # Otherwise: Base character or other symbol/letter
        chars.append(char)
        has_base = True
        current_base_is_latin = _is_latin_base(char)

    processed = "".join(chars)

    # Step 8: Collapse whitespace and strip
    normalized = " ".join(processed.split())

    # Step 9: Validate output
    if not normalized:
        raise MalformedDatasetError(
            f"Normalization of name '{name}' resulted in an empty string."
        )

    # Ensure the normalized string contains at least one letter or number (prevents mark-only inputs)
    if not any(
        unicodedata.category(c).startswith("L") or unicodedata.category(c).startswith("N")
        for c in normalized
    ):
        raise MalformedDatasetError(
            f"Normalization of name '{name}' resulted in a mark/symbol-only string."
        )

    if len(normalized) > 120:
        raise MalformedDatasetError(
            f"Normalized name exceeds 120 character limit (length {len(normalized)}: '{normalized}')."
        )

    return normalized