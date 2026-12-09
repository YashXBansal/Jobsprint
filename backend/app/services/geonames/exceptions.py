"""Custom exception hierarchy for GeoNames dataset infrastructure."""


class GeographicDatasetError(Exception):
    """Base exception for all GeoNames dataset infrastructure errors."""

    pass


class ManifestError(GeographicDatasetError):
    """Raised when the dataset manifest is missing, malformed, invalid, or incomplete."""

    pass


class DatasetNotFoundError(GeographicDatasetError):
    """Raised when a required declared dataset file is missing from disk."""

    pass


class ChecksumMismatchError(GeographicDatasetError):
    """Raised when a file's actual SHA-256 checksum or size differs from manifest expectations."""

    pass


class ArchiveError(GeographicDatasetError):
    """Raised when a ZIP archive is invalid, missing expected members, contains duplicates, or fails to read."""

    pass


class MalformedDatasetError(GeographicDatasetError):
    """Raised when parsing fails due to invalid UTF-8, CSV errors, malformed TSV rows, or incorrect column counts."""

    pass

class PersistenceConflictError(GeographicDatasetError):
    """Raised when an incoming geographic record conflicts with existing database identities."""

    pass


class DistrictInsertionNotAuthorizedError(PersistenceConflictError):
    """Raised whenever automatic Admin2 district insertion is requested; persistence is prohibited."""

    pass
