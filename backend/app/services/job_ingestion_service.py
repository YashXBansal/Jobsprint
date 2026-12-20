from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
from enum import Enum
from typing import Any, Callable, Optional
import uuid

from sqlalchemy import asc, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.models.job import (
    Job,
    JobSource,
    JobSourcePosting,
    JobSourcePostingLocation,
    JobSourcePostingRemoteEligibility,
)
from app.schemas.job import (
    JobIngestRequest,
    JobIngestResponse,
    JobSourcePostingSummary,
    JobSourceSummary,
    JobSummary,
)
from app.services.connectors.ashby import AshbyConnector
from app.services.connectors.base import (
    BaseConnector,
    ConnectorError,
    ConnectorSourceConfig,
    ConnectorValidationError,
    RawJobPosting,
)
from app.services.connectors.greenhouse import GreenhouseConnector
from app.services.connectors.lever import LeverConnector
from app.services.entry_level_classifier import EntryLevelClassifier
from app.services.job_normalizer import JobNormalizer, html_to_plain_text
from app.services.source_execution_lease_service import (
    LeaseGrant,
    SourceExecutionLeaseService,
    SourceLeaseLostError,
    SourceLeaseValidationError,
)
from app.services.job_url_resolver import ResolvedJobUrl, resolve_job_url

MAX_CONCURRENCY_RETRIES = 2
CONTENT_HASH_VERSION = "v1"
NORMALIZED_SNAPSHOT_VERSION = "v1"
DEFAULT_API_REGION = "global"
DEDUPE_KEY_MAX_LENGTH = 128

VALID_REMOTE_TYPES = {"onsite_only", "hybrid", "fully_remote", "unknown"}
VALID_SCOPE_TYPES = {"none", "worldwide", "country_list", "region_list", "unknown"}
VALID_CLASSIFICATIONS = {"likely_entry_level", "not_entry_level", "unknown", "needs_review"}


class JobIngestionError(Exception):
    """Base error for job ingestion failures."""


class UnsupportedOrInvalidJobUrlError(JobIngestionError):
    """Raised when the submitted URL cannot be resolved or is unsupported."""


class AtsRetrievalError(JobIngestionError):
    """Raised when fetching job data from an ATS connector fails."""


class MissingCompanyNameError(JobIngestionError):
    """Raised when no reliable authoritative company name can be determined."""


class PostingNormalizationError(JobIngestionError):
    """Raised when normalizing or classifying an ATS posting fails."""


class PostingIdentityConflictError(JobIngestionError):
    """Raised when identity lookups conflict or duplicate/conflicting records occur."""


class IngestionPersistenceError(JobIngestionError):
    """Raised when database persistence fails or rolls back."""


class SourceInactiveError(JobIngestionError):
    """Operator deactivated the source during discovery."""


class SourceConfigurationChangedError(PostingNormalizationError):
    """Registered source identity differs from the immutable snapshot."""


class LeaseServiceNotConfiguredError(JobIngestionError):
    """Discovery persistence called without a configured lease service."""


class PersistenceDisposition(str, Enum):
    INSERTED = "inserted"
    UPDATED = "updated"
    SKIPPED = "skipped"


@dataclass(frozen=True)
class DiscoveredPostingResult:
    disposition: PersistenceDisposition
    job_id: uuid.UUID
    posting_id: uuid.UUID
    source_id: uuid.UUID


@dataclass(frozen=True)
class _PreparedIngestion:
    resolved: Optional[ResolvedJobUrl]
    raw_posting: RawJobPosting
    normalized: Any
    classification: Any
    source_config: ConnectorSourceConfig
    company_name: str
    api_region: str
    canonical_url: str
    external_job_id: Optional[str]
    dedupe_key: str
    content_hash: str
    normalized_snapshot: dict[str, Any]
    fetched_at: datetime


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _has_meaningful_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _has_meaningful_html(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip()) and html_to_plain_text(value) is not None


def _clean_optional_str(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped if stripped else None


def _normalize_api_region(region: Optional[str]) -> str:
    cleaned = _clean_optional_str(region)
    return cleaned.lower() if cleaned else DEFAULT_API_REGION


def _column_max_length(model_cls: Any, attr_name: str) -> Optional[int]:
    col = getattr(model_cls, "__table__", None)
    if col is None or attr_name not in col.columns:
        return None
    col_type = col.columns[attr_name].type
    return getattr(col_type, "length", None)


def _validate_max_length(
    value: Optional[str],
    *,
    field_label: str,
    max_length: Optional[int],
    error_cls: type[JobIngestionError] = PostingNormalizationError,
) -> Optional[str]:
    if value is None or max_length is None:
        return value
    if len(value) > max_length:
        raise error_cls(
            f"{field_label} exceeds maximum length of {max_length} characters (got {len(value)})."
        )
    return value


def _require_max_length(
    value: str,
    *,
    field_label: str,
    max_length: Optional[int],
    error_cls: type[JobIngestionError] = PostingNormalizationError,
) -> str:
    if max_length is not None and len(value) > max_length:
        raise error_cls(
            f"{field_label} exceeds maximum length of {max_length} characters (got {len(value)})."
        )
    return value


def _finalize_dedupe_key(raw_key: Optional[str]) -> str:
    cleaned = _clean_optional_str(raw_key)
    if cleaned is None:
        raise PostingNormalizationError("Normalized posting is missing a required dedupe_key.")
    limit = _column_max_length(Job, "dedupe_key") or DEDUPE_KEY_MAX_LENGTH
    if len(cleaned) <= limit:
        return cleaned
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest()


def _resolve_external_job_id(
    *,
    provider: str,
    normalized: Any,
    raw_posting: RawJobPosting,
    resolved: ResolvedJobUrl,
) -> Optional[str]:
    if (provider or "").strip().lower() == "ashby":
        return None
    for candidate in (
        getattr(normalized, "external_job_id", None),
        getattr(raw_posting, "external_job_id", None),
        getattr(resolved, "external_job_id", None),
    ):
        cleaned = _clean_optional_str(candidate)
        if cleaned is not None:
            return cleaned
    return None


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise PostingNormalizationError(f"Non-finite float in JSON payload: {value!r}")
        return float(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise PostingNormalizationError(f"Non-finite Decimal in JSON payload: {value!r}")
        return format(value, "f")
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, set):
        return sorted(_json_safe(item) for item in value)
    raise PostingNormalizationError(
        f"Unsupported value type in JSON payload: {type(value).__name__}"
    )


def _canonical_json(payload: dict[str, Any]) -> str:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def _compute_content_hash(snapshot: dict[str, Any]) -> str:
    encoded = _canonical_json(snapshot).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _to_decimal_confidence(raw_confidence: Any) -> Optional[Decimal]:
    if raw_confidence is None:
        return None
    if isinstance(raw_confidence, Decimal):
        dec = raw_confidence
    else:
        try:
            dec = Decimal(str(raw_confidence))
        except (InvalidOperation, ValueError, TypeError) as exc:
            raise PostingNormalizationError(
                f"Invalid classifier confidence value: {raw_confidence!r}"
            ) from exc
    if not dec.is_finite():
        raise PostingNormalizationError(
            f"Non-finite classifier confidence value: {raw_confidence!r}"
        )
    return dec


def _extract_classification_label(classification: Any) -> str:
    label = (
        getattr(classification, "entry_level_classification", None)
        or getattr(classification, "classification", None)
        or getattr(classification, "label", None)
    )
    cleaned = _clean_optional_str(label)
    if not cleaned:
        raise PostingNormalizationError("Classifier output is missing entry_level_classification.")
    normalized_label = cleaned.lower()
    if normalized_label not in VALID_CLASSIFICATIONS:
        raise PostingNormalizationError(
            f"Unsupported entry_level_classification value: {label!r}"
        )
    return normalized_label


def _extract_classification_reason(classification: Any) -> Optional[str]:
    reason = getattr(classification, "entry_level_reason", None)
    if reason is None:
        reason = getattr(classification, "reason", None)
    return _clean_optional_str(reason)


def _extract_classification_confidence(classification: Any) -> Optional[Decimal]:
    conf = getattr(classification, "entry_level_confidence", None)
    if conf is None:
        conf = getattr(classification, "confidence", None)
    return _to_decimal_confidence(conf)


def _build_normalized_snapshot(
    *,
    normalized: Any,
    canonical_url: str,
    company_name: str,
    external_job_id: Optional[str],
    dedupe_key: str,
    classification_label: str,
    classification_reason: Optional[str],
    classification_confidence: Optional[Decimal],
) -> dict[str, Any]:
    raw_snapshot = {
        "schema_version": NORMALIZED_SNAPSHOT_VERSION,
        "title": getattr(normalized, "title", None),
        "normalized_title": getattr(normalized, "normalized_title", None),
        "company_name": company_name,
        "description_html": getattr(normalized, "description_html", None),
        "description_text": getattr(normalized, "description_text", None),
        "location_raw": getattr(normalized, "location_raw", None),
        "location_normalized": getattr(normalized, "location_normalized", None),
        "employment_type": getattr(normalized, "employment_type", None),
        "workplace_type": getattr(normalized, "workplace_type", None),
        "salary_min": getattr(normalized, "salary_min", None),
        "salary_max": getattr(normalized, "salary_max", None),
        "salary_currency": getattr(normalized, "salary_currency", None),
        "salary_period": getattr(normalized, "salary_period", None),
        "external_job_id": external_job_id,
        "requisition_id": getattr(normalized, "requisition_id", None),
        "source_url": getattr(normalized, "source_url", None),
        "apply_url": getattr(normalized, "apply_url", None),
        "canonical_url": canonical_url,
        "dedupe_key": dedupe_key,
        "published_at": getattr(normalized, "published_at", None),
        "entry_level_classification": classification_label,
        "entry_level_reason": classification_reason,
        "entry_level_confidence": classification_confidence,
    }
    return _json_safe(raw_snapshot)


def _extract_verified_company_name(
    connector: BaseConnector,
    provider: str,
    source_config: ConnectorSourceConfig,
    raw_posting: RawJobPosting,
) -> Optional[str]:
    if provider == "greenhouse" and callable(getattr(connector, "fetch_board_metadata", None)):
        metadata = connector.fetch_board_metadata(source_config)
        if isinstance(metadata, dict):
            for key in ("company_name", "name"):
                cleaned = _clean_optional_str(metadata.get(key))
                if cleaned:
                    return cleaned
            nested = metadata.get("raw_payload")
            if isinstance(nested, dict):
                for key in ("company_name", "name"):
                    cleaned = _clean_optional_str(nested.get(key))
                    if cleaned:
                        return cleaned
        elif metadata is not None:
            for attr in ("company_name", "name"):
                cleaned = _clean_optional_str(getattr(metadata, attr, None))
                if cleaned:
                    return cleaned

    for attr in ("verified_company_name", "company_name"):
        cleaned = _clean_optional_str(getattr(connector, attr, None))
        if cleaned:
            return cleaned

    raw_payload = getattr(raw_posting, "raw_payload", None)
    if isinstance(raw_payload, dict):
        for key in ("company_name", "companyName"):
            cleaned = _clean_optional_str(raw_payload.get(key))
            if cleaned:
                return cleaned

    return None


def _is_source_identity_unique_race(exc: IntegrityError) -> bool:
    orig = getattr(exc, "orig", None)
    diag = getattr(orig, "diag", None)

    for candidate in (orig, diag):
        constraint_name = getattr(candidate, "constraint_name", None)
        if (
            isinstance(constraint_name, str)
            and constraint_name.strip().lower() == "uq_job_source_provider_region_board"
        ):
            return True

    raw_message = " ".join(
        str(part) for part in (orig, exc) if part is not None
    ).lower()
    if "uq_job_source_provider_region_board" in raw_message:
        return True

    if "unique constraint failed:" in raw_message and (
        "job_sources.ats_provider, job_sources.api_region, job_sources.board_identifier" in raw_message
    ):
        return True

    return False


def _is_posting_identity_unique_race(exc: IntegrityError) -> bool:
    orig = getattr(exc, "orig", None)
    diag = getattr(orig, "diag", None)

    for candidate in (orig, diag):
        constraint_name = getattr(candidate, "constraint_name", None)
        if isinstance(constraint_name, str) and constraint_name.strip().lower() in {
            "uq_posting_source_external_id",
            "uq_posting_source_canonical_url",
        }:
            return True

    raw_message = " ".join(
        str(part) for part in (orig, exc) if part is not None
    ).lower()

    if (
        "uq_posting_source_external_id" in raw_message
        or "uq_posting_source_canonical_url" in raw_message
    ):
        return True

    if "unique constraint failed:" in raw_message and (
        "job_source_postings.source_id, job_source_postings.external_job_id" in raw_message
        or "job_source_postings.source_id, job_source_postings.canonical_url" in raw_message
    ):
        return True

    return False


def _is_recognized_identity_unique_race(exc: IntegrityError) -> bool:
    return _is_source_identity_unique_race(exc) or _is_posting_identity_unique_race(exc)


class JobIngestionService:
    """
    Coordinates URL resolution, targeted ATS retrieval, normalization,
    entry-level classification, and atomic transactional persistence.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session],
        *,
        url_resolver: Callable[[str], ResolvedJobUrl] = resolve_job_url,
        connector_factory: Optional[Callable[[str, str], BaseConnector]] = None,
        normalizer: Optional[JobNormalizer] = None,
        classifier: Optional[EntryLevelClassifier] = None,
        lease_service: Optional[SourceExecutionLeaseService] = None,
    ) -> None:
        self._session_factory = session_factory
        self._url_resolver = url_resolver
        self._connector_factory = connector_factory or self._default_connector_factory
        self._normalizer = normalizer or JobNormalizer()
        self._classifier = classifier or EntryLevelClassifier()
        self._lease_service = lease_service

    @property
    def lease_service(self) -> Optional[SourceExecutionLeaseService]:
        """Read-only access to the injected lease service for composition checks."""
        return self._lease_service

    @staticmethod
    def _default_connector_factory(provider: str, api_region: str) -> BaseConnector:
        normalized_provider = (provider or "").strip().lower()
        if normalized_provider == "greenhouse":
            return GreenhouseConnector()
        if normalized_provider == "lever":
            return LeverConnector()
        if normalized_provider == "ashby":
            return AshbyConnector()
        raise UnsupportedOrInvalidJobUrlError(f"Unsupported ATS provider: {provider!r}")

    def build_connector(self, provider: str, api_region: str) -> BaseConnector:
        """Public wrapper around the configured connector factory."""
        return self._build_connector(provider=provider, api_region=api_region)

    def ingest(self, request: JobIngestRequest) -> JobIngestResponse:
        if request is None or not getattr(request, "url", None) or not str(request.url).strip():
            raise UnsupportedOrInvalidJobUrlError("Job URL is required.")

        resolved = self._resolve_url(str(request.url).strip())
        provider = (resolved.provider or "").strip().lower()
        board_token = (resolved.board_token or "").strip()
        api_region = _normalize_api_region(getattr(resolved, "api_region", None))

        if not provider or not board_token:
            raise UnsupportedOrInvalidJobUrlError(
                "Resolved URL is missing required provider or board token."
            )

        _require_max_length(
            board_token,
            field_label="JobSource.board_identifier",
            max_length=_column_max_length(JobSource, "board_identifier"),
            error_cls=UnsupportedOrInvalidJobUrlError,
        )

        existing_company_name = self._load_existing_source_company_name(
            provider=provider,
            api_region=api_region,
            board_identifier=board_token,
        )

        connector = self._build_connector(provider=provider, api_region=api_region)

        fallback_company_name = _clean_optional_str(getattr(request, "company_name", None))
        initial_config_company = existing_company_name or fallback_company_name or ""
        initial_source_config = ConnectorSourceConfig(
            ats_provider=provider,
            company_name=initial_config_company,
            board_identifier=board_token,
            api_region=api_region,
        )

        raw_posting = self._fetch_targeted_posting(
            connector=connector,
            provider=provider,
            resolved=resolved,
            source_config=initial_source_config,
        )

        authoritative_company_name = self._resolve_authoritative_company_name(
            existing_company_name=existing_company_name,
            connector=connector,
            provider=provider,
            source_config=initial_source_config,
            raw_posting=raw_posting,
            fallback_company_name=fallback_company_name,
        )

        _require_max_length(
            authoritative_company_name,
            field_label="JobSource.company_name",
            max_length=_column_max_length(JobSource, "company_name"),
            error_cls=MissingCompanyNameError,
        )

        authoritative_config = ConnectorSourceConfig(
            ats_provider=provider,
            company_name=authoritative_company_name,
            board_identifier=board_token,
            api_region=api_region,
        )

        normalized = self._normalize_posting(raw_posting, authoritative_config)
        classification = self._classify_posting(normalized)

        classification_label = _extract_classification_label(classification)
        classification_reason = _extract_classification_reason(classification)
        classification_confidence = _extract_classification_confidence(classification)

        canonical_url = _clean_optional_str(getattr(resolved, "canonical_posting_url", None))
        if not canonical_url:
            raise UnsupportedOrInvalidJobUrlError(
                "Resolved URL did not provide a canonical posting URL."
            )

        _require_max_length(
            canonical_url,
            field_label="JobSourcePosting.canonical_url",
            max_length=_column_max_length(JobSourcePosting, "canonical_url"),
            error_cls=UnsupportedOrInvalidJobUrlError,
        )

        normalized_company_name = (
            existing_company_name
            or _clean_optional_str(getattr(normalized, "company_name", None))
            or authoritative_company_name
        )

        resolved_external_id = _resolve_external_job_id(
            provider=provider,
            normalized=normalized,
            raw_posting=raw_posting,
            resolved=resolved,
        )
        final_dedupe_key = _finalize_dedupe_key(getattr(normalized, "dedupe_key", None))

        self._validate_persisted_lengths(
            normalized=normalized,
            raw_posting=raw_posting,
            company_name=normalized_company_name,
            canonical_url=canonical_url,
            external_job_id=resolved_external_id,
            dedupe_key=final_dedupe_key,
        )

        snapshot = _build_normalized_snapshot(
            normalized=normalized,
            canonical_url=canonical_url,
            company_name=normalized_company_name,
            external_job_id=resolved_external_id,
            dedupe_key=final_dedupe_key,
            classification_label=classification_label,
            classification_reason=classification_reason,
            classification_confidence=classification_confidence,
        )
        content_hash = _compute_content_hash(snapshot)

        prepared = _PreparedIngestion(
            resolved=resolved,
            raw_posting=raw_posting,
            normalized=normalized,
            classification=classification,
            source_config=authoritative_config,
            company_name=normalized_company_name,
            api_region=api_region,
            canonical_url=canonical_url,
            external_job_id=resolved_external_id,
            dedupe_key=final_dedupe_key,
            content_hash=content_hash,
            normalized_snapshot=snapshot,
            fetched_at=_utc_now(),
        )

        return self._persist_atomically(prepared)

    def _validate_persisted_lengths(
        self,
        *,
        normalized: Any,
        raw_posting: RawJobPosting,
        company_name: str,
        canonical_url: str,
        external_job_id: Optional[str],
        dedupe_key: str,
    ) -> None:
        title = _clean_optional_str(getattr(normalized, "title", None))
        normalized_title = (
            _clean_optional_str(getattr(normalized, "normalized_title", None))
            or (title.lower() if title else None)
        )
        location_raw = _clean_optional_str(getattr(normalized, "location_raw", None))
        location_normalized = (
            _clean_optional_str(getattr(normalized, "location_normalized", None))
            or (location_raw.lower() if location_raw else None)
        )
        salary_currency = _clean_optional_str(getattr(normalized, "salary_currency", None))
        salary_period = _clean_optional_str(getattr(normalized, "salary_period", None))
        requisition_id = _clean_optional_str(getattr(normalized, "requisition_id", None))
        source_url = (
            _clean_optional_str(getattr(normalized, "source_url", None))
            or _clean_optional_str(getattr(raw_posting, "source_url", None))
            or canonical_url
        )
        apply_url = _clean_optional_str(
            getattr(normalized, "apply_url", None)
            if getattr(normalized, "apply_url", None) is not None
            else getattr(raw_posting, "apply_url", None)
        )

        _validate_max_length(
            company_name,
            field_label="Job.company_name",
            max_length=_column_max_length(Job, "company_name"),
        )
        _validate_max_length(
            title,
            field_label="Job.title",
            max_length=_column_max_length(Job, "title"),
        )
        _validate_max_length(
            normalized_title,
            field_label="Job.normalized_title",
            max_length=_column_max_length(Job, "normalized_title"),
        )
        _validate_max_length(
            location_raw,
            field_label="Job.location_raw",
            max_length=_column_max_length(Job, "location_raw"),
        )
        _validate_max_length(
            location_normalized,
            field_label="Job.location_normalized",
            max_length=_column_max_length(Job, "location_normalized"),
        )
        _validate_max_length(
            salary_currency,
            field_label="Job.salary_currency",
            max_length=_column_max_length(Job, "salary_currency"),
        )
        _validate_max_length(
            salary_period,
            field_label="Job.salary_period",
            max_length=_column_max_length(Job, "salary_period"),
        )
        _validate_max_length(
            dedupe_key,
            field_label="Job.dedupe_key",
            max_length=_column_max_length(Job, "dedupe_key"),
        )
        _validate_max_length(
            external_job_id,
            field_label="JobSourcePosting.external_job_id",
            max_length=_column_max_length(JobSourcePosting, "external_job_id"),
        )
        _validate_max_length(
            requisition_id,
            field_label="JobSourcePosting.requisition_id",
            max_length=_column_max_length(JobSourcePosting, "requisition_id"),
        )
        _validate_max_length(
            source_url,
            field_label="JobSourcePosting.source_url",
            max_length=_column_max_length(JobSourcePosting, "source_url"),
        )
        _validate_max_length(
            apply_url,
            field_label="JobSourcePosting.apply_url",
            max_length=_column_max_length(JobSourcePosting, "apply_url"),
        )
        _validate_max_length(
            canonical_url,
            field_label="JobSourcePosting.canonical_url",
            max_length=_column_max_length(JobSourcePosting, "canonical_url"),
        )

    def _resolve_url(self, raw_url: str) -> ResolvedJobUrl:
        try:
            resolved = self._url_resolver(raw_url)
        except UnsupportedOrInvalidJobUrlError:
            raise
        except Exception as exc:
            raise UnsupportedOrInvalidJobUrlError(
                f"Failed to resolve job URL {raw_url!r}: {exc}"
            ) from exc

        if not isinstance(resolved, ResolvedJobUrl):
            raise UnsupportedOrInvalidJobUrlError(
                "URL resolver returned an unexpected result."
            )
        return resolved

    def _load_existing_source_company_name(
        self,
        *,
        provider: str,
        api_region: str,
        board_identifier: str,
    ) -> Optional[str]:
        session = self._session_factory()
        try:
            stmt = select(JobSource.company_name).where(
                JobSource.ats_provider == provider,
                JobSource.api_region == api_region,
                JobSource.board_identifier == board_identifier,
            )
            raw_name = session.execute(stmt).scalar_one_or_none()
            return _clean_optional_str(raw_name)
        except SQLAlchemyError as exc:
            raise IngestionPersistenceError(
                f"Failed to query existing job source: {exc}"
            ) from exc
        finally:
            session.close()

    def _build_connector(self, *, provider: str, api_region: str) -> BaseConnector:
        try:
            return self._connector_factory(provider, api_region)
        except JobIngestionError:
            raise
        except Exception as exc:
            raise AtsRetrievalError(
                f"Failed to initialize connector for provider {provider!r}: {exc}"
            ) from exc

    def _fetch_targeted_posting(
        self,
        *,
        connector: BaseConnector,
        provider: str,
        resolved: ResolvedJobUrl,
        source_config: ConnectorSourceConfig,
    ) -> RawJobPosting:
        try:
            if provider == "greenhouse":
                external_id = _clean_optional_str(getattr(resolved, "external_job_id", None))
                if not external_id:
                    raise UnsupportedOrInvalidJobUrlError(
                        "Greenhouse URL is missing an external_job_id."
                    )
                posting = connector.fetch_posting(source_config, external_id)
            elif provider == "lever":
                external_id = _clean_optional_str(getattr(resolved, "external_job_id", None))
                if not external_id:
                    raise UnsupportedOrInvalidJobUrlError(
                        "Lever URL is missing an external_job_id."
                    )
                posting = connector.fetch_posting(source_config, external_id)
            elif provider == "ashby":
                canonical_url = _clean_optional_str(
                    getattr(resolved, "canonical_posting_url", None)
                )
                if not canonical_url:
                    raise UnsupportedOrInvalidJobUrlError(
                        "Ashby URL is missing a canonical_posting_url."
                    )
                posting = connector.lookup_posting_by_canonical_url(
                    source_config, canonical_url
                )
            else:
                raise UnsupportedOrInvalidJobUrlError(f"Unsupported ATS provider: {provider!r}")
        except JobIngestionError:
            raise
        except ConnectorValidationError as exc:
            raise AtsRetrievalError(f"ATS connector validation failed: {exc}") from exc
        except ConnectorError as exc:
            raise AtsRetrievalError(f"ATS connector request failed: {exc}") from exc
        except Exception as exc:
            raise AtsRetrievalError(f"Unexpected ATS retrieval error: {exc}") from exc

        if posting is None or not isinstance(posting, RawJobPosting):
            raise AtsRetrievalError("Targeted ATS lookup did not return a posting.")

        return posting

    def _resolve_authoritative_company_name(
        self,
        *,
        existing_company_name: Optional[str],
        connector: BaseConnector,
        provider: str,
        source_config: ConnectorSourceConfig,
        raw_posting: RawJobPosting,
        fallback_company_name: Optional[str],
    ) -> str:
        if existing_company_name:
            return existing_company_name

        try:
            verified = _extract_verified_company_name(
                connector=connector,
                provider=provider,
                source_config=source_config,
                raw_posting=raw_posting,
            )
        except ConnectorValidationError as exc:
            raise AtsRetrievalError(f"ATS board metadata validation failed: {exc}") from exc
        except ConnectorError as exc:
            raise AtsRetrievalError(f"ATS board metadata request failed: {exc}") from exc
        except Exception as exc:
            raise AtsRetrievalError(f"Unexpected ATS board metadata error: {exc}") from exc

        if verified:
            return verified

        if fallback_company_name:
            return fallback_company_name

        raise MissingCompanyNameError(
            "Unable to determine authoritative company name for job source."
        )

    def _normalize_posting(
        self,
        raw_posting: RawJobPosting,
        source_config: ConnectorSourceConfig,
    ) -> Any:
        try:
            return self._normalizer.normalize(raw_posting, source_config)
        except PostingNormalizationError:
            raise
        except Exception as exc:
            raise PostingNormalizationError(f"Failed to normalize posting: {exc}") from exc

    def _classify_posting(self, normalized: Any) -> Any:
        try:
            return self._classifier.classify(normalized)
        except PostingNormalizationError:
            raise
        except Exception as exc:
            raise PostingNormalizationError(f"Failed to classify posting: {exc}") from exc

    def _persist_atomically(self, prepared: _PreparedIngestion) -> JobIngestResponse:
        for attempt in range(MAX_CONCURRENCY_RETRIES + 1):
            session = self._session_factory()
            try:
                with session.begin():
                    source = self._get_or_create_source(session, prepared)
                    posting, disposition = self._upsert_posting_and_job(session, source, prepared)
                    created = disposition is PersistenceDisposition.INSERTED
                    self._sync_locations(session, posting, prepared)
                    self._sync_remote_eligibility(session, posting, prepared)

                    session.flush()
                    job = posting.job
                    if job is None:
                        job = session.get(Job, posting.job_id)

                    response = self._build_response(
                        source=source,
                        job=job,
                        posting=posting,
                        created=created,
                    )
                return response
            except JobIngestionError:
                if session.in_transaction():
                    session.rollback()
                raise
            except IntegrityError as exc:
                if session.in_transaction():
                    session.rollback()
                if _is_recognized_identity_unique_race(exc):
                    if attempt < MAX_CONCURRENCY_RETRIES:
                        continue
                    raise PostingIdentityConflictError(
                        f"Identity uniqueness conflict persisted after retries: {exc}"
                    ) from exc
                raise IngestionPersistenceError(
                    f"Database integrity error during ingestion: {exc}"
                ) from exc
            except SQLAlchemyError as exc:
                if session.in_transaction():
                    session.rollback()
                raise IngestionPersistenceError(
                    f"Database persistence error during ingestion: {exc}"
                ) from exc
            except Exception as exc:
                if session.in_transaction():
                    session.rollback()
                raise IngestionPersistenceError(
                    f"Unexpected persistence error during ingestion: {exc}"
                ) from exc
            finally:
                session.close()
        raise IngestionPersistenceError("Exhausted concurrency retry attempts.")

    def persist_discovered_posting(
        self,
        raw_posting: RawJobPosting,
        source_config: ConnectorSourceConfig,
        *,
        source_id: uuid.UUID,
        lease_grant: LeaseGrant,
        discovered_at: Optional[datetime] = None,
    ) -> DiscoveredPostingResult:
        """Persist one posting discovered via a registered, leased source.

        Reuses the ingestion transformation and persistence sequence. Never
        creates, reactivates, or mutates source health fields. Never clears
        ``closed_at`` on an existing posting. Bounded identity-race retry is
        preserved (one session per attempt, new session on recognized unique
        race). Every attempt must validate the same immutable lease grant.
        """
        if raw_posting is None or not isinstance(raw_posting, RawJobPosting):
            raise PostingNormalizationError("A RawJobPosting instance is required.")
        if source_config is None or not isinstance(source_config, ConnectorSourceConfig):
            raise PostingNormalizationError("A ConnectorSourceConfig is required.")

        # Fail closed before normalization or database work.
        if self._lease_service is None:
            raise LeaseServiceNotConfiguredError(
                "Discovery persistence requires a configured lease service."
            )
        if lease_grant is None:
            raise LeaseServiceNotConfiguredError(
                "Discovery persistence requires a lease grant."
            )
        if not isinstance(source_id, uuid.UUID):
            raise PostingNormalizationError("source_id must be a UUID.")
        if not isinstance(lease_grant, LeaseGrant):
            raise LeaseServiceNotConfiguredError(
                "lease_grant must be a LeaseGrant instance."
            )
        if lease_grant.source_id != source_id:
            raise SourceLeaseLostError(
                "Lease grant source_id does not match the target source_id."
            )

        fetched_at = discovered_at or _utc_now()

        provider = (source_config.ats_provider or "").strip().lower()
        board_token = (source_config.board_identifier or "").strip()
        api_region = _normalize_api_region(getattr(source_config, "api_region", None))

        if not provider or not board_token:
            raise PostingNormalizationError(
                "ConnectorSourceConfig is missing provider or board_identifier."
            )

        normalized = self._normalize_posting(raw_posting, source_config)
        classification = self._classify_posting(normalized)

        classification_label = _extract_classification_label(classification)
        classification_reason = _extract_classification_reason(classification)
        classification_confidence = _extract_classification_confidence(classification)

        canonical_url = _clean_optional_str(getattr(normalized, "canonical_url", None))
        if not canonical_url:
            raise PostingNormalizationError(
                "Normalized posting is missing canonical_url."
            )

        _require_max_length(
            canonical_url,
            field_label="JobSourcePosting.canonical_url",
            max_length=_column_max_length(JobSourcePosting, "canonical_url"),
            error_cls=PostingNormalizationError,
        )

        if provider == "ashby":
            resolved_external_id: Optional[str] = None
        else:
            resolved_external_id = (
                _clean_optional_str(getattr(normalized, "external_job_id", None))
                or _clean_optional_str(getattr(raw_posting, "external_job_id", None))
            )

        final_dedupe_key = _finalize_dedupe_key(getattr(normalized, "dedupe_key", None))

        company_name = _clean_optional_str(source_config.company_name) or ""
        if not company_name:
            raise PostingNormalizationError(
                "ConnectorSourceConfig.company_name is required."
            )

        self._validate_persisted_lengths(
            normalized=normalized,
            raw_posting=raw_posting,
            company_name=company_name,
            canonical_url=canonical_url,
            external_job_id=resolved_external_id,
            dedupe_key=final_dedupe_key,
        )

        snapshot = _build_normalized_snapshot(
            normalized=normalized,
            canonical_url=canonical_url,
            company_name=company_name,
            external_job_id=resolved_external_id,
            dedupe_key=final_dedupe_key,
            classification_label=classification_label,
            classification_reason=classification_reason,
            classification_confidence=classification_confidence,
        )
        content_hash = _compute_content_hash(snapshot)

        prepared = _PreparedIngestion(
            resolved=None,
            raw_posting=raw_posting,
            normalized=normalized,
            classification=classification,
            source_config=source_config,
            company_name=company_name,
            api_region=api_region,
            canonical_url=canonical_url,
            external_job_id=resolved_external_id,
            dedupe_key=final_dedupe_key,
            content_hash=content_hash,
            normalized_snapshot=snapshot,
            fetched_at=fetched_at,
        )

        return self._persist_discovered_atomically(
            prepared,
            source_id=source_id,
            lease_grant=lease_grant,
        )

    def _persist_discovered_atomically(
        self,
        prepared: _PreparedIngestion,
        *,
        source_id: uuid.UUID,
        lease_grant: LeaseGrant,
    ) -> DiscoveredPostingResult:
        # Defence in depth: enforce grant/service configuration before opening
        # a session. A grant for source A can never authorize source B.
        if not isinstance(lease_grant, LeaseGrant):
            raise LeaseServiceNotConfiguredError(
                "lease_grant must be a LeaseGrant instance."
            )
        if lease_grant.source_id != source_id:
            raise SourceLeaseLostError(
                "Lease grant source_id does not match the target source_id."
            )
        if self._lease_service is None:
            raise LeaseServiceNotConfiguredError(
                "Discovery persistence requires a configured lease service."
            )

        for attempt in range(MAX_CONCURRENCY_RETRIES + 1):
            session = self._session_factory()
            try:
                with session.begin():
                    # Must be the first DB/business operation in every retry.
                    source = self._lease_service.validate_grant(session, lease_grant)
                    if not source.is_active:
                        raise SourceInactiveError("Registered source is inactive.")

                    # Compare the locked source row to the grant's immutable
                    # identity snapshot before considering the prepared config.
                    grant_provider = (lease_grant.ats_provider or "").strip().lower()
                    grant_region = _normalize_api_region(lease_grant.api_region)
                    grant_board = (lease_grant.board_identifier or "").strip()
                    grant_company = _clean_optional_str(lease_grant.company_name) or ""

                    expected_provider = (source.ats_provider or "").strip().lower()
                    expected_region = _normalize_api_region(source.api_region)
                    expected_board = (source.board_identifier or "").strip()
                    expected_company = _clean_optional_str(source.company_name) or ""

                    if (
                        grant_provider != expected_provider
                        or grant_region != expected_region
                        or grant_board != expected_board
                        or grant_company != expected_company
                    ):
                        raise SourceConfigurationChangedError(
                            "Registered source identity differs from the immutable lease grant."
                        )

                    # Independently compare the prepared config against the
                    # locked row so neither source of identity can bypass the
                    # other.
                    actual_provider = (prepared.source_config.ats_provider or "").strip().lower()
                    actual_region = _normalize_api_region(prepared.api_region)
                    actual_board = (prepared.source_config.board_identifier or "").strip()
                    actual_company = _clean_optional_str(prepared.source_config.company_name) or ""

                    if (
                        expected_provider != actual_provider
                        or expected_region != actual_region
                        or expected_board != actual_board
                        or expected_company != actual_company
                    ):
                        raise SourceConfigurationChangedError(
                            "Source configuration does not match the registered source."
                        )

                    posting, disposition = self._upsert_posting_and_job(
                        session, source, prepared, preserve_closed_at=True
                    )
                    self._sync_locations(session, posting, prepared)
                    self._sync_remote_eligibility(session, posting, prepared)
                    session.flush()
                    result = DiscoveredPostingResult(
                        disposition=disposition,
                        job_id=posting.job_id,
                        posting_id=posting.id,
                        source_id=source.id,
                    )
                return result
            except (
                SourceLeaseLostError,
                SourceLeaseValidationError,
                SourceInactiveError,
                SourceConfigurationChangedError,
                LeaseServiceNotConfiguredError,
            ):
                if session.in_transaction():
                    session.rollback()
                raise
            except JobIngestionError:
                if session.in_transaction():
                    session.rollback()
                raise
            except IntegrityError as exc:
                if session.in_transaction():
                    session.rollback()
                if _is_recognized_identity_unique_race(exc):
                    if attempt < MAX_CONCURRENCY_RETRIES:
                        continue
                    raise PostingIdentityConflictError(
                        f"Identity uniqueness conflict persisted after retries: {exc}"
                    ) from exc
                raise IngestionPersistenceError(
                    f"Database integrity error during discovery persistence: {exc}"
                ) from exc
            except SQLAlchemyError as exc:
                if session.in_transaction():
                    session.rollback()
                raise IngestionPersistenceError(
                    f"Database persistence error during discovery persistence: {exc}"
                ) from exc
            except Exception as exc:
                if session.in_transaction():
                    session.rollback()
                raise IngestionPersistenceError(
                    f"Unexpected persistence error during discovery persistence: {exc}"
                ) from exc
            finally:
                session.close()
        raise IngestionPersistenceError("Exhausted concurrency retry attempts.")

    def _get_or_create_source(
        self,
        session: Session,
        prepared: _PreparedIngestion,
    ) -> JobSource:
        provider = (prepared.source_config.ats_provider or "").strip().lower()
        board_identifier = (prepared.source_config.board_identifier or "").strip()
        api_region = prepared.api_region

        stmt = select(JobSource).where(
            JobSource.ats_provider == provider,
            JobSource.api_region == api_region,
            JobSource.board_identifier == board_identifier,
        )
        source = session.execute(stmt).scalar_one_or_none()
        if source is not None:
            if not _clean_optional_str(source.company_name):
                source.company_name = prepared.company_name
            source.last_checked_at = prepared.fetched_at
            source.last_success_at = prepared.fetched_at
            source.failure_count = 0
            return source

        source = JobSource(
            ats_provider=provider,
            api_region=api_region,
            board_identifier=board_identifier,
            company_name=prepared.company_name,
            is_active=True,
            failure_count=0,
            last_checked_at=prepared.fetched_at,
            last_success_at=prepared.fetched_at,
        )
        session.add(source)
        session.flush()
        return source

    def _upsert_posting_and_job(
        self,
        session: Session,
        source: JobSource,
        prepared: _PreparedIngestion,
        *,
        preserve_closed_at: bool = False,
    ) -> tuple[JobSourcePosting, PersistenceDisposition]:
        external_job_id = prepared.external_job_id

        by_external: Optional[JobSourcePosting] = None
        if external_job_id is not None:
            stmt_ext = select(JobSourcePosting).where(
                JobSourcePosting.source_id == source.id,
                JobSourcePosting.external_job_id == external_job_id,
            )
            by_external = session.execute(stmt_ext).scalar_one_or_none()

        stmt_canon = select(JobSourcePosting).where(
            JobSourcePosting.source_id == source.id,
            JobSourcePosting.canonical_url == prepared.canonical_url,
        )
        by_canonical = session.execute(stmt_canon).scalar_one_or_none()

        if (
            by_external is not None
            and by_canonical is not None
            and by_external.id != by_canonical.id
        ):
            raise PostingIdentityConflictError(
                f"Identity conflict for source {source.id}: external_job_id {external_job_id!r} "
                f"and canonical_url {prepared.canonical_url!r} resolve to different postings."
            )

        if by_external is None and by_canonical is not None:
            existing_ext = _clean_optional_str(by_canonical.external_job_id)
            if (
                external_job_id is not None
                and existing_ext is not None
                and existing_ext != external_job_id
            ):
                raise PostingIdentityConflictError(
                    f"Identity conflict for source {source.id}: canonical_url "
                    f"{prepared.canonical_url!r} already belongs to external_job_id "
                    f"{existing_ext!r} (incoming {external_job_id!r})."
                )

        existing_posting = by_external or by_canonical

        if existing_posting is not None:
            content_unchanged = (
                existing_posting.content_hash == prepared.content_hash
                and (existing_posting.content_hash_version or "").strip() == CONTENT_HASH_VERSION
            )

            existing_posting.last_seen_at = prepared.fetched_at
            existing_posting.last_verified_at = prepared.fetched_at
            if not preserve_closed_at:
                existing_posting.closed_at = None

            if external_job_id is not None and existing_posting.external_job_id is None:
                existing_posting.external_job_id = external_job_id

            if existing_posting.canonical_url != prepared.canonical_url:
                occupant = session.execute(
                    select(JobSourcePosting).where(
                        JobSourcePosting.source_id == source.id,
                        JobSourcePosting.canonical_url == prepared.canonical_url,
                        JobSourcePosting.id != existing_posting.id,
                    )
                ).scalar_one_or_none()
                if occupant is not None:
                    raise PostingIdentityConflictError(
                        f"Identity conflict for source {source.id}: target canonical_url "
                        f"{prepared.canonical_url!r} is already occupied by posting {occupant.id}."
                    )
                existing_posting.canonical_url = prepared.canonical_url

            if not content_unchanged:
                existing_posting.requisition_id = _clean_optional_str(
                    getattr(prepared.normalized, "requisition_id", None)
                )
                existing_posting.source_url = (
                    _clean_optional_str(getattr(prepared.normalized, "source_url", None))
                    or _clean_optional_str(getattr(prepared.raw_posting, "source_url", None))
                    or prepared.canonical_url
                )
                existing_posting.apply_url = _clean_optional_str(
                    getattr(prepared.normalized, "apply_url", None)
                    if getattr(prepared.normalized, "apply_url", None) is not None
                    else getattr(prepared.raw_posting, "apply_url", None)
                )
                existing_posting.published_at = getattr(prepared.normalized, "published_at", None)
                existing_posting.content_hash = prepared.content_hash
                existing_posting.content_hash_version = CONTENT_HASH_VERSION
                existing_posting.normalized_snapshot = prepared.normalized_snapshot
                existing_posting.raw_payload = _json_safe(
                    getattr(prepared.raw_posting, "raw_payload", None) or {}
                )

                job = existing_posting.job or session.get(Job, existing_posting.job_id)
                if job is not None:
                    self._apply_normalized_to_job(job, prepared)

            return existing_posting, (
                PersistenceDisposition.SKIPPED
                if content_unchanged
                else PersistenceDisposition.UPDATED
            )

        job = Job()
        self._apply_normalized_to_job(job, prepared)
        session.add(job)
        session.flush()

        source_url = (
            _clean_optional_str(getattr(prepared.normalized, "source_url", None))
            or _clean_optional_str(getattr(prepared.raw_posting, "source_url", None))
            or prepared.canonical_url
        )
        apply_url = _clean_optional_str(
            getattr(prepared.normalized, "apply_url", None)
            if getattr(prepared.normalized, "apply_url", None) is not None
            else getattr(prepared.raw_posting, "apply_url", None)
        )
        requisition_id = _clean_optional_str(
            getattr(prepared.normalized, "requisition_id", None)
        )

        posting = JobSourcePosting(
            source_id=source.id,
            job_id=job.id,
            external_job_id=external_job_id,
            requisition_id=requisition_id,
            source_url=source_url,
            apply_url=apply_url,
            canonical_url=prepared.canonical_url,
            published_at=getattr(prepared.normalized, "published_at", None),
            first_seen_at=prepared.fetched_at,
            last_seen_at=prepared.fetched_at,
            last_verified_at=prepared.fetched_at,
            closed_at=None,
            content_hash=prepared.content_hash,
            content_hash_version=CONTENT_HASH_VERSION,
            normalized_snapshot=prepared.normalized_snapshot,
            raw_payload=_json_safe(getattr(prepared.raw_posting, "raw_payload", None) or {}),
        )
        session.add(posting)
        session.flush()
        posting.job = job
        return posting, PersistenceDisposition.INSERTED

    def _apply_normalized_to_job(self, job: Job, prepared: _PreparedIngestion) -> None:
        norm = prepared.normalized

        title = _clean_optional_str(getattr(norm, "title", None))
        normalized_title = (
            _clean_optional_str(getattr(norm, "normalized_title", None))
            or (title.lower() if title else None)
        )
        location_raw = _clean_optional_str(getattr(norm, "location_raw", None))
        location_normalized = (
            _clean_optional_str(getattr(norm, "location_normalized", None))
            or (location_raw.lower() if location_raw else None)
        )

        job.title = title
        job.normalized_title = normalized_title
        job.company_name = prepared.company_name
        incoming_description_text = getattr(norm, "description_text", None)
        incoming_description_html = getattr(norm, "description_html", None)
        if _has_meaningful_text(incoming_description_text):
            job.description_text = incoming_description_text
        if _has_meaningful_html(incoming_description_html):
            job.description_html = incoming_description_html
        job.location_raw = location_raw
        job.location_normalized = location_normalized
        job.employment_type = getattr(norm, "employment_type", None)
        job.workplace_type = getattr(norm, "workplace_type", None)
        job.salary_min = getattr(norm, "salary_min", None)
        job.salary_max = getattr(norm, "salary_max", None)
        job.salary_currency = getattr(norm, "salary_currency", None)
        job.salary_period = getattr(norm, "salary_period", None)
        job.dedupe_key = prepared.dedupe_key

        job.entry_level_classification = _extract_classification_label(prepared.classification)
        job.entry_level_reason = _extract_classification_reason(prepared.classification)
        job.entry_level_confidence = _extract_classification_confidence(prepared.classification)

    def _sync_locations(
        self,
        session: Session,
        posting: JobSourcePosting,
        prepared: _PreparedIngestion,
    ) -> None:
        location_raw = _clean_optional_str(getattr(prepared.normalized, "location_raw", None))
        existing_locations = list(
            session.execute(
                select(JobSourcePostingLocation)
                .where(JobSourcePostingLocation.posting_id == posting.id)
                .order_by(
                    asc(JobSourcePostingLocation.ordinal),
                    asc(JobSourcePostingLocation.id),
                )
            ).scalars()
        )

        if not location_raw:
            for loc in existing_locations:
                session.delete(loc)
            return

        if existing_locations:
            primary = existing_locations[0]
            if primary.raw_text == location_raw:
                primary.ordinal = 0
                return
            primary.raw_text = location_raw
            primary.resolution_status = "unresolved"
            primary.place_id = None
            primary.region_id = None
            primary.ordinal = 0
            primary.resolution_metadata = {}
            for extra in existing_locations[1:]:
                session.delete(extra)
            return

        loc_row = JobSourcePostingLocation(
            posting_id=posting.id,
            raw_text=location_raw,
            resolution_status="unresolved",
            place_id=None,
            region_id=None,
            ordinal=0,
            resolution_metadata={},
        )
        session.add(loc_row)

    def _sync_remote_eligibility(
        self,
        session: Session,
        posting: JobSourcePosting,
        prepared: _PreparedIngestion,
    ) -> None:
        workplace_type = (getattr(prepared.normalized, "workplace_type", None) or "").strip().lower()
        if workplace_type in ("remote", "fully_remote"):
            remote_type = "fully_remote"
        elif workplace_type == "hybrid":
            remote_type = "hybrid"
        elif workplace_type in ("onsite", "on_site", "onsite_only"):
            remote_type = "onsite_only"
        else:
            remote_type = "unknown"

        if remote_type not in VALID_REMOTE_TYPES:
            remote_type = "unknown"

        existing = session.execute(
            select(JobSourcePostingRemoteEligibility).where(
                JobSourcePostingRemoteEligibility.posting_id == posting.id
            )
        ).scalar_one_or_none()

        if existing is not None:
            existing.remote_type = remote_type
            current_scope = _clean_optional_str(existing.scope_type)
            if not current_scope or current_scope not in VALID_SCOPE_TYPES:
                existing.scope_type = "unknown"
            if existing.allowed_countries is None:
                existing.allowed_countries = []
            if existing.allowed_regions is None:
                existing.allowed_regions = []
            return

        eligibility = JobSourcePostingRemoteEligibility(
            posting_id=posting.id,
            remote_type=remote_type,
            scope_type="unknown",
            allowed_countries=[],
            allowed_regions=[],
        )
        session.add(eligibility)

    def _build_response(
        self,
        *,
        source: JobSource,
        job: Optional[Job],
        posting: JobSourcePosting,
        created: bool,
    ) -> JobIngestResponse:
        source_summary = JobSourceSummary(
            id=source.id,
            company_name=source.company_name,
            ats_provider=source.ats_provider,
            board_identifier=source.board_identifier,
            api_region=source.api_region,
            careers_url=getattr(source, "careers_url", None),
            is_active=bool(source.is_active),
            failure_count=int(source.failure_count or 0),
            created_at=source.created_at,
            updated_at=source.updated_at,
        )
        job_summary = JobSummary(
            id=job.id,
            title=job.title,
            normalized_title=job.normalized_title,
            company_name=job.company_name,
            description_html=job.description_html,
            description_text=job.description_text,
            location_raw=job.location_raw,
            location_normalized=job.location_normalized,
            entry_level_classification=job.entry_level_classification,
            created_at=job.created_at,
            updated_at=job.updated_at,
        )
        posting_summary = JobSourcePostingSummary(
            id=posting.id,
            job_id=posting.job_id,
            source_id=posting.source_id,
            external_job_id=posting.external_job_id,
            requisition_id=posting.requisition_id,
            source_url=posting.source_url,
            apply_url=posting.apply_url,
            canonical_url=posting.canonical_url,
            published_at=posting.published_at,
            first_seen_at=posting.first_seen_at,
            last_seen_at=posting.last_seen_at,
            last_verified_at=posting.last_verified_at,
            closed_at=posting.closed_at,
            created_at=posting.created_at,
            updated_at=posting.updated_at,
        )
        return JobIngestResponse(
            created=created,
            source=source_summary,
            job=job_summary,
            posting=posting_summary,
        )
