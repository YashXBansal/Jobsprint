import re
import unicodedata
import copy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional, Dict, Any, Tuple
from urllib.parse import urlparse, urlunparse

from app.services.connectors.base import RawJobPosting, ConnectorSourceConfig


class NormalizationError(Exception):
    """Raised when job normalization fails due to invalid or malformed input."""
    pass


@dataclass
class NormalizedJob:
    company_name: str
    title: str
    normalized_title: str
    source_url: str
    canonical_url: str
    apply_url: Optional[str] = None
    external_job_id: Optional[str] = None
    requisition_id: Optional[str] = None
    location_raw: Optional[str] = None
    location_normalized: Optional[str] = None
    employment_type: Optional[str] = None
    workplace_type: Optional[str] = None
    description_html: Optional[str] = None
    description_text: Optional[str] = None
    published_at: Optional[datetime] = None
    salary_min: Optional[Decimal] = None
    salary_max: Optional[Decimal] = None
    salary_currency: Optional[str] = None
    salary_period: Optional[str] = None
    dedupe_key: str = ""
    is_prospect: bool = False
    raw_payload: Dict[str, Any] = field(default_factory=dict)


class JobNormalizer:
    """
    Provider-independent normalization engine converting RawJobPosting objects
    into canonical NormalizedJob instances.
    """

    EMPLOYMENT_TYPE_MAP = {
        "full-time": "full_time",
        "fulltime": "full_time",
        "full time": "full_time",
        "permanent": "full_time",
        "part-time": "part_time",
        "parttime": "part_time",
        "part time": "part_time",
        "contract": "contract",
        "contractor": "contract",
        "intern": "internship",
        "internship": "internship",
        "temporary": "temporary",
        "temp": "temporary",
    }

    WORKPLACE_TYPE_MAP = {
        "remote": "remote",
        "wfh": "remote",
        "virtual": "remote",
        "onsite": "onsite",
        "on-site": "onsite",
        "office": "onsite",
        "hybrid": "hybrid",
    }

    @staticmethod
    def normalize_title(title: str) -> Tuple[str, str]:
        if not title or not isinstance(title, str):
            raise NormalizationError("Job title cannot be empty or non-string during normalization.")
        cleaned = " ".join(title.split())
        if not cleaned:
            raise NormalizationError("Job title cannot be empty after whitespace normalization.")
        normalized_unicode = unicodedata.normalize("NFKC", cleaned)
        normalized_title = normalized_unicode.casefold()
        return cleaned, normalized_title

    @staticmethod
    def normalize_canonical_url(url: Optional[str]) -> str:
        if not url or not isinstance(url, str):
            raise NormalizationError("Source URL is required and must be a string.")
        cleaned = url.strip()
        if not cleaned.lower().startswith(("http://", "https://")):
            raise NormalizationError(f"Invalid absolute URL: {cleaned}")
        
        try:
            parsed = urlparse(cleaned)
            scheme = parsed.scheme.lower()
            netloc = parsed.netloc.lower()
            if not netloc:
                raise NormalizationError(f"URL missing hostname: {cleaned}")

            if ":" in netloc:
                host_part, port_str = netloc.rsplit(":", 1)
                if port_str.isdigit():
                    port = int(port_str)
                    if not (0 < port <= 65535):
                        raise NormalizationError(f"Invalid port in URL: {cleaned}")
                else:
                    raise NormalizationError(f"Invalid port in URL: {cleaned}")

            if scheme == "http" and netloc.endswith(":80"):
                netloc = netloc[:-3]
            elif scheme == "https" and netloc.endswith(":443"):
                netloc = netloc[:-4]

            path = parsed.path
            if path and path != "/" and path.endswith("/"):
                path = path.rstrip("/")

            rebuilt = urlunparse((scheme, netloc, path, parsed.params, parsed.query, ""))
            return rebuilt
        except Exception as e:
            if isinstance(e, NormalizationError):
                raise e
            raise NormalizationError(f"Malformed URL '{cleaned}': {str(e)}")

    @staticmethod
    def normalize_apply_url(url: Optional[str]) -> Optional[str]:
        if not url or not isinstance(url, str):
            return None
        cleaned = url.strip()
        if not cleaned.lower().startswith(("http://", "https://")):
            return None
        try:
            parsed = urlparse(cleaned)
            scheme = parsed.scheme.lower()
            netloc = parsed.netloc.lower()
            if not netloc:
                return None
            if scheme == "http" and netloc.endswith(":80"):
                netloc = netloc[:-3]
            elif scheme == "https" and netloc.endswith(":443"):
                netloc = netloc[:-4]
            path = parsed.path
            if path and path != "/" and path.endswith("/"):
                path = path.rstrip("/")
            return urlunparse((scheme, netloc, path, parsed.params, parsed.query, ""))
        except Exception:
            return None

    @classmethod
    def normalize(cls, raw: RawJobPosting, config: ConnectorSourceConfig) -> NormalizedJob:
        if not raw or not isinstance(raw, RawJobPosting):
            raise NormalizationError("A valid RawJobPosting object is required for normalization.")
        if not config or not isinstance(config, ConnectorSourceConfig):
            raise NormalizationError("A valid ConnectorSourceConfig object is required for normalization.")

        if not config.company_name or not isinstance(config.company_name, str) or not config.company_name.strip():
            raise NormalizationError("ConnectorSourceConfig must supply a valid company_name.")

        company_name = config.company_name.strip()
        title, normalized_title = cls.normalize_title(raw.title)

        source_url = raw.source_url.strip() if raw.source_url and isinstance(raw.source_url, str) else ""
        if not source_url:
            raise NormalizationError("RawJobPosting must provide a valid source_url.")
        
        canonical_url = cls.normalize_canonical_url(source_url)
        apply_url = cls.normalize_apply_url(raw.apply_url)

        location_raw = raw.location_raw.strip() if raw.location_raw and isinstance(raw.location_raw, str) else None
        location_normalized = " ".join(location_raw.lower().split()) if location_raw else None

        employment_type = None
        if raw.employment_type_raw and isinstance(raw.employment_type_raw, str):
            emp_key = raw.employment_type_raw.strip().lower()
            employment_type = cls.EMPLOYMENT_TYPE_MAP.get(emp_key, None)

        workplace_type = None
        if raw.workplace_type_raw and isinstance(raw.workplace_type_raw, str):
            work_key = raw.workplace_type_raw.strip().lower()
            workplace_type = cls.WORKPLACE_TYPE_MAP.get(work_key, None)

        description_html = raw.description_html if isinstance(raw.description_html, str) else None
        description_text = raw.description_text if isinstance(raw.description_text, str) else None

        # Published timestamp handling
        published_at = None
        if raw.published_at is not None:
            if isinstance(raw.published_at, datetime):
                dt = raw.published_at
                if dt.tzinfo is None:
                    published_at = dt.replace(tzinfo=timezone.utc)
                else:
                    published_at = dt.astimezone(timezone.utc)
            else:
                raise NormalizationError(f"Invalid published_at timestamp format: {raw.published_at}")

        # Salary normalization & strict validation (reject booleans, non-finite, negative, min > max)
        salary_min = raw.salary_min
        salary_max = raw.salary_max

        def is_valid_salary(val):
            if val is None:
                return True
            if isinstance(val, bool):
                return False
            if isinstance(val, (int, float, Decimal)):
                try:
                    d = Decimal(str(val))
                    return d.is_finite() and d >= 0
                except Exception:
                    return False
            return False

        min_valid = is_valid_salary(salary_min)
        max_valid = is_valid_salary(salary_max)

        d_min = Decimal(str(salary_min)) if salary_min is not None and min_valid else None
        d_max = Decimal(str(salary_max)) if salary_max is not None and max_valid else None

        if not min_valid or not max_valid or (d_min is not None and d_max is not None and d_min > d_max):
            salary_min = None
            salary_max = None
        else:
            salary_min = d_min
            salary_max = d_max

        salary_currency = raw.salary_currency.strip().upper() if raw.salary_currency and isinstance(raw.salary_currency, str) else None
        salary_period = raw.salary_period.strip().lower() if raw.salary_period and isinstance(raw.salary_period, str) else None

        dedupe_key = f"{company_name.lower()}|{normalized_title}|{location_normalized or 'unknown'}"
        raw_payload_copy = copy.deepcopy(raw.raw_payload) if isinstance(raw.raw_payload, dict) else {}

        return NormalizedJob(
            company_name=company_name,
            title=title,
            normalized_title=normalized_title,
            source_url=source_url,
            canonical_url=canonical_url,
            apply_url=apply_url,
            external_job_id=raw.external_job_id,
            requisition_id=raw.requisition_id,
            location_raw=location_raw,
            location_normalized=location_normalized,
            employment_type=employment_type,
            workplace_type=workplace_type,
            description_html=description_html,
            description_text=description_text,
            published_at=published_at,
            salary_min=salary_min,
            salary_max=salary_max,
            salary_currency=salary_currency,
            salary_period=salary_period,
            dedupe_key=dedupe_key,
            is_prospect=raw.is_prospect,
            raw_payload=raw_payload_copy,
        )