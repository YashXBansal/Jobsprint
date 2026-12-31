from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
import math
import re
from typing import List, Optional, Dict, Any, Callable
import time
import random
import logging
import httpx

logger = logging.getLogger(__name__)


@dataclass
class ConnectorSourceConfig:
    ats_provider: str
    company_name: str
    board_identifier: str
    api_region: str = "global"


@dataclass
class RawJobPosting:
    external_job_id: Optional[str]
    title: str
    source_url: str
    apply_url: Optional[str] = None
    location_raw: Optional[str] = None
    description_html: Optional[str] = None
    description_text: Optional[str] = None
    published_at: Optional[datetime] = None
    employment_type_raw: Optional[str] = None
    workplace_type_raw: Optional[str] = None
    requisition_id: Optional[str] = None
    salary_min: Optional[Decimal] = None
    salary_max: Optional[Decimal] = None
    salary_currency: Optional[str] = None
    salary_period: Optional[str] = None
    is_prospect: bool = False
    raw_payload: Dict[str, Any] = field(default_factory=dict)


class ConnectorError(Exception):
    """Base exception for connector errors."""
    pass


class ConnectorRateLimitError(ConnectorError):
    """Raised when the ATS provider returns an HTTP 429 rate limit."""
    def __init__(
        self,
        message: str,
        retry_after: Optional[float] = None,
        retry_after_at: Optional[datetime] = None,
    ):
        super().__init__(message)
        self.retry_after = retry_after
        self.retry_after_at = retry_after_at


@dataclass(frozen=True)
class _RetryAfter:
    delay_seconds: float
    not_before_at: Optional[datetime] = None


class ConnectorHttpError(ConnectorError):
    """Raised on HTTP 4xx or 5xx failures."""
    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


class ConnectorValidationError(ConnectorError):
    """Raised when response payload structure is malformed or invalid."""
    pass


class BaseConnector(ABC):
    """
    Abstract base class for all applicant tracking system (ATS) connectors.
    Maintains a single client lifecycle across retries, handles 429/5xx/timeouts/network errors,
    parses strict Retry-After values, and caps local backoff delays.
    """

    def __init__(
        self,
        timeout: float = 15.0,
        max_retries: int = 3,
        max_retry_delay: float = 30.0,
        transport: Optional[httpx.BaseTransport] = None,
        sleep_func: Optional[Callable[[float], None]] = None,
        clock_func: Optional[Callable[[], datetime]] = None,
    ) -> None:
        self.timeout = timeout
        self.max_retries = max_retries
        self.max_retry_delay = max_retry_delay
        self.transport = transport
        self.sleep_func = sleep_func or time.sleep
        self.clock_func = clock_func or (lambda: datetime.now(timezone.utc))

    def _parse_retry_after_value(
        self, retry_header: Optional[str]
    ) -> Optional[_RetryAfter]:
        if retry_header is None:
            return None

        value = retry_header.strip(" \t")
        if not value:
            return None

        if re.fullmatch(r"[0-9]+", value):
            try:
                delay_seconds = int(value)
                now = self.clock_func()
                if now.tzinfo is None or now.utcoffset() is None:
                    return None
                now_utc = now.astimezone(timezone.utc)
                max_delay = int(
                    (
                        datetime.max.replace(tzinfo=timezone.utc) - now_utc
                    ).total_seconds()
                )
                if delay_seconds > max_delay:
                    return None
                delay = float(delay_seconds)
            except (OverflowError, ValueError):
                return None
            return _RetryAfter(delay) if math.isfinite(delay) else None

        try:
            now = self.clock_func()
            if now.tzinfo is None or now.utcoffset() is None:
                return None
            now_utc = now.astimezone(timezone.utc)
            retry_at = self._parse_http_date(value, now_utc)
            if retry_at is None:
                return None
            delay = (retry_at - now_utc).total_seconds()
            if not math.isfinite(delay):
                return None
            return _RetryAfter(max(0.0, delay), retry_at)
        except (OverflowError, TypeError, ValueError):
            return None

    def _parse_retry_after(self, retry_header: Optional[str]) -> Optional[float]:
        parsed = self._parse_retry_after_value(retry_header)
        return parsed.delay_seconds if parsed is not None else None

    @staticmethod
    def _parse_http_date(value: str, now: datetime) -> Optional[datetime]:
        months = {
            "Jan": 1, "Feb": 2, "Mar": 3, "Apr": 4,
            "May": 5, "Jun": 6, "Jul": 7, "Aug": 8,
            "Sep": 9, "Oct": 10, "Nov": 11, "Dec": 12,
        }
        short_weekdays = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
        long_weekdays = (
            "Monday", "Tuesday", "Wednesday", "Thursday",
            "Friday", "Saturday", "Sunday",
        )
        time_pattern = r"(?P<hour>[0-9]{2}):(?P<minute>[0-9]{2}):(?P<second>[0-9]{2})"

        match = re.fullmatch(
            rf"(?P<weekday>Mon|Tue|Wed|Thu|Fri|Sat|Sun), "
            rf"(?P<day>[0-9]{{2}}) (?P<month>[A-Z][a-z]{{2}}) "
            rf"(?P<year>[0-9]{{4}}) {time_pattern} GMT",
            value,
        )
        if match:
            weekday = short_weekdays.index(match.group("weekday"))
            year = int(match.group("year"))
            month_name = match.group("month")
            month = months.get(month_name)
            if month is None:
                return None
            parsed = BaseConnector._build_http_datetime(match, year, month)
            return parsed if parsed is not None and parsed.weekday() == weekday else None

        match = re.fullmatch(
            rf"(?P<weekday>Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), "
            rf"(?P<day>[0-9]{{2}})-(?P<month>[A-Z][a-z]{{2}})-(?P<year>[0-9]{{2}}) "
            rf"{time_pattern} GMT",
            value,
        )
        if match:
            weekday = long_weekdays.index(match.group("weekday"))
            year = (now.year // 100) * 100 + int(match.group("year"))
            month = months.get(match.group("month"))
            if month is None:
                return None
            try:
                cutoff = now.replace(year=now.year + 50)
            except ValueError:
                cutoff = now.replace(year=now.year + 50, day=28)
            parsed = BaseConnector._build_http_datetime(match, year, month)
            if parsed is None:
                return None
            if parsed > cutoff:
                parsed = BaseConnector._build_http_datetime(match, year - 100, month)
            return parsed if parsed is not None and parsed.weekday() == weekday else None

        match = re.fullmatch(
            rf"(?P<weekday>Mon|Tue|Wed|Thu|Fri|Sat|Sun) "
            rf"(?P<month>[A-Z][a-z]{{2}}) (?P<day> [1-9]|[0-9]{{2}}) "
            rf"{time_pattern} (?P<year>[0-9]{{4}})",
            value,
        )
        if match:
            weekday = short_weekdays.index(match.group("weekday"))
            month = months.get(match.group("month"))
            if month is None:
                return None
            parsed = BaseConnector._build_http_datetime(match, int(match.group("year")), month)
            return parsed if parsed is not None and parsed.weekday() == weekday else None

        return None

    @staticmethod
    def _build_http_datetime(match: Any, year: int, month: int) -> Optional[datetime]:
        try:
            return datetime(
                year,
                month,
                int(match.group("day")),
                int(match.group("hour")),
                int(match.group("minute")),
                int(match.group("second")),
                tzinfo=timezone.utc,
            )
        except ValueError:
            return None

    def _request(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        follow_redirects: bool = True,
    ) -> Any:
        headers = {"User-Agent": "JobSprint-DiscoveryEngine/1.0"}
        retries = 0

        with httpx.Client(
            transport=self.transport,
            timeout=self.timeout,
            follow_redirects=follow_redirects,
        ) as client:
            while True:
                try:
                    response = client.get(url, params=params, headers=headers)

                    if response.status_code == 200:
                        try:
                            return response.json()
                        except Exception as e:
                            raise ConnectorValidationError(f"Malformed JSON response from ATS: {str(e)}")

                    elif response.status_code == 429:
                        retry_after_header = response.headers.get("Retry-After")
                        retry_after = self._parse_retry_after_value(
                            retry_after_header
                        )
                        if retry_after_header is not None and retry_after is None:
                            logger.info(
                                "Provider Retry-After was invalid or unrepresentable."
                            )
                        # HTTP-date is an absolute not-before deadline. Do not
                        # derive an in-process sleep/retry from the application
                        # clock: clock skew could issue another request before
                        # the provider's actual deadline. Persist the deadline
                        # through the run finalizer instead.
                        if retry_after is not None and retry_after.not_before_at is not None:
                            logger.info(
                                "Provider HTTP-date Retry-After requires durable scheduling; "
                                "deferring this connector attempt."
                            )
                            raise ConnectorRateLimitError(
                                "Provider rate limit requires deferring this connector attempt.",
                                retry_after=retry_after.delay_seconds,
                                retry_after_at=retry_after.not_before_at,
                            )
                        retries += 1
                        if retries > self.max_retries:
                            raise ConnectorRateLimitError(
                                "Rate limit exceeded (HTTP 429) after max retries.",
                                retry_after=(
                                    retry_after.delay_seconds
                                    if retry_after is not None
                                    else None
                                ),
                                retry_after_at=(
                                    retry_after.not_before_at
                                    if retry_after is not None
                                    else None
                                ),
                            )

                        if (
                            retry_after is not None
                            and retry_after.delay_seconds > self.max_retry_delay
                        ):
                            logger.info(
                                "Provider Retry-After exceeds connector retry budget; "
                                "deferring this connector attempt."
                            )
                            raise ConnectorRateLimitError(
                                "Provider rate limit requires deferring this connector attempt.",
                                retry_after=retry_after.delay_seconds,
                                retry_after_at=retry_after.not_before_at,
                            )

                        exponential_backoff = 2.0 ** retries + random.uniform(0, 0.5)
                        if retry_after is None:
                            sleep_time = min(exponential_backoff, self.max_retry_delay)
                        else:
                            sleep_time = retry_after.delay_seconds

                        self.sleep_func(sleep_time)
                        continue

                    elif response.status_code >= 500:
                        retries += 1
                        if retries > self.max_retries:
                            raise ConnectorHttpError(f"Server error (HTTP {response.status_code}) after max retries.", response.status_code)
                        
                        sleep_time = min(2.0 ** retries + random.uniform(0, 0.5), self.max_retry_delay)
                        self.sleep_func(sleep_time)
                        continue

                    elif 400 <= response.status_code < 500:
                        raise ConnectorHttpError(f"Client HTTP error {response.status_code} encountered.", response.status_code)

                    else:
                        raise ConnectorHttpError(f"Unexpected HTTP status {response.status_code} encountered.", response.status_code)

                except (httpx.TimeoutException, httpx.RequestError) as exc:
                    retries += 1
                    if retries > self.max_retries:
                        raise ConnectorError(f"Network failure / timeout after max retries: {str(exc)}")
                    
                    sleep_time = min(2.0 ** retries + random.uniform(0, 0.5), self.max_retry_delay)
                    self.sleep_func(sleep_time)
                    continue

    @abstractmethod
    def fetch_postings(self, config: ConnectorSourceConfig) -> List[RawJobPosting]:
        """Fetch and normalize raw job postings using source configuration."""
        pass