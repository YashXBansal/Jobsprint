from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
from typing import List, Optional, Dict, Any, Callable
import time
import random
import httpx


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
    def __init__(self, message: str, retry_after: Optional[float] = None):
        super().__init__(message)
        self.retry_after = retry_after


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
    parses Retry-After (clamped delta-seconds or HTTP-date), and respects max backoff delay.
    """

    def __init__(
        self,
        timeout: float = 15.0,
        max_retries: int = 3,
        max_retry_delay: float = 30.0,
        transport: Optional[httpx.BaseTransport] = None,
        sleep_func: Optional[Callable[[float], None]] = None
    ) -> None:
        self.timeout = timeout
        self.max_retries = max_retries
        self.max_retry_delay = max_retry_delay
        self.transport = transport
        self.sleep_func = sleep_func or time.sleep

    def _parse_retry_after(self, retry_header: Optional[str]) -> Optional[float]:
        if not retry_header:
            return None
        try:
            val = float(retry_header)
            return max(0.0, val)
        except ValueError:
            pass
        try:
            dt = parsedate_to_datetime(retry_header)
            now_dt = datetime.now(timezone.utc)
            delta = (dt - now_dt).total_seconds()
            return max(0.0, delta)
        except Exception:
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
                        retries += 1
                        if retries > self.max_retries:
                            raise ConnectorRateLimitError("Rate limit exceeded (HTTP 429) after max retries.")
                        
                        retry_after_sec = self._parse_retry_after(response.headers.get("Retry-After"))
                        exponential_backoff = 2.0 ** retries + random.uniform(0, 0.5)
                        sleep_time = retry_after_sec if retry_after_sec is not None else exponential_backoff
                        sleep_time = min(sleep_time, self.max_retry_delay)
                        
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