"""Deterministic, network-free ATS connector for integration tests.

The fake connector implements the production ``BaseConnector`` interface and
returns deterministic ``RawJobPosting`` objects derived only from the source
configuration.  It never constructs an HTTP client, opens a socket, or calls
an external ATS API.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import logging
import os
import re
import uuid
from typing import List

from app.services.connectors.base import (
    BaseConnector,
    ConnectorError,
    ConnectorRateLimitError,
    ConnectorSourceConfig,
    ConnectorValidationError,
    RawJobPosting,
)
from tests.integration.fake_connector_barrier import (
    BARRIER_NAMESPACE_ENV,
    BLOCK_TIMEOUT_ENV,
    TEST_REDIS_URL_ENV,
    FakeConnectorBarrierError,
    FakeConnectorBarrierTimeout,
    parse_block_timeout,
    validate_barrier_namespace,
    validate_barrier_redis_url,
    wait_at_worker_barrier,
)


SUPPORTED_PROVIDERS = frozenset({"greenhouse", "lever", "ashby"})
DEFAULT_POSTING_COUNT = 2
_BOARD_TOKEN_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
_PUBLISHED_BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)
logger = logging.getLogger(__name__)

SCENARIO_SUCCESS = "success"
SCENARIO_BLOCKING = "blocking"
SCENARIO_PROVIDER_FAILURE = "provider_failure"
SCENARIO_VALID_RETRY_AFTER = "valid_retry_after"
SCENARIO_INVALID_RETRY_AFTER = "invalid_retry_after"
SCENARIO_PARTIAL = "partial"

SCENARIO_PREFIX = "wp4"
_SCENARIO_CODES = {
    "a": SCENARIO_SUCCESS,
    "b": SCENARIO_BLOCKING,
    "c": SCENARIO_PROVIDER_FAILURE,
    "d": SCENARIO_VALID_RETRY_AFTER,
    "e": SCENARIO_INVALID_RETRY_AFTER,
    "f": SCENARIO_PARTIAL,
}
ALL_SCENARIOS = frozenset(_SCENARIO_CODES.values())

# Production-equivalent 429 header inputs fed through the real
# ``BaseConnector._parse_retry_after_value`` parser.
VALID_RETRY_AFTER_SECONDS = 120
VALID_RETRY_AFTER_HEADER = str(VALID_RETRY_AFTER_SECONDS)
INVALID_RETRY_AFTER_HEADER = "not-a-valid-retry-after"


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def resolve_scenario(board_identifier: str) -> str:
    """Resolve a source-specific fake connector scenario from its board id.

    Board identifiers in the reserved ``wp4-`` namespace must use
    ``wp4-<mode-letter>-<suffix>``.  Unknown or malformed scenario selectors
    fail closed; all other board identifiers preserve the historical Mode A
    success behavior.
    """
    board = (board_identifier or "").strip()
    if not board.lower().startswith(f"{SCENARIO_PREFIX}-"):
        return SCENARIO_SUCCESS
    parts = board.split("-", 2)
    if len(parts) != 3 or not parts[2].strip():
        raise ConnectorValidationError(
            "Unknown or invalid FakeConnector scenario."
        )
    if parts[0].strip().lower() != SCENARIO_PREFIX:
        return SCENARIO_SUCCESS
    scenario = _SCENARIO_CODES.get(parts[1].strip().lower())
    if scenario is None:
        raise ConnectorValidationError(
            "Unknown or invalid FakeConnector scenario."
        )
    return scenario


def _provider_identity(provider: str, region: str, board_identifier: str, index: int) -> tuple[str, str]:
    """Return a deterministic ``(external_job_id, source_url)`` pair."""
    seed = _digest(f"{provider}:{region}:{board_identifier}")
    digest = _digest(f"{seed}:{index}")

    if provider == "greenhouse":
        job_id = f"{int(digest[:16], 16) % 10**15:015d}"
        url = f"https://job-boards.greenhouse.io/{board_identifier}/jobs/{job_id}"
        return job_id, url

    if provider == "lever":
        lever_host = "jobs.eu.lever.co" if region == "eu" else "jobs.lever.co"
        posting_id = str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"https://{lever_host}/{board_identifier}/fake-{seed}-{index}",
            )
        )
        url = f"https://{lever_host}/{board_identifier}/{posting_id}"
        return posting_id, url

    slug = f"fake-job-{digest[:16]}"
    external_id = f"ashby-{digest[:16]}"
    url = f"https://jobs.ashbyhq.com/{board_identifier}/{slug}"
    return external_id, url


def _create_barrier_redis_client(redis_url: str):
    """Create the isolated test Redis client used only by Mode B barriers."""
    import redis

    return redis.Redis.from_url(
        redis_url,
        socket_connect_timeout=5,
        socket_timeout=5,
        decode_responses=True,
    )


class FakeConnector(BaseConnector):
    """Deterministic fake ATS connector with zero network I/O."""

    def __init__(self) -> None:
        super().__init__(max_retries=0)

    def _request(self, url: str, params=None, follow_redirects: bool = True) -> None:
        raise RuntimeError("FakeConnector must never perform network I/O.")

    def _success_postings(
        self,
        *,
        config: ConnectorSourceConfig,
        provider: str,
        region: str,
        board_identifier: str,
    ) -> List[RawJobPosting]:
        postings: List[RawJobPosting] = []
        for index in range(DEFAULT_POSTING_COUNT):
            external_job_id, source_url = _provider_identity(
                provider=provider,
                region=region,
                board_identifier=board_identifier,
                index=index,
            )
            seed = _digest(
                f"{provider}:{region}:{board_identifier}:{index}"
            )
            postings.append(
                RawJobPosting(
                    external_job_id=external_job_id,
                    title=f"Fake {provider.title()} Entry Level Role {index + 1}",
                    source_url=source_url,
                    apply_url=source_url,
                    location_raw="Remote",
                    description_html=(
                        "<p>Deterministic synthetic posting generated by "
                        "JobSprint integration tests.</p>"
                    ),
                    description_text=(
                        "Deterministic synthetic posting generated by "
                        "JobSprint integration tests."
                    ),
                    published_at=_PUBLISHED_BASE + timedelta(days=index),
                    employment_type_raw="full_time",
                    workplace_type_raw="remote",
                    requisition_id=f"FAKE-{seed[:10].upper()}",
                    salary_min=Decimal("60000"),
                    salary_max=Decimal("80000"),
                    salary_currency="USD",
                    salary_period="year",
                    is_prospect=False,
                    raw_payload={
                        "synthetic": True,
                        "provider": provider,
                        "api_region": region,
                        "board_identifier": board_identifier,
                        "posting_index": index,
                        "external_job_id": external_job_id,
                        "company_name": config.company_name,
                    },
                )
            )
        return postings

    def _partial_postings(
        self,
        *,
        config: ConnectorSourceConfig,
        provider: str,
        region: str,
        board_identifier: str,
    ) -> List[RawJobPosting]:
        postings = self._success_postings(
            config=config,
            provider=provider,
            region=region,
            board_identifier=board_identifier,
        )
        # One valid synthetic posting plus one deterministically unprocessable
        # posting (empty title) exercises the production partial-result path:
        # the production normalizer rejects the second posting while the first
        # is persisted, yielding status="partial" / PostingProcessingError.
        postings = postings[:1]
        external_job_id, source_url = _provider_identity(
            provider=provider,
            region=region,
            board_identifier=board_identifier,
            index=1,
        )
        postings.append(
            RawJobPosting(
                external_job_id=external_job_id,
                title="",
                source_url=source_url,
                apply_url=source_url,
                location_raw="Remote",
                description_html="",
                description_text="",
                published_at=_PUBLISHED_BASE + timedelta(days=1),
                employment_type_raw="full_time",
                workplace_type_raw="remote",
                requisition_id="FAKE-PARTIAL-INVALID",
                salary_min=Decimal("60000"),
                salary_max=Decimal("80000"),
                salary_currency="USD",
                salary_period="year",
                is_prospect=False,
                raw_payload={
                    "synthetic": True,
                    "provider": provider,
                    "api_region": region,
                    "board_identifier": board_identifier,
                    "posting_index": 1,
                    "external_job_id": external_job_id,
                    "company_name": config.company_name,
                    "scenario": SCENARIO_PARTIAL,
                },
            )
        )
        return postings

    def _run_blocking_mode(
        self,
        *,
        provider: str,
        board_identifier: str,
    ) -> None:
        raw_namespace = os.getenv(BARRIER_NAMESPACE_ENV, "")
        try:
            namespace = validate_barrier_namespace(raw_namespace)
            timeout_seconds = parse_block_timeout(
                os.getenv(BLOCK_TIMEOUT_ENV, "")
            )
        except FakeConnectorBarrierError:
            raise ConnectorValidationError(
                "Invalid FakeConnector blocking configuration."
            ) from None

        raw_redis_url = os.getenv(TEST_REDIS_URL_ENV, "")
        try:
            redis_url = validate_barrier_redis_url(raw_redis_url)
        except FakeConnectorBarrierError:
            raise ConnectorValidationError(
                "Invalid FakeConnector blocking configuration."
            ) from None

        try:
            client = _create_barrier_redis_client(redis_url)
        except Exception:
            logger.warning("WP4_FAKE_CONNECTOR_BARRIER_UNAVAILABLE")
            raise ConnectorValidationError(
                "FakeConnector blocking barrier unavailable."
            ) from None
        try:
            wait_at_worker_barrier(
                client,
                namespace=namespace,
                provider=provider,
                board_identifier=board_identifier,
                timeout_seconds=timeout_seconds,
                log=logger,
            )
        except FakeConnectorBarrierTimeout:
            raise ConnectorError("FakeConnectorBlockingTimeout") from None
        except FakeConnectorBarrierError:
            logger.warning("WP4_FAKE_CONNECTOR_BARRIER_UNAVAILABLE")
            raise ConnectorValidationError(
                "FakeConnector blocking barrier unavailable."
            ) from None
        except Exception:
            logger.warning("WP4_FAKE_CONNECTOR_BARRIER_UNAVAILABLE")
            raise ConnectorValidationError(
                "FakeConnector blocking barrier unavailable."
            ) from None
        finally:
            try:
                client.close()
            except Exception:
                pass

    def fetch_postings(self, config: ConnectorSourceConfig) -> List[RawJobPosting]:
        logger.info("WP3C_FAKE_CONNECTOR_FETCH")
        if not isinstance(config, ConnectorSourceConfig):
            raise ConnectorValidationError(
                "FakeConnector requires a ConnectorSourceConfig."
            )

        provider = (config.ats_provider or "").strip().lower()
        if provider not in SUPPORTED_PROVIDERS:
            raise ConnectorValidationError(
                f"Unsupported fake ATS provider: {provider!r}."
            )

        board_identifier = (config.board_identifier or "").strip()
        if not board_identifier:
            raise ConnectorValidationError(
                "FakeConnector requires a non-empty board_identifier."
            )
        if not _BOARD_TOKEN_RE.match(board_identifier):
            raise ConnectorValidationError(
                "FakeConnector requires a provider-valid board_identifier "
                "matching ^[a-zA-Z0-9_-]+$."
            )

        scenario = resolve_scenario(board_identifier)
        region = (config.api_region or "global").strip().lower() or "global"

        if scenario == SCENARIO_SUCCESS:
            return self._success_postings(
                config=config,
                provider=provider,
                region=region,
                board_identifier=board_identifier,
            )

        if scenario == SCENARIO_BLOCKING:
            self._run_blocking_mode(
                provider=provider,
                board_identifier=board_identifier,
            )
            return self._success_postings(
                config=config,
                provider=provider,
                region=region,
                board_identifier=board_identifier,
            )

        if scenario == SCENARIO_PROVIDER_FAILURE:
            logger.info("WP4_FAKE_CONNECTOR_PROVIDER_FAILURE")
            raise ConnectorError("Synthetic provider failure.")

        if scenario == SCENARIO_VALID_RETRY_AFTER:
            parsed = self._parse_retry_after_value(VALID_RETRY_AFTER_HEADER)
            if parsed is None:
                raise ConnectorValidationError(
                    "FakeConnector Retry-After parser rejected a valid header."
                )
            logger.info("WP4_FAKE_CONNECTOR_RATE_LIMIT_VALID_RETRY_AFTER")
            raise ConnectorRateLimitError(
                "Provider rate limit requires deferring this connector attempt.",
                retry_after=parsed.delay_seconds,
                retry_after_at=parsed.not_before_at,
            )

        if scenario == SCENARIO_INVALID_RETRY_AFTER:
            parsed = self._parse_retry_after_value(INVALID_RETRY_AFTER_HEADER)
            if parsed is not None:
                raise ConnectorValidationError(
                    "FakeConnector Retry-After parser accepted an invalid header."
                )
            logger.info("Provider Retry-After was invalid or unrepresentable.")
            logger.info("WP4_FAKE_CONNECTOR_RATE_LIMIT_INVALID_RETRY_AFTER")
            raise ConnectorRateLimitError(
                "Rate limit exceeded (HTTP 429) after max retries.",
                retry_after=None,
                retry_after_at=None,
            )

        if scenario == SCENARIO_PARTIAL:
            logger.info("WP4_FAKE_CONNECTOR_PARTIAL")
            return self._partial_postings(
                config=config,
                provider=provider,
                region=region,
                board_identifier=board_identifier,
            )

        raise ConnectorValidationError(
            "Unknown or invalid FakeConnector scenario."
        )


def fake_connector_factory(provider: str, api_region: str) -> BaseConnector:
    """Connector factory compatible with ``build_discovery_runtime``."""
    normalized_provider = (provider or "").strip().lower()
    if normalized_provider not in SUPPORTED_PROVIDERS:
        raise ConnectorValidationError(
            f"Unsupported fake ATS provider: {normalized_provider!r}."
        )
    # ``api_region`` is accepted as part of the production factory contract and
    # applied deterministically by ``fetch_postings`` from the source config.
    del api_region
    return FakeConnector()


__all__ = [
    "ALL_SCENARIOS",
    "DEFAULT_POSTING_COUNT",
    "FakeConnector",
    "INVALID_RETRY_AFTER_HEADER",
    "SCENARIO_BLOCKING",
    "SCENARIO_INVALID_RETRY_AFTER",
    "SCENARIO_PARTIAL",
    "SCENARIO_PROVIDER_FAILURE",
    "SCENARIO_SUCCESS",
    "SCENARIO_VALID_RETRY_AFTER",
    "SUPPORTED_PROVIDERS",
    "VALID_RETRY_AFTER_HEADER",
    "VALID_RETRY_AFTER_SECONDS",
    "fake_connector_factory",
    "resolve_scenario",
]
