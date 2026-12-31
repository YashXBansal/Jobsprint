import httpx
import pytest
from datetime import datetime, timezone, timedelta
from app.services.connectors.greenhouse import GreenhouseConnector
from app.services.connectors.base import (
    ConnectorHttpError,
    ConnectorRateLimitError,
    ConnectorValidationError,
    ConnectorError,
    ConnectorSourceConfig,
    RawJobPosting,
)


def test_greenhouse_successful_retrieval():
    payload = {
        "jobs": [
            {
                "id": 12345,
                "title": "Software Engineer, Backend",
                "absolute_url": "https://boards.greenhouse.io/stripe/jobs/12345",
                "location": {"name": "Bengaluru, Karnataka, India"},
                "content": "<p>We are looking for a backend engineer...</p>",
                "requisition_id": "REQ-001",
                "internal_job_id": 999
            },
            {
                "id": 67890,
                "title": "General Talent Pool",
                "absolute_url": "https://boards.greenhouse.io/stripe/jobs/67890",
                "location": {"name": "Remote"},
                "content": "<p>Join our talent community.</p>",
                "requisition_id": None,
                "internal_job_id": None
            }
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert "stripe/jobs" in str(request.url)
        assert request.url.params.get("content") == "true"
        return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="stripe")
    postings = connector.fetch_postings(config)

    assert len(postings) == 2
    assert postings[0].external_job_id == "12345"
    assert postings[0].title == "Software Engineer, Backend"
    assert postings[0].source_url == "https://boards.greenhouse.io/stripe/jobs/12345"
    assert postings[0].apply_url is None
    assert postings[0].location_raw == "Bengaluru, Karnataka, India"
    assert "<p>We are looking" in postings[0].description_html
    assert postings[0].requisition_id == "REQ-001"
    assert postings[0].is_prospect is False
    assert postings[0].raw_payload["id"] == 12345

    assert postings[1].external_job_id == "67890"
    assert postings[1].is_prospect is True


def test_greenhouse_board_fetch_postings_follows_redirects():
    requested_urls = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        if str(request.url) == "https://boards-api.greenhouse.io/v1/boards/acme/jobs?content=true":
            return httpx.Response(
                302,
                headers={"Location": "https://boards-api.greenhouse.io/v1/boards/acme-new/jobs?content=true"},
            )
        return httpx.Response(
            200,
            json={
                "jobs": [
                    {
                        "id": 12345,
                        "title": "Backend Engineer",
                        "absolute_url": "https://boards.greenhouse.io/acme-new/jobs/12345",
                        "internal_job_id": 100,
                    }
                ]
            },
        )

    connector = GreenhouseConnector(transport=httpx.MockTransport(handler))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Acme", board_identifier="acme")
    postings = connector.fetch_postings(config)

    assert len(postings) == 1
    assert postings[0].external_job_id == "12345"
    assert len(requested_urls) == 2


def test_greenhouse_fetch_posting_success():
    payload = {
        "id": 12345,
        "title": "Staff Backend Engineer",
        "absolute_url": "https://boards.greenhouse.io/acme/jobs/12345",
        "location": {"name": "Remote"},
        "content": "<p>Role details</p>",
        "requisition_id": "REQ-123",
        "internal_job_id": 888,
    }
    requested_urls = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        assert str(request.url) == "https://boards-api.greenhouse.io/v1/boards/acme/jobs/12345"
        assert "content" not in request.url.params
        return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Acme", board_identifier="acme")

    posting = connector.fetch_posting(config, "12345")
    assert isinstance(posting, RawJobPosting)
    assert posting.external_job_id == "12345"
    assert posting.title == "Staff Backend Engineer"
    assert posting.source_url == "https://boards.greenhouse.io/acme/jobs/12345"
    assert posting.is_prospect is False
    assert len(requested_urls) == 1


def test_greenhouse_fetch_posting_id_mismatch():
    payload = {
        "id": 99999,
        "title": "Different Posting",
        "absolute_url": "https://boards.greenhouse.io/acme/jobs/99999",
        "internal_job_id": 12345,
    }
    connector = GreenhouseConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload)))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Acme", board_identifier="acme")

    with pytest.raises(ConnectorValidationError) as exc_info:
        connector.fetch_posting(config, "12345")
    assert "mismatch" in str(exc_info.value).lower()


def test_greenhouse_fetch_posting_404_and_malformed_payload():
    def not_found_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": "Not found"})

    connector_404 = GreenhouseConnector(transport=httpx.MockTransport(not_found_handler))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Acme", board_identifier="acme")

    with pytest.raises(ConnectorHttpError) as exc_404:
        connector_404.fetch_posting(config, "99999")
    assert exc_404.value.status_code == 404

    connector_malformed = GreenhouseConnector(
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"id": 12345}))
    )
    with pytest.raises(ConnectorValidationError):
        connector_malformed.fetch_posting(config, "12345")


def test_greenhouse_fetch_posting_retry_and_no_redirects():
    attempts = 0
    sleeps = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "0.1"})
        if attempts == 2:
            return httpx.Response(302, headers={"Location": "https://evil.example.com/phish"})
        return httpx.Response(
            200,
            json={
                "id": 12345,
                "title": "Backend Engineer",
                "absolute_url": "https://boards.greenhouse.io/acme/jobs/12345",
                "internal_job_id": None,
            },
        )

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=2, sleep_func=lambda s: sleeps.append(s))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Acme", board_identifier="acme")

    with pytest.raises(ConnectorHttpError) as redirect_exc:
        connector.fetch_posting(config, "12345")
    assert redirect_exc.value.status_code == 302
    assert attempts == 2
    assert len(sleeps) == 1

    retry_attempts = 0

    def retry_handler(request: httpx.Request) -> httpx.Response:
        nonlocal retry_attempts
        retry_attempts += 1
        if retry_attempts == 1:
            return httpx.Response(503)
        return httpx.Response(
            200,
            json={
                "id": 12345,
                "title": "Backend Engineer",
                "absolute_url": "https://boards.greenhouse.io/acme/jobs/12345",
                "internal_job_id": None,
            },
        )

    connector_ok = GreenhouseConnector(transport=httpx.MockTransport(retry_handler), max_retries=2, sleep_func=lambda s: None)
    posting = connector_ok.fetch_posting(config, "12345")
    assert posting.external_job_id == "12345"
    assert posting.is_prospect is True
    assert retry_attempts == 2


def test_greenhouse_fetch_board_metadata():
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://boards-api.greenhouse.io/v1/boards/acme"
        return httpx.Response(200, json={"id": 42, "name": "Acme Corporation"})

    connector = GreenhouseConnector(transport=httpx.MockTransport(handler))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Fallback", board_identifier="acme")
    meta = connector.fetch_board_metadata(config)
    assert meta["name"] == "Acme Corporation"
    assert meta["raw_payload"]["id"] == 42

    bad_connector = GreenhouseConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"id": 42})))
    with pytest.raises(ConnectorValidationError):
        bad_connector.fetch_board_metadata(config)


def test_greenhouse_fetch_board_metadata_no_redirects():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(302, headers={"Location": "https://evil.example.com/board"})

    connector = GreenhouseConnector(transport=httpx.MockTransport(handler))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Fallback", board_identifier="acme")

    with pytest.raises(ConnectorHttpError) as exc_info:
        connector.fetch_board_metadata(config)
    assert exc_info.value.status_code == 302
    assert calls == 1


def test_greenhouse_empty_board():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": []})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Empty", board_identifier="emptyboard")
    postings = connector.fetch_postings(config)
    assert postings == []


def test_greenhouse_invalid_ats_provider():
    connector = GreenhouseConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Stripe", board_identifier="stripe")
    with pytest.raises(ConnectorValidationError) as exc_info:
        connector.fetch_postings(config)
    assert "Invalid ATS provider" in str(exc_info.value)


def test_greenhouse_missing_board_identifier():
    connector = GreenhouseConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_greenhouse_invalid_board_identifier():
    requested_urls = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        return httpx.Response(404, json={"error": "Board not found"})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)

    config = ConnectorSourceConfig(
        ats_provider="greenhouse",
        company_name="Stripe",
        board_identifier="invalid!board#id",
    )

    with pytest.raises(ConnectorHttpError) as exc_info:
        connector.fetch_postings(config)

    assert exc_info.value.status_code == 404
    assert len(requested_urls) == 1
    assert "invalid%21board%23id" in requested_urls[0]


def test_greenhouse_invalid_json():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content="Not JSON")

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="testboard")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_greenhouse_invalid_root_response_structure():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=["not", "an", "object"])

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="testboard")
    with pytest.raises(ConnectorValidationError) as exc_info:
        connector.fetch_postings(config)
    assert "root must be a JSON object" in str(exc_info.value)


def test_greenhouse_invalid_jobs_array():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": "not_an_array"})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="testboard")
    with pytest.raises(ConnectorValidationError) as exc_info:
        connector.fetch_postings(config)
    assert "'jobs' must be an array" in str(exc_info.value)


def test_greenhouse_invalid_posting_item_type():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": ["not_a_dict"]})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="testboard")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_greenhouse_missing_required_posting_id():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": [{"title": "No ID", "absolute_url": "https://example.com/1"}]})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="testboard")
    with pytest.raises(ConnectorValidationError) as exc_info:
        connector.fetch_postings(config)
    assert "missing required 'id'" in str(exc_info.value)


def test_greenhouse_missing_title():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": [{"id": 1, "absolute_url": "https://example.com/1"}]})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="testboard")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_greenhouse_missing_absolute_url():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": [{"id": 1, "title": "Job"}]})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="testboard")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_greenhouse_http_404():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": "Not found"})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="nonexistent")
    with pytest.raises(ConnectorHttpError) as exc_info:
        connector.fetch_postings(config)
    assert exc_info.value.status_code == 404


def test_greenhouse_http_429_delta_seconds_retry_after():
    attempts = 0
    sleeps = []

    def mock_sleep(seconds: float):
        sleeps.append(seconds)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return httpx.Response(429, headers={"Retry-After": "1"})
        return httpx.Response(200, json={"jobs": [{"id": 1, "title": "Job 1", "absolute_url": "https://example.com/1"}]})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=3, sleep_func=mock_sleep)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="ratelimited")
    postings = connector.fetch_postings(config)
    assert len(postings) == 1
    assert attempts == 3
    assert len(sleeps) == 2
    assert sleeps[0] == 1.0


def test_greenhouse_http_429_exhausted_retries():
    attempts = 0
    sleeps = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(429, headers={"Retry-After": "1"})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=2, sleep_func=lambda s: sleeps.append(s))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="ratelimit-exhaust")
    with pytest.raises(ConnectorRateLimitError) as exc_info:
        connector.fetch_postings(config)
    assert "Rate limit exceeded" in str(exc_info.value)
    assert exc_info.value.retry_after == 1.0
    assert exc_info.value.retry_after_at is None
    assert attempts == 3  # Initial attempt + 2 retries
    assert len(sleeps) == 2


def test_greenhouse_http_429_local_backoff_is_capped():
    sleeps = []
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429)
        return httpx.Response(200, json={"jobs": []})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=1, max_retry_delay=0.25, sleep_func=lambda s: sleeps.append(s))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="delay-cap")
    assert connector.fetch_postings(config) == []
    assert sleeps == [0.25]


def test_greenhouse_http_429_long_provider_delay_defers_without_sleep(caplog):
    attempts = 0
    sleeps = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "120"})
        return httpx.Response(200, json={"jobs": []})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(
        transport=transport,
        max_retries=1,
        max_retry_delay=2.5,
        sleep_func=lambda seconds: sleeps.append(seconds),
    )
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="long-delay")
    with pytest.raises(ConnectorRateLimitError) as exc_info:
        connector.fetch_postings(config)
    assert exc_info.value.retry_after == 120.0
    assert exc_info.value.retry_after_at is None
    assert "120" not in str(exc_info.value)
    assert attempts == 1
    assert sleeps == []
    assert "120" not in caplog.text


def test_greenhouse_http_429_short_provider_date_defers_with_absolute_deadline():
    attempts = 0
    sleeps = []
    true_now = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    retry_at = true_now + timedelta(seconds=60)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(
            429,
            headers={"Retry-After": retry_at.strftime("%a, %d %b %Y %H:%M:%S GMT")},
        )

    connector = GreenhouseConnector(
        transport=httpx.MockTransport(handler),
        max_retries=3,
        max_retry_delay=40,
        sleep_func=sleeps.append,
        # The app clock is 30 seconds ahead, so the parsed relative delay is
        # only 30 seconds (inside the local retry budget). The absolute date
        # must still be deferred rather than slept/retried locally.
        clock_func=lambda: true_now + timedelta(seconds=30),
    )
    config = ConnectorSourceConfig(
        ats_provider="greenhouse",
        company_name="Stripe",
        board_identifier="short-date",
    )

    with pytest.raises(ConnectorRateLimitError) as exc_info:
        connector.fetch_postings(config)

    assert attempts == 1
    assert sleeps == []
    assert exc_info.value.retry_after == 30.0
    assert exc_info.value.retry_after_at == retry_at


def test_greenhouse_http_429_long_provider_date_defers_with_absolute_deadline():
    attempts = 0
    sleeps = []
    retry_at = datetime(2025, 1, 1, 0, 1, 0, tzinfo=timezone.utc)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(
            429,
            headers={"Retry-After": retry_at.strftime("%a, %d %b %Y %H:%M:%S GMT")},
        )

    connector = GreenhouseConnector(
        transport=httpx.MockTransport(handler),
        max_retries=3,
        max_retry_delay=10,
        sleep_func=sleeps.append,
        clock_func=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc),
    )
    config = ConnectorSourceConfig(
        ats_provider="greenhouse",
        company_name="Stripe",
        board_identifier="long-date",
    )

    with pytest.raises(ConnectorRateLimitError) as exc_info:
        connector.fetch_postings(config)
    assert attempts == 1
    assert sleeps == []
    assert exc_info.value.retry_after == 60.0
    assert exc_info.value.retry_after_at == retry_at


def test_greenhouse_http_429_http_date_already_past_to_app_still_defers():
    attempts = 0
    sleeps = []
    true_now = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    retry_at = true_now + timedelta(seconds=60)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(
            429,
            headers={"Retry-After": retry_at.strftime("%a, %d %b %Y %H:%M:%S GMT")},
        )

    connector = GreenhouseConnector(
        transport=httpx.MockTransport(handler),
        max_retries=3,
        max_retry_delay=40,
        sleep_func=sleeps.append,
        # The application clock is ahead of the provider/reference clock and
        # believes the deadline has passed. Preserve the absolute deadline.
        clock_func=lambda: true_now + timedelta(seconds=120),
    )
    config = ConnectorSourceConfig(
        ats_provider="greenhouse",
        company_name="Stripe",
        board_identifier="past-to-app-date",
    )

    with pytest.raises(ConnectorRateLimitError) as exc_info:
        connector.fetch_postings(config)

    assert attempts == 1
    assert sleeps == []
    assert exc_info.value.retry_after == 0.0
    assert exc_info.value.retry_after_at == retry_at

@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("0", 0.0),
        ("00012", 12.0),
        (" \t12\t ", 12.0),
    ],
)
def test_greenhouse_retry_after_accepts_ascii_delta_seconds(header, expected):
    connector = GreenhouseConnector(clock_func=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc))
    assert connector._parse_retry_after(header) == expected


@pytest.mark.parametrize(
    "header",
    [
        "",
        " ",
        "+1",
        "-1",
        "1.5",
        "1e2",
        "١٢",
        "１２",
        "\n12",
        "12\n",
        "\u00a012",
        "9" * 400,
        "253402300800",
    ],
)
def test_greenhouse_retry_after_rejects_non_delta_and_non_http_date_values(header):
    connector = GreenhouseConnector(clock_func=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc))
    assert connector._parse_retry_after(header) is None


@pytest.mark.parametrize(
    "header",
    [
        "Wed, 01 Jan 2025 00:00:10 GMT",
        "Wednesday, 01-Jan-25 00:00:10 GMT",
        "Wed Jan  1 00:00:10 2025",
    ],
)
def test_greenhouse_retry_after_accepts_http_date_formats(header):
    connector = GreenhouseConnector(clock_func=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc))
    assert connector._parse_retry_after(header) == 10.0


def test_greenhouse_retry_after_date_retains_absolute_deadline():
    connector = GreenhouseConnector(
        clock_func=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc)
    )
    parsed = connector._parse_retry_after_value(
        "Wed, 01 Jan 2025 00:00:10 GMT"
    )
    assert parsed is not None
    assert parsed.delay_seconds == 10.0
    assert parsed.not_before_at == datetime(
        2025, 1, 1, 0, 0, 10, tzinfo=timezone.utc
    )


@pytest.mark.parametrize(
    "header",
    [
        "Thu, 01 Jan 2025 00:00:10 GMT",
        "Wed, 32 Jan 2025 00:00:10 GMT",
        "Wed, 01 Jan 2025 00:00:10 +0000",
        "Wed, 01 Jan 2025 00:00:10 UTC",
        "Wednesday, 01-Jan-25 00:00:10 PST",
        "Wed Jan  1 00:00:10 2025 GMT",
        "Wed, 01 Jan 2025 00:00:10 GMT extra",
    ],
)
def test_greenhouse_retry_after_rejects_invalid_http_dates(header):
    connector = GreenhouseConnector(clock_func=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc))
    assert connector._parse_retry_after(header) is None


def test_greenhouse_retry_after_past_http_date_is_zero():
    connector = GreenhouseConnector(clock_func=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc))
    assert connector._parse_retry_after("Tue, 31 Dec 2024 23:59:59 GMT") == 0.0
    parsed = connector._parse_retry_after_value(
        "Tue, 31 Dec 2024 23:59:59 GMT"
    )
    assert parsed is not None and parsed.delay_seconds == 0.0


def test_greenhouse_http_5xx_exhausted_retries():
    attempts = 0
    sleeps = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(500, json={"error": "Internal Error"})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=2, sleep_func=lambda s: sleeps.append(s))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="brokenboard")
    with pytest.raises(ConnectorHttpError) as exc_info:
        connector.fetch_postings(config)
    assert exc_info.value.status_code == 500
    assert attempts == 3  # Initial + 2 retries
    assert len(sleeps) == 2


def test_greenhouse_timeout_and_retry_exhaustion():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.TimeoutException("Connection timed out")

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=1, sleep_func=lambda s: None)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="timeoutboard")
    with pytest.raises(ConnectorError) as exc_info:
        connector.fetch_postings(config)
    assert "Network failure / timeout" in str(exc_info.value)


def test_greenhouse_connection_error_and_retry_exhaustion():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("Connection refused")

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=1, sleep_func=lambda s: None)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="connerrorboard")
    with pytest.raises(ConnectorError) as exc_info:
        connector.fetch_postings(config)
    assert "Network failure / timeout" in str(exc_info.value)