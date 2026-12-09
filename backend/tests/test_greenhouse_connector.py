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
            return httpx.Response(429, headers={"Retry-After": "0.1"})
        return httpx.Response(200, json={"jobs": [{"id": 1, "title": "Job 1", "absolute_url": "https://example.com/1"}]})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=3, sleep_func=mock_sleep)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="ratelimited")
    postings = connector.fetch_postings(config)
    assert len(postings) == 1
    assert attempts == 3
    assert len(sleeps) == 2
    assert sleeps[0] == 0.1


def test_greenhouse_http_429_exhausted_retries():
    attempts = 0
    sleeps = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(429, headers={"Retry-After": "0.1"})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=2, sleep_func=lambda s: sleeps.append(s))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="ratelimit-exhaust")
    with pytest.raises(ConnectorRateLimitError) as exc_info:
        connector.fetch_postings(config)
    assert "Rate limit exceeded" in str(exc_info.value)
    assert attempts == 3  # Initial attempt + 2 retries
    assert len(sleeps) == 2


def test_greenhouse_http_429_max_retry_delay_respected():
    sleeps = []

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "100.0"})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=1, max_retry_delay=2.5, sleep_func=lambda s: sleeps.append(s))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="delay-cap")
    with pytest.raises(ConnectorRateLimitError):
        connector.fetch_postings(config)
    
    assert len(sleeps) == 1
    assert sleeps[0] <= 2.5


def test_greenhouse_http_429_http_date_retry_after():
    attempts = 0
    sleeps = []

    def mock_sleep(seconds: float):
        sleeps.append(seconds)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            future_dt = datetime.now(timezone.utc) + timedelta(seconds=1.5)
            date_str = future_dt.strftime("%a, %d %b %Y %H:%M:%S GMT")
            return httpx.Response(429, headers={"Retry-After": date_str})
        return httpx.Response(200, json={"jobs": [{"id": 1, "title": "Job 1", "absolute_url": "https://example.com/1"}]})

    transport = httpx.MockTransport(handler)
    connector = GreenhouseConnector(transport=transport, max_retries=3, sleep_func=mock_sleep)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="ratelimited-future-date")
    postings = connector.fetch_postings(config)
    assert len(postings) == 1
    assert attempts == 2
    assert len(sleeps) == 1
    assert sleeps[0] >= 0.0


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