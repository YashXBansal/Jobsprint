import httpx
import pytest
from decimal import Decimal
from app.services.connectors.lever import LeverConnector
from app.services.connectors.base import (
    ConnectorHttpError,
    ConnectorRateLimitError,
    ConnectorValidationError,
    ConnectorError,
    ConnectorSourceConfig,
)


def test_lever_successful_global_retrieval():
    payload = [
        {
            "id": "lever-job-1",
            "text": "Senior Frontend Engineer",
            "hostedUrl": "https://jobs.lever.co/company/lever-job-1",
            "applyUrl": "https://jobs.lever.co/company/lever-job-1/apply",
            "categories": {
                "allLocations": ["San Francisco, CA", "Remote"],
                "commitment": "Full-time",
                "location": "San Francisco, CA"
            },
            "workplaceType": "remote",
            "description": "<p>Build great UI.</p>",
            "descriptionPlain": "Build great UI.",
            "salaryRange": {
                "min": 150000,
                "max": 200000,
                "currency": "usd",
                "interval": "per-year"
            }
        }
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        assert "api.lever.co/v0/postings/company" in str(request.url)
        assert request.url.params.get("mode") == "json"
        assert request.url.params.get("skip") == "0"
        return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Company", board_identifier="company")
    postings = connector.fetch_postings(config)

    assert len(postings) == 1
    assert postings[0].external_job_id == "lever-job-1"
    assert postings[0].title == "Senior Frontend Engineer"
    assert postings[0].source_url == "https://jobs.lever.co/company/lever-job-1"
    assert postings[0].apply_url == "https://jobs.lever.co/company/lever-job-1/apply"
    assert postings[0].location_raw == "San Francisco, CA, Remote"
    assert postings[0].employment_type_raw == "Full-time"
    assert postings[0].workplace_type_raw == "remote"
    assert postings[0].is_prospect is False
    
    assert postings[0].salary_min == Decimal("150000")
    assert postings[0].salary_max == Decimal("200000")
    assert postings[0].salary_currency == "USD"
    assert postings[0].salary_period == "yearly"


def test_lever_successful_eu_retrieval():
    payload = [
        {
            "id": "eu-job-1",
            "text": "Backend Developer",
            "hostedUrl": "https://jobs.eu.lever.co/eucompany/eu-job-1"
        }
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        assert "api.eu.lever.co/v0/postings/eucompany" in str(request.url)
        return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="EUCompany", board_identifier="eucompany", api_region="eu")
    
    postings = connector.fetch_postings(config)
    assert len(postings) == 1
    assert postings[0].external_job_id == "eu-job-1"


def test_lever_board_fetch_postings_follows_redirects():
    requested_urls = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        if "api.lever.co/v0/postings/acme?" in str(request.url):
            return httpx.Response(
                302,
                headers={"Location": "https://api.lever.co/v0/postings/acme-renamed?skip=0&limit=100&mode=json"},
            )
        return httpx.Response(
            200,
            json=[{"id": "job-1", "text": "Backend Role", "hostedUrl": "https://jobs.lever.co/acme-renamed/job-1"}],
        )

    connector = LeverConnector(transport=httpx.MockTransport(handler))
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Acme", board_identifier="acme")
    postings = connector.fetch_postings(config)

    assert len(postings) == 1
    assert postings[0].external_job_id == "job-1"
    assert len(requested_urls) == 2


def test_lever_fetch_posting_global_and_eu_without_pagination():
    uuid_str = "550e8400-e29b-41d4-a716-446655440000"
    payload = {
        "id": uuid_str.upper(),
        "text": "Platform Engineer",
        "hostedUrl": f"https://jobs.lever.co/acme/{uuid_str}",
        "applyUrl": f"https://jobs.lever.co/acme/{uuid_str}/apply",
    }

    def global_handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == f"https://api.lever.co/v0/postings/acme/{uuid_str}"
        assert "skip" not in request.url.params
        assert "limit" not in request.url.params
        return httpx.Response(200, json=payload)

    global_conn = LeverConnector(transport=httpx.MockTransport(global_handler))
    global_cfg = ConnectorSourceConfig(ats_provider="lever", company_name="Acme", board_identifier="acme", api_region="global")
    posting = global_conn.fetch_posting(global_cfg, uuid_str)
    assert posting.external_job_id == uuid_str.upper()
    assert posting.title == "Platform Engineer"

    def eu_handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == f"https://api.eu.lever.co/v0/postings/acme-eu/{uuid_str}"
        assert "skip" not in request.url.params
        return httpx.Response(200, json={**payload, "id": uuid_str, "hostedUrl": f"https://jobs.eu.lever.co/acme-eu/{uuid_str}"})

    eu_conn = LeverConnector(transport=httpx.MockTransport(eu_handler))
    eu_cfg = ConnectorSourceConfig(ats_provider="lever", company_name="Acme EU", board_identifier="acme-eu", api_region="eu")
    eu_posting = eu_conn.fetch_posting(eu_cfg, uuid_str)
    assert eu_posting.external_job_id == uuid_str
    assert eu_posting.source_url.startswith("https://jobs.eu.lever.co/")


def test_lever_fetch_posting_id_mismatch():
    requested_uuid = "550e8400-e29b-41d4-a716-446655440000"
    different_uuid = "11111111-2222-3333-4444-555555555555"
    payload = {
        "id": different_uuid,
        "text": "Other Role",
        "hostedUrl": f"https://jobs.lever.co/acme/{different_uuid}",
    }
    conn = LeverConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload)))
    cfg = ConnectorSourceConfig(ats_provider="lever", company_name="Acme", board_identifier="acme")

    with pytest.raises(ConnectorValidationError) as exc_info:
        conn.fetch_posting(cfg, requested_uuid)
    assert "mismatch" in str(exc_info.value).lower()


def test_lever_fetch_posting_404_malformed_retry_and_no_redirects():
    uuid_str = "550e8400-e29b-41d4-a716-446655440000"
    cfg = ConnectorSourceConfig(ats_provider="lever", company_name="Acme", board_identifier="acme")

    conn_404 = LeverConnector(transport=httpx.MockTransport(lambda r: httpx.Response(404)))
    with pytest.raises(ConnectorHttpError) as exc_404:
        conn_404.fetch_posting(cfg, uuid_str)
    assert exc_404.value.status_code == 404

    conn_malformed = LeverConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"id": uuid_str})))
    with pytest.raises(ConnectorValidationError):
        conn_malformed.fetch_posting(cfg, uuid_str)

    attempts = 0
    sleeps = []

    def retry_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "0.1"})
        return httpx.Response(200, json={"id": uuid_str, "text": "Role", "hostedUrl": f"https://jobs.lever.co/acme/{uuid_str}"})

    conn_retry = LeverConnector(transport=httpx.MockTransport(retry_handler), max_retries=2, sleep_func=lambda s: sleeps.append(s))
    posting = conn_retry.fetch_posting(cfg, uuid_str)
    assert posting.external_job_id == uuid_str
    assert attempts == 2
    assert len(sleeps) == 1

    conn_redirect = LeverConnector(
        transport=httpx.MockTransport(lambda r: httpx.Response(307, headers={"Location": "https://evil.example.com/"}))
    )
    with pytest.raises(ConnectorHttpError) as exc_red:
        conn_redirect.fetch_posting(cfg, uuid_str)
    assert exc_red.value.status_code == 307


def test_lever_salary_recognition_and_edge_cases():
    payload = [
        {
            "id": "job-monthly",
            "text": "Job Monthly",
            "hostedUrl": "https://jobs.lever.co/co/1",
            "salaryRange": {"min": "5000.50", "max": "7000.00", "currency": "eur", "interval": "monthly"}
        },
        {
            "id": "job-unknown-interval",
            "text": "Job Unknown Interval",
            "hostedUrl": "https://jobs.lever.co/co/2",
            "salaryRange": {"min": 4000, "currency": "gbp", "interval": "bi-weekly"}
        },
        {
            "id": "job-missing-salary",
            "text": "Job No Salary",
            "hostedUrl": "https://jobs.lever.co/co/3"
        },
        {
            "id": "job-invalid-salary",
            "text": "Job Invalid Salary",
            "hostedUrl": "https://jobs.lever.co/co/4",
            "salaryRange": {"min": "not-a-number", "max": "also-not"}
        }
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    postings = connector.fetch_postings(config)

    assert len(postings) == 4
    assert postings[0].salary_min == Decimal("5000.50")
    assert postings[0].salary_max == Decimal("7000.00")
    assert postings[0].salary_currency == "EUR"
    assert postings[0].salary_period == "monthly"

    assert postings[1].salary_min == Decimal("4000")
    assert postings[1].salary_max is None
    assert postings[1].salary_currency == "GBP"
    assert postings[1].salary_period is None

    assert postings[2].salary_min is None
    assert postings[2].salary_max is None
    assert postings[2].salary_currency is None
    assert postings[2].salary_period is None

    assert postings[3].salary_min is None
    assert postings[3].salary_max is None


def test_lever_invalid_region():
    connector = LeverConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co", api_region="apac")
    with pytest.raises(ConnectorValidationError) as exc_info:
        connector.fetch_postings(config)
    assert "Invalid Lever API region" in str(exc_info.value)


def test_lever_pagination():
    page1 = [{"id": f"job-{i}", "text": f"Job {i}", "hostedUrl": f"https://jobs.lever.co/co/job-{i}"} for i in range(100)]
    page2 = [{"id": "job-100", "text": "Job 100", "hostedUrl": "https://jobs.lever.co/co/job-100"}]

    def handler(request: httpx.Request) -> httpx.Response:
        skip = int(request.url.params.get("skip", "0"))
        if skip == 0:
            return httpx.Response(200, json=page1)
        elif skip == 100:
            return httpx.Response(200, json=page2)
        return httpx.Response(200, json=[])

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    postings = connector.fetch_postings(config)
    assert len(postings) == 101


def test_lever_empty_board():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Empty", board_identifier="empty")
    postings = connector.fetch_postings(config)
    assert postings == []


def test_lever_invalid_ats_provider():
    connector = LeverConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_lever_invalid_root_response_type():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"not": "an_array"})

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError) as exc_info:
        connector.fetch_postings(config)
    assert "root must be a JSON array" in str(exc_info.value)


def test_lever_invalid_json():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content="invalid json content {{{",
        )

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)

    config = ConnectorSourceConfig(
        ats_provider="lever",
        company_name="Co",
        board_identifier="co",
    )

    with pytest.raises(ConnectorValidationError) as exc_info:
        connector.fetch_postings(config)

    assert "Malformed JSON response" in str(exc_info.value)

def test_lever_normal_and_edge_cases():
    payload = [
        {
            "id": "edge-1",
            "text": "Edge Job 1",
            "hostedUrl": "https://jobs.lever.co/co/edge-1",
            "categories": {
                "commitment": "Part-time",
                "location": "London, UK",
                "team": "Engineering",
            },
            "workplaceType": "hybrid",
            "description": "<p>Hybrid part-time role.</p>",
            "descriptionPlain": "Hybrid part-time role.",
        }
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)

    config = ConnectorSourceConfig(
        ats_provider="lever",
        company_name="Co",
        board_identifier="co",
    )

    postings = connector.fetch_postings(config)

    assert len(postings) == 1

    posting = postings[0]

    assert posting.external_job_id == "edge-1"
    assert posting.title == "Edge Job 1"
    assert posting.source_url == "https://jobs.lever.co/co/edge-1"

    assert posting.employment_type_raw == "Part-time"
    assert posting.workplace_type_raw == "hybrid"
    assert posting.location_raw == "London, UK"

    assert posting.description_html == "<p>Hybrid part-time role.</p>"
    assert posting.description_text == "Hybrid part-time role."

    assert posting.raw_payload["categories"]["team"] == "Engineering"
    assert posting.is_prospect is False


def test_lever_missing_required_posting_id():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[{"text": "Job", "hostedUrl": "https://jobs.lever.co/co/1"}])

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_lever_missing_title():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[{"id": "1", "hostedUrl": "https://jobs.lever.co/co/1"}])

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_lever_missing_hosted_url():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[{"id": "1", "text": "Job"}])

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_lever_http_429_retry():
    attempts = 0
    sleeps = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "0.1"})
        return httpx.Response(200, json=[{"id": "1", "text": "Job", "hostedUrl": "https://jobs.lever.co/co/1"}])

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport, max_retries=2, sleep_func=lambda s: sleeps.append(s))
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    postings = connector.fetch_postings(config)
    assert len(postings) == 1
    assert attempts == 2
    assert len(sleeps) == 1


def test_lever_http_5xx_exhaustion():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport, max_retries=1, sleep_func=lambda s: None)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorHttpError):
        connector.fetch_postings(config)


def test_lever_timeout():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.TimeoutException("Timeout")

    transport = httpx.MockTransport(handler)
    connector = LeverConnector(transport=transport, max_retries=1, sleep_func=lambda s: None)
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorError):
        connector.fetch_postings(config)