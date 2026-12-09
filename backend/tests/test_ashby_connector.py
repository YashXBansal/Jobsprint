import httpx
import pytest
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from app.services.connectors.ashby import AshbyConnector
from app.services.connectors.base import (
    ConnectorHttpError,
    ConnectorRateLimitError,
    ConnectorValidationError,
    ConnectorError,
    ConnectorSourceConfig,
)


def test_ashby_successful_retrieval():
    payload = {
        "apiVersion": "1",
        "jobs": [
            {
                "title": "Software Engineer",
                "jobUrl": "https://jobs.ashbyhq.com/company/job-1",
                "applyUrl": "https://jobs.ashbyhq.com/company/job-1/apply",
                "location": "New York, NY",
                "descriptionHtml": "<p>Build backend systems.</p>",
                "descriptionPlain": "Build backend systems.",
                "publishedAt": "2026-10-15T08:00:00Z",
                "employmentType": "FullTime",
                "workplaceType": "Remote",
                "isListed": True,
                "compensation": {
                    "compensationTierSummary": "$160K – $210K",
                    "summaryComponents": [
                        {
                            "compensationType": "Salary",
                            "minValue": 160000,
                            "maxValue": 210000,
                            "currencyCode": "USD",
                            "interval": "1 YEAR"
                        },
                        {
                            "compensationType": "Bonus",
                            "minValue": 10000,
                            "maxValue": 20000,
                            "currencyCode": "USD",
                            "interval": "1 YEAR"
                        },
                        {
                            "compensationType": "EquityPercentage",
                            "minValue": 0.1,
                            "maxValue": 0.5,
                            "currencyCode": "USD",
                            "interval": "1 YEAR"
                        }
                    ]
                }
            },
            {
                "title": "Unlisted Role",
                "jobUrl": "https://jobs.ashbyhq.com/company/unlisted",
                "isListed": False
            }
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert "api.ashbyhq.com/posting-api/job-board/company" in str(request.url)
        assert request.url.params.get("includeCompensation") == "true"
        return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Company", board_identifier="company")
    postings = connector.fetch_postings(config)

    assert len(postings) == 1
    assert postings[0].external_job_id is None
    assert postings[0].title == "Software Engineer"
    assert postings[0].source_url == "https://jobs.ashbyhq.com/company/job-1"
    assert postings[0].apply_url == "https://jobs.ashbyhq.com/company/job-1/apply"
    assert postings[0].location_raw == "New York, NY"
    assert postings[0].employment_type_raw == "full_time"
    assert postings[0].workplace_type_raw == "remote"
    assert postings[0].published_at == datetime(2026, 10, 15, 8, 0, tzinfo=timezone.utc)
    assert postings[0].published_at.tzinfo is not None

    # Salary extracted correctly, Bonus and EquityPercentage strictly excluded
    assert postings[0].salary_min == Decimal("160000")
    assert postings[0].salary_max == Decimal("210000")
    assert postings[0].salary_currency == "USD"
    assert postings[0].salary_period == "yearly"


def test_ashby_board_fetch_postings_follows_redirects():
    requested_urls = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        if str(request.url) == "https://api.ashbyhq.com/posting-api/job-board/company?includeCompensation=true":
            return httpx.Response(
                302,
                headers={"Location": "https://api.ashbyhq.com/posting-api/job-board/company-new?includeCompensation=true"},
            )
        return httpx.Response(
            200,
            json={
                "jobs": [
                    {
                        "title": "Software Engineer",
                        "jobUrl": "https://jobs.ashbyhq.com/company-new/job-1",
                        "isListed": True,
                    }
                ]
            },
        )

    connector = AshbyConnector(transport=httpx.MockTransport(handler))
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Company", board_identifier="company")
    postings = connector.fetch_postings(config)

    assert len(postings) == 1
    assert postings[0].title == "Software Engineer"
    assert len(requested_urls) == 2


def test_ashby_lookup_listed_and_unlisted_exact_match_and_no_match():
    unlisted_item = {
        "title": "Unlisted Secret Role",
        "jobUrl": "https://jobs.ashbyhq.com/company/Secret-Role-42/",
        "isListed": False,
        "location": "Remote",
    }
    listed_item = {
        "title": "Listed Role",
        "jobUrl": "https://jobs.ashbyhq.com/company/listed-role-1",
        "isListed": True,
        "location": "NYC",
    }
    payload = {"jobs": [listed_item, unlisted_item]}

    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Company", board_identifier="company")

    # fetch_postings continues to exclude unlisted postings
    listed_only = connector.fetch_postings(config)
    assert [p.title for p in listed_only] == ["Listed Role"]

    # Manual lookup matches unlisted posting by canonical jobUrl (preserving path case, stripping trailing slash/fragment)
    matched_unlisted = connector.lookup_posting_by_canonical_url(
        config,
        "https://jobs.ashbyhq.com/company/Secret-Role-42#overview",
    )
    assert matched_unlisted is not None
    assert matched_unlisted.title == "Unlisted Secret Role"
    assert matched_unlisted.external_job_id is None
    assert matched_unlisted.raw_payload == unlisted_item
    assert matched_unlisted.raw_payload["isListed"] is False

    # Case mismatch in posting path does NOT match
    assert (
        connector.lookup_posting_by_canonical_url(
            config,
            "https://jobs.ashbyhq.com/company/secret-role-42",
        )
        is None
    )

    # Manual lookup also matches listed posting
    matched_listed = connector.lookup_posting_by_canonical_url(
        config,
        "https://jobs.ashbyhq.com/company/listed-role-1",
    )
    assert matched_listed is not None
    assert matched_listed.title == "Listed Role"
    assert matched_listed.external_job_id is None

    # Non-matching posting slug returns None rather than guessing
    assert (
        connector.lookup_posting_by_canonical_url(
            config,
            "https://jobs.ashbyhq.com/company/different-role",
        )
        is None
    )


def test_ashby_lookup_accepts_explicit_port_443_identity():
    connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"jobs": []})))
    submitted_norm = connector._normalize_ashby_job_url("HTTPS://JOBS.ASHBYHQ.COM:443/company/Role-Slug/#top")
    provider_norm = connector._normalize_ashby_job_url("https://jobs.ashbyhq.com/company/Role-Slug")
    assert submitted_norm == provider_norm == "https://jobs.ashbyhq.com/company/Role-Slug"

    payload = {
        "jobs": [
            {
                "title": "Port 443 Role",
                "jobUrl": "https://jobs.ashbyhq.com/company/Role-Slug",
                "isListed": False,
            }
        ]
    }
    lookup_connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload)))
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Company", board_identifier="company")
    posting = lookup_connector.lookup_posting_by_canonical_url(
        config,
        "HTTPS://JOBS.ASHBYHQ.COM:443/company/Role-Slug/#top",
    )
    assert posting is not None
    assert posting.title == "Port 443 Role"


def test_ashby_lookup_unknown_query_parameter_results_in_no_match():
    """
    Documented conservative behavior: unknown query parameters are NOT stripped or guessed.
    If the submitted canonical URL has an extra query parameter absent from the provider's jobUrl,
    lookup_posting_by_canonical_url returns None.
    """
    payload = {
        "jobs": [
            {
                "title": "Backend Engineer",
                "jobUrl": "https://jobs.ashbyhq.com/company/backend-engineer",
                "isListed": True,
            }
        ]
    }
    connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload)))
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Company", board_identifier="company")

    assert (
        connector.lookup_posting_by_canonical_url(
            config,
            "https://jobs.ashbyhq.com/company/backend-engineer?utm_source=linkedin",
        )
        is None
    )


def test_ashby_lookup_rejects_empty_port_trailing_dots_credentials_and_ports():
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Company", board_identifier="company")

    # 1. Input canonical URLs with empty port, trailing dots, multiple trailing dots, credentials, port 8443, non-HTTPS, or malformed URLs
    invalid_inputs = [
        "https://jobs.ashbyhq.com:",
        "https://jobs.ashbyhq.com:/company/job-1",
        "https://jobs.ashbyhq.com.",
        "https://jobs.ashbyhq.com./company/job-1",
        "https://jobs.ashbyhq.com..",
        "https://jobs.ashbyhq.com../company/job-1",
        "https://jobs.ashbyhq.com.:443/company/job-1",
        "https://user:pass@jobs.ashbyhq.com/company/job-1",
        "https://user@jobs.ashbyhq.com/company/job-1",
        "https://jobs.ashbyhq.com:8443/company/job-1",
        "https://jobs.ashbyhq.com:badport/company/job-1",
        "http://jobs.ashbyhq.com/company/job-1",
    ]
    for bad_input in invalid_inputs:
        connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"jobs": []})))
        with pytest.raises(ConnectorValidationError):
            connector.lookup_posting_by_canonical_url(config, bad_input)

    # 2. Upstream provider jobUrl values with empty port, trailing dots, multiple trailing dots, credentials, port 8443, or malformed URLs
    bad_provider_urls = [
        "https://jobs.ashbyhq.com:/company/job-1",
        "https://jobs.ashbyhq.com./company/job-1",
        "https://jobs.ashbyhq.com../company/job-1",
        "https://user:pass@jobs.ashbyhq.com/company/job-1",
        "https://jobs.ashbyhq.com:8443/company/job-1",
        "https://jobs.ashbyhq.com:notaport/company/job-1",
    ]
    for bad_provider_url in bad_provider_urls:
        payload = {
            "jobs": [
                {
                    "title": "Bad URL Job",
                    "jobUrl": bad_provider_url,
                    "isListed": True,
                }
            ]
        }
        connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload)))
        with pytest.raises(ConnectorValidationError):
            connector.lookup_posting_by_canonical_url(config, "https://jobs.ashbyhq.com/company/job-1")


def test_ashby_lookup_rejects_whitespace_and_control_characters():
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Company", board_identifier="company")

    malformed_urls = [
        "https://jobs.ashbyhq.com\n/company/job-1",
        "https://jobs.ashbyhq.com\t/company/job-1",
        "https://jobs.ashbyhq.com\r/company/job-1",
        " https://jobs.ashbyhq.com/company/job-1",
        "https://jobs.ashbyhq.com/company/job-1 ",
    ]

    for bad_url in malformed_urls:
        connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"jobs": []})))
        with pytest.raises(ConnectorValidationError):
            connector.lookup_posting_by_canonical_url(config, bad_url)

        provider_payload = {
            "jobs": [
                {
                    "title": "Malformed Provider URL Job",
                    "jobUrl": bad_url,
                    "isListed": True,
                }
            ]
        }
        provider_connector = AshbyConnector(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json=provider_payload))
        )
        with pytest.raises(ConnectorValidationError):
            provider_connector.lookup_posting_by_canonical_url(
                config,
                "https://jobs.ashbyhq.com/company/job-1",
            )


def test_ashby_lookup_malformed_retry_404_and_no_redirects():
    cfg = ConnectorSourceConfig(ats_provider="ashby", company_name="Company", board_identifier="company")
    target = "https://jobs.ashbyhq.com/company/job-1"

    conn_404 = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(404)))
    with pytest.raises(ConnectorHttpError) as exc_404:
        conn_404.lookup_posting_by_canonical_url(cfg, target)
    assert exc_404.value.status_code == 404

    conn_malformed = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"no_jobs": []})))
    with pytest.raises(ConnectorValidationError):
        conn_malformed.lookup_posting_by_canonical_url(cfg, target)

    attempts = 0
    sleeps = []

    def retry_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "0.1"})
        return httpx.Response(200, json={"jobs": [{"title": "Job 1", "jobUrl": target, "isListed": True}]})

    conn_retry = AshbyConnector(transport=httpx.MockTransport(retry_handler), max_retries=2, sleep_func=lambda s: sleeps.append(s))
    res = conn_retry.lookup_posting_by_canonical_url(cfg, target)
    assert res is not None and res.title == "Job 1"
    assert attempts == 2
    assert len(sleeps) == 1

    conn_redirect = AshbyConnector(
        transport=httpx.MockTransport(lambda r: httpx.Response(302, headers={"Location": "https://evil.example.com/"}))
    )
    with pytest.raises(ConnectorHttpError) as exc_red:
        conn_redirect.lookup_posting_by_canonical_url(cfg, target)
    assert exc_red.value.status_code == 302


def test_ashby_multiple_salary_components_consistent():
    payload = {
        "jobs": [
            {
                "title": "Multi Tier Salary",
                "jobUrl": "https://jobs.ashbyhq.com/co/multi",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": 100000, "maxValue": 150000, "currencyCode": "USD", "interval": "1 YEAR"},
                        {"compensationType": "Salary", "minValue": 120000, "maxValue": 180000, "currencyCode": "USD", "interval": "1 YEAR"}
                    ]
                }
            }
        ]
    }
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    postings = connector.fetch_postings(ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co"))
    
    assert len(postings) == 1
    assert postings[0].salary_min == Decimal("100000")  # Lowest min
    assert postings[0].salary_max == Decimal("180000")  # Highest max
    assert postings[0].salary_currency == "USD"
    assert postings[0].salary_period == "yearly"


def test_ashby_multiple_salary_components_inconsistent_currencies():
    payload = {
        "jobs": [
            {
                "title": "Mixed Currency",
                "jobUrl": "https://jobs.ashbyhq.com/co/curr",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": 100000, "maxValue": 150000, "currencyCode": "USD", "interval": "1 YEAR"},
                        {"compensationType": "Salary", "minValue": 90000, "maxValue": 130000, "currencyCode": "EUR", "interval": "1 YEAR"}
                    ]
                }
            }
        ]
    }
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    postings = connector.fetch_postings(ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co"))
    
    assert len(postings) == 1
    assert postings[0].salary_min is None
    assert postings[0].salary_max is None
    assert postings[0].salary_currency is None


def test_ashby_multiple_salary_components_inconsistent_intervals():
    payload = {
        "jobs": [
            {
                "title": "Mixed Intervals",
                "jobUrl": "https://jobs.ashbyhq.com/co/int",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": 100000, "maxValue": 150000, "currencyCode": "USD", "interval": "1 YEAR"},
                        {"compensationType": "Salary", "minValue": 50, "maxValue": 75, "currencyCode": "USD", "interval": "1 HOUR"}
                    ]
                }
            }
        ]
    }
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    postings = connector.fetch_postings(ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co"))
    
    assert len(postings) == 1
    assert postings[0].salary_min is None
    assert postings[0].salary_max is None
    assert postings[0].salary_period is None


def test_ashby_published_at_timestamp_variants():
    payload = {
        "jobs": [
            {
                "title": "Naive ISO",
                "jobUrl": "https://jobs.ashbyhq.com/co/1",
                "isListed": True,
                "publishedAt": "2026-11-01T12:00:00"
            },
            {
                "title": "Offset ISO",
                "jobUrl": "https://jobs.ashbyhq.com/co/2",
                "isListed": True,
                "publishedAt": "2026-11-01T12:00:00+05:30"
            }
        ]
    }
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    postings = connector.fetch_postings(ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co"))

    assert len(postings) == 2
    # Naive ISO -> attached UTC
    assert postings[0].published_at == datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc)
    # Offset ISO -> offset preserved correctly
    assert postings[1].published_at == datetime(2026, 11, 1, 12, 0, tzinfo=timezone(timedelta(hours=5, minutes=30)))


def test_ashby_missing_or_unlisted_excluded():
    payload = {
        "jobs": [
            {"title": "No isListed field", "jobUrl": "https://jobs.ashbyhq.com/co/1"},
            {"title": "Explicit False", "jobUrl": "https://jobs.ashbyhq.com/co/2", "isListed": False},
            {"title": "Explicit True", "jobUrl": "https://jobs.ashbyhq.com/co/3", "isListed": True}
        ]
    }
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    postings = connector.fetch_postings(ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co"))

    assert len(postings) == 1
    assert postings[0].title == "Explicit True"


def test_ashby_bonus_equity_only_compensation():
    payload = {
        "jobs": [
            {
                "title": "Bonus Only",
                "jobUrl": "https://jobs.ashbyhq.com/co/1",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Bonus", "minValue": 5000, "maxValue": 10000, "currencyCode": "USD", "interval": "1 YEAR"},
                        {"compensationType": "EquityPercentage", "minValue": 0.1, "maxValue": 0.2, "currencyCode": "USD", "interval": "1 YEAR"}
                    ]
                }
            }
        ]
    }
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    postings = connector.fetch_postings(ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co"))

    assert len(postings) == 1
    assert postings[0].salary_min is None
    assert postings[0].salary_max is None
    assert postings[0].salary_currency is None


def test_ashby_malformed_or_invalid_salary_values():
    payload = {
        "jobs": [
            {
                "title": "Invalid MinMax",
                "jobUrl": "https://jobs.ashbyhq.com/co/1",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": 200000, "maxValue": 100000, "currencyCode": "USD", "interval": "1 YEAR"}
                    ]
                }
            },
            {
                "title": "Negative Salary",
                "jobUrl": "https://jobs.ashbyhq.com/co/2",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": -50000, "maxValue": 100000, "currencyCode": "USD", "interval": "1 YEAR"}
                    ]
                }
            }
        ]
    }
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    postings = connector.fetch_postings(ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co"))

    assert len(postings) == 2
    assert postings[0].salary_min is None
    assert postings[0].salary_max is None
    assert postings[1].salary_min is None
    assert postings[1].salary_max is None


def test_ashby_malformed_and_non_finite_salary_values():
    payload = {
        "jobs": [
            {
                "title": "Not A Number",
                "jobUrl": "https://jobs.ashbyhq.com/co/nan-str",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": "not-a-number", "maxValue": 150000, "currencyCode": "USD", "interval": "1 YEAR"}
                    ]
                }
            },
            {
                "title": "String NaN",
                "jobUrl": "https://jobs.ashbyhq.com/co/nan-val",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": "NaN", "maxValue": 150000, "currencyCode": "USD", "interval": "1 YEAR"}
                    ]
                }
            },
            {
                "title": "Positive Infinity",
                "jobUrl": "https://jobs.ashbyhq.com/co/inf",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": 100000, "maxValue": "Infinity", "currencyCode": "USD", "interval": "1 YEAR"}
                    ]
                }
            },
            {
                "title": "Negative Infinity",
                "jobUrl": "https://jobs.ashbyhq.com/co/neginf",
                "isListed": True,
                "compensation": {
                    "summaryComponents": [
                        {"compensationType": "Salary", "minValue": "-Infinity", "maxValue": 150000, "currencyCode": "USD", "interval": "1 YEAR"}
                    ]
                }
            }
        ]
    }
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
    connector = AshbyConnector(transport=transport)
    postings = connector.fetch_postings(ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co"))

    assert len(postings) == 4
    for posting in postings:
        assert posting.salary_min is None
        assert posting.salary_max is None
        assert posting.salary_currency is None
        assert posting.salary_period is None


def test_ashby_empty_board():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": []})

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Empty", board_identifier="empty")
    postings = connector.fetch_postings(config)
    assert postings == []


def test_ashby_invalid_ats_provider():
    connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_ashby_missing_company_name():
    connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_ashby_missing_board_identifier():
    connector = AshbyConnector(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_ashby_invalid_root_response():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=["not", "an", "object"])

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_ashby_missing_jobs_key():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"apiVersion": "1"})

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_ashby_missing_title():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": [{"jobUrl": "https://example.com/1", "isListed": True}]})

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_ashby_missing_job_url():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": [{"title": "Job", "isListed": True}]})

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorValidationError):
        connector.fetch_postings(config)


def test_ashby_http_429_retry():
    attempts = 0
    sleeps = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "0.1"})
        return httpx.Response(200, json={"jobs": [{"title": "Job", "jobUrl": "https://example.com/1", "isListed": True}]})

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport, max_retries=2, sleep_func=lambda s: sleeps.append(s))
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co")
    postings = connector.fetch_postings(config)
    assert len(postings) == 1
    assert attempts == 2
    assert len(sleeps) == 1


def test_ashby_http_5xx_exhaustion():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport, max_retries=1, sleep_func=lambda s: None)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorHttpError):
        connector.fetch_postings(config)


def test_ashby_timeout():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.TimeoutException("Timeout")

    transport = httpx.MockTransport(handler)
    connector = AshbyConnector(transport=transport, max_retries=1, sleep_func=lambda s: None)
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Co", board_identifier="co")
    with pytest.raises(ConnectorError):
        connector.fetch_postings(config)