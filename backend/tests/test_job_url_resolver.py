from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.schemas.job import (
    JobIngestRequest,
    JobIngestResponse,
    JobSourcePostingSummary,
    JobSourceSummary,
    JobSummary,
)
from app.services.job_url_resolver import (
    JobUrlResolutionError,
    MAX_QUERY_PARAM_LENGTH,
    MAX_QUERY_PARAMS,
    MAX_URL_LENGTH,
    ResolvedJobUrl,
    resolve_job_url,
)


# ---------------------------------------------------------------------------
# 1. Greenhouse Resolver Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    (
        "raw_url",
        "expected_board_token",
        "expected_job_id",
        "expected_canonical_url",
        "expected_api_url",
        "expected_is_apply",
    ),
    [
        (
            "https://boards.greenhouse.io/acme/jobs/12345",
            "acme",
            "12345",
            "https://job-boards.greenhouse.io/acme/jobs/12345",
            "https://boards-api.greenhouse.io/v1/boards/acme/jobs/12345",
            False,
        ),
        (
            "https://job-boards.greenhouse.io/acme/jobs/12345",
            "acme",
            "12345",
            "https://job-boards.greenhouse.io/acme/jobs/12345",
            "https://boards-api.greenhouse.io/v1/boards/acme/jobs/12345",
            False,
        ),
        (
            "https://job-boards.eu.greenhouse.io/AcmeCorp/jobs/98765",
            "AcmeCorp",
            "98765",
            "https://job-boards.eu.greenhouse.io/AcmeCorp/jobs/98765",
            "https://boards-api.greenhouse.io/v1/boards/AcmeCorp/jobs/98765",
            False,
        ),
        (
            "https://boards.greenhouse.io/acme/jobs/12345/apply",
            "acme",
            "12345",
            "https://job-boards.greenhouse.io/acme/jobs/12345",
            "https://boards-api.greenhouse.io/v1/boards/acme/jobs/12345",
            True,
        ),
        (
            "https://boards.greenhouse.io/acme/jobs?gh_jid=12345",
            "acme",
            "12345",
            "https://job-boards.greenhouse.io/acme/jobs/12345",
            "https://boards-api.greenhouse.io/v1/boards/acme/jobs/12345",
            False,
        ),
        (
            "https://boards.greenhouse.io/acme?gh_jid=12345",
            "acme",
            "12345",
            "https://job-boards.greenhouse.io/acme/jobs/12345",
            "https://boards-api.greenhouse.io/v1/boards/acme/jobs/12345",
            False,
        ),
        (
            "https://boards.greenhouse.io/acme/jobs/12345?gh_jid=12345",
            "acme",
            "12345",
            "https://job-boards.greenhouse.io/acme/jobs/12345",
            "https://boards-api.greenhouse.io/v1/boards/acme/jobs/12345",
            False,
        ),
    ],
)
def test_greenhouse_valid_urls_and_apply_flag(
    raw_url: str,
    expected_board_token: str,
    expected_job_id: str,
    expected_canonical_url: str,
    expected_api_url: str,
    expected_is_apply: bool,
) -> None:
    resolved = resolve_job_url(raw_url)

    assert isinstance(resolved, ResolvedJobUrl)
    assert resolved.provider == "greenhouse"
    assert resolved.api_region == "global"
    assert resolved.board_token == expected_board_token
    assert resolved.external_job_id == expected_job_id
    assert resolved.url_path_identifier == expected_job_id
    assert resolved.original_url == raw_url
    assert resolved.canonical_posting_url == expected_canonical_url
    assert resolved.api_endpoint_url == expected_api_url
    assert resolved.is_apply_url is expected_is_apply


@pytest.mark.parametrize(
    ("raw_url", "expected_code"),
    [
        (
            "https://boards.greenhouse.io/acme/jobs/12345?gh_jid=99999",
            "conflicting_posting_id",
        ),
        (
            "https://boards.greenhouse.io/acme/jobs?gh_jid=12345&gh_jid=67890",
            "conflicting_posting_id",
        ),
        (
            "https://boards.greenhouse.io/acme/jobs?gh_jid=",
            "blank_posting_id",
        ),
        (
            "https://boards.greenhouse.io/acme/jobs?gh_jid=%20",
            "blank_posting_id",
        ),
        (
            "https://boards.greenhouse.io/acme/jobs?gh_jid=   ",
            "invalid_url_characters",
        ),
        (
            "https://boards.greenhouse.io/acme/jobs?gh_jid=abc",
            "invalid_posting_id",
        ),
    ],
)
def test_greenhouse_conflicting_blank_and_invalid_job_ids_rejected(
    raw_url: str,
    expected_code: str,
) -> None:
    with pytest.raises(JobUrlResolutionError) as exc_info:
        resolve_job_url(raw_url)

    assert exc_info.value.code == expected_code


def test_greenhouse_gh_jid_and_gh_src_canonical_exclusion_and_preservation() -> None:
    url_with_gh_src = "https://boards.greenhouse.io/acme/jobs/12345?gh_src=linkedin&foo=bar"
    resolved = resolve_job_url(url_with_gh_src)

    assert resolved.original_url == url_with_gh_src
    assert resolved.normalized_submitted_url == url_with_gh_src
    assert (
        resolved.canonical_posting_url
        == "https://job-boards.greenhouse.io/acme/jobs/12345?foo=bar"
    )

    url_with_gh_jid_and_unknown = (
        "https://boards.greenhouse.io/acme/jobs?gh_jid=12345&gh_src=referral&custom=1"
    )
    resolved_query = resolve_job_url(url_with_gh_jid_and_unknown)

    assert resolved_query.original_url == url_with_gh_jid_and_unknown
    assert resolved_query.normalized_submitted_url == url_with_gh_jid_and_unknown
    assert (
        resolved_query.canonical_posting_url
        == "https://job-boards.greenhouse.io/acme/jobs/12345?custom=1"
    )


def test_greenhouse_tracking_params_stripped_while_unknown_params_preserved() -> None:
    raw_url = (
        "https://boards.greenhouse.io/acme/jobs/12345"
        "?utm_source=newsletter&fbclid=fb123&ref=partner&locale=en-US"
    )
    resolved = resolve_job_url(raw_url)

    assert resolved.normalized_submitted_url == (
        "https://boards.greenhouse.io/acme/jobs/12345?ref=partner&locale=en-US"
    )
    assert resolved.canonical_posting_url == (
        "https://job-boards.greenhouse.io/acme/jobs/12345?ref=partner&locale=en-US"
    )
    assert resolved.stripped_tracking_params == {
        "utm_source": ["newsletter"],
        "fbclid": ["fb123"],
    }


# ---------------------------------------------------------------------------
# 2. Lever Resolver Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    (
        "raw_url",
        "expected_region",
        "expected_board_token",
        "expected_uuid",
        "expected_canonical_url",
        "expected_api_url",
        "expected_is_apply",
    ),
    [
        (
            "https://jobs.lever.co/AcmeOrg/550e8400-e29b-41d4-a716-446655440000",
            "global",
            "AcmeOrg",
            "550e8400-e29b-41d4-a716-446655440000",
            "https://jobs.lever.co/AcmeOrg/550e8400-e29b-41d4-a716-446655440000",
            "https://api.lever.co/v0/postings/AcmeOrg/550e8400-e29b-41d4-a716-446655440000",
            False,
        ),
        (
            "https://jobs.eu.lever.co/AcmeEU/550E8400-E29B-41D4-A716-446655440000/apply",
            "eu",
            "AcmeEU",
            "550e8400-e29b-41d4-a716-446655440000",
            "https://jobs.eu.lever.co/AcmeEU/550e8400-e29b-41d4-a716-446655440000",
            "https://api.eu.lever.co/v0/postings/AcmeEU/550e8400-e29b-41d4-a716-446655440000",
            True,
        ),
    ],
)
def test_lever_global_and_eu_urls_uuid_and_apply(
    raw_url: str,
    expected_region: str,
    expected_board_token: str,
    expected_uuid: str,
    expected_canonical_url: str,
    expected_api_url: str,
    expected_is_apply: bool,
) -> None:
    resolved = resolve_job_url(raw_url)

    assert resolved.provider == "lever"
    assert resolved.api_region == expected_region
    assert resolved.board_token == expected_board_token
    assert resolved.external_job_id == expected_uuid
    assert resolved.url_path_identifier == expected_uuid
    assert resolved.original_url == raw_url
    assert resolved.canonical_posting_url == expected_canonical_url
    assert resolved.api_endpoint_url == expected_api_url
    assert resolved.is_apply_url is expected_is_apply


def test_lever_preserves_unknown_query_parameters() -> None:
    raw_url = (
        "https://jobs.lever.co/acme/550e8400-e29b-41d4-a716-446655440000"
        "?lever-origin=applied&custom_param=abc"
    )
    resolved = resolve_job_url(raw_url)

    assert resolved.canonical_posting_url == (
        "https://jobs.lever.co/acme/550e8400-e29b-41d4-a716-446655440000"
        "?lever-origin=applied&custom_param=abc"
    )


def test_lever_invalid_uuid_rejected() -> None:
    with pytest.raises(JobUrlResolutionError) as exc_info:
        resolve_job_url("https://jobs.lever.co/acme/not-a-valid-uuid")

    assert exc_info.value.code == "invalid_posting_id"


# ---------------------------------------------------------------------------
# 3. Ashby Resolver Tests
# ---------------------------------------------------------------------------


def test_ashby_board_and_posting_path_preserves_casing_and_null_job_id() -> None:
    raw_url = "https://jobs.ashbyhq.com/AcmeBoard/AbCdEf-123?source=careers&tag=Backend"
    resolved = resolve_job_url(raw_url)

    assert resolved.provider == "ashby"
    assert resolved.api_region == "global"
    assert resolved.board_token == "AcmeBoard"
    assert resolved.external_job_id is None
    assert resolved.url_path_identifier == "AbCdEf-123"
    assert resolved.original_url == raw_url
    assert resolved.normalized_submitted_url == raw_url
    assert resolved.canonical_posting_url == (
        "https://jobs.ashbyhq.com/AcmeBoard/AbCdEf-123?source=careers&tag=Backend"
    )
    assert resolved.api_endpoint_url == (
        "https://api.ashbyhq.com/posting-api/job-board/AcmeBoard"
    )
    assert resolved.is_apply_url is False


@pytest.mark.parametrize(
    ("raw_url", "expected_code"),
    [
        (
            "https://jobs.ashbyhq.com/acme/posting-123/application",
            "unsupported_path",
        ),
        (
            "https://jobs.ashbyhq.com/acme/posting-123/extra",
            "unsupported_path",
        ),
    ],
)
def test_ashby_extra_path_segments_rejected(raw_url: str, expected_code: str) -> None:
    with pytest.raises(JobUrlResolutionError) as exc_info:
        resolve_job_url(raw_url)

    assert exc_info.value.code == expected_code


# ---------------------------------------------------------------------------
# 4. Security, Validation, and Boundary Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw_url", "expected_code"),
    [
        ("http://boards.greenhouse.io/acme/jobs/12345", "https_required"),
        ("ftp://boards.greenhouse.io/acme/jobs/12345", "https_required"),
        ("javascript:alert(1)", "https_required"),
        ("https://boards-api.greenhouse.io/v1/boards/acme/jobs/12345", "api_host_not_allowed"),
        ("https://api.lever.co/v0/postings/acme/550e8400-e29b-41d4-a716-446655440000", "api_host_not_allowed"),
        ("https://api.eu.lever.co/v0/postings/acme/550e8400-e29b-41d4-a716-446655440000", "api_host_not_allowed"),
        ("https://api.ashbyhq.com/posting-api/job-board/acme", "api_host_not_allowed"),
        ("https://evil.greenhouse.io/acme/jobs/12345", "unsupported_host"),
        ("https://example.com/acme/jobs/12345", "unsupported_host"),
        ("https://user:pass@boards.greenhouse.io/acme/jobs/12345", "credentials_not_allowed"),
        ("https://@boards.greenhouse.io/acme/jobs/12345", "credentials_not_allowed"),
        ("https://boards.greenhouse.io:8443/acme/jobs/12345", "port_not_allowed"),
        ("https://boards.greenhouse.io:/acme/jobs/12345", "malformed_port"),
        ("https://boards.greenhouse.io:abc/acme/jobs/12345", "malformed_port"),
        ("https://boards.greenhouse.io//acme/jobs/12345", "repeated_path_slashes"),
        ("https://boards.greenhouse.io/acme//jobs/12345", "repeated_path_slashes"),
        ("https://boards.greenhouse.io/acme/./jobs/12345", "invalid_path_segment"),
        ("https://boards.greenhouse.io/acme/../jobs/12345", "invalid_path_segment"),
        (" https://boards.greenhouse.io/acme/jobs/12345", "invalid_url_characters"),
        ("https://boards.greenhouse.io/acme/jobs/12345 ", "invalid_url_characters"),
        ("https://boards.greenhouse.io/acme/jobs/12345\n", "invalid_url_characters"),
        ("https://boards.greenhouse.io/acme/jobs/12345\x00", "invalid_url_characters"),
        ("https://boards.greenhouse.io/acme/jobs/12345?q=hello world", "invalid_url_characters"),
    ],
)
def test_security_and_malformed_url_cases_rejected(
    raw_url: str,
    expected_code: str,
) -> None:
    with pytest.raises(JobUrlResolutionError) as exc_info:
        resolve_job_url(raw_url)

    assert exc_info.value.code == expected_code


def test_standard_https_port_443_and_percent_encoded_values_accepted() -> None:
    url_443 = "https://boards.greenhouse.io:443/acme/jobs/12345?filter=C%2B%2B&note=hello%20world"
    resolved = resolve_job_url(url_443)

    assert resolved.external_job_id == "12345"
    assert resolved.canonical_posting_url == (
        "https://job-boards.greenhouse.io/acme/jobs/12345?filter=C%2B%2B&note=hello+world"
    )


def test_url_length_and_query_limits_enforced() -> None:
    oversized_url = "https://boards.greenhouse.io/acme/jobs/12345?x=" + ("a" * MAX_URL_LENGTH)
    with pytest.raises(JobUrlResolutionError) as url_len_exc:
        resolve_job_url(oversized_url)
    assert url_len_exc.value.code == "url_too_long"

    too_many_params_query = "&".join(f"k{i}=1" for i in range(MAX_QUERY_PARAMS + 1))
    with pytest.raises(JobUrlResolutionError) as count_exc:
        resolve_job_url(f"https://boards.greenhouse.io/acme/jobs/12345?{too_many_params_query}")
    assert count_exc.value.code == "invalid_query_string"

    oversized_param_val = "v" * (MAX_QUERY_PARAM_LENGTH + 1)
    with pytest.raises(JobUrlResolutionError) as param_len_exc:
        resolve_job_url(f"https://boards.greenhouse.io/acme/jobs/12345?k={oversized_param_val}")
    assert param_len_exc.value.code == "query_param_too_long"


# ---------------------------------------------------------------------------
# 5. Canonical Identity & Fragment Tests
# ---------------------------------------------------------------------------


def test_greenhouse_canonical_identity_equivalence_across_path_query_and_gh_src() -> None:
    r_path = resolve_job_url("https://boards.greenhouse.io/acme/jobs/12345")
    r_query = resolve_job_url("https://boards.greenhouse.io/acme/jobs?gh_jid=12345")
    r_src_abc = resolve_job_url("https://boards.greenhouse.io/acme/jobs/12345?gh_src=abc")
    r_src_xyz = resolve_job_url("https://boards.greenhouse.io/acme/jobs/12345?gh_src=xyz")

    expected_canonical = "https://job-boards.greenhouse.io/acme/jobs/12345"
    assert r_path.canonical_posting_url == expected_canonical
    assert r_query.canonical_posting_url == expected_canonical
    assert r_src_abc.canonical_posting_url == expected_canonical
    assert r_src_xyz.canonical_posting_url == expected_canonical

    assert r_src_abc.original_url == "https://boards.greenhouse.io/acme/jobs/12345?gh_src=abc"
    assert r_src_xyz.original_url == "https://boards.greenhouse.io/acme/jobs/12345?gh_src=xyz"
    assert r_src_abc.normalized_submitted_url == "https://boards.greenhouse.io/acme/jobs/12345?gh_src=abc"
    assert r_src_xyz.normalized_submitted_url == "https://boards.greenhouse.io/acme/jobs/12345?gh_src=xyz"


def test_url_fragment_preserved_in_original_and_stripped_from_normalized_and_canonical() -> None:
    raw_url = "https://boards.greenhouse.io/acme/jobs/12345?ref=board#application-form"
    resolved = resolve_job_url(raw_url)

    assert resolved.original_url == raw_url
    assert (
        resolved.normalized_submitted_url
        == "https://boards.greenhouse.io/acme/jobs/12345?ref=board"
    )
    assert (
        resolved.canonical_posting_url
        == "https://job-boards.greenhouse.io/acme/jobs/12345?ref=board"
    )
    assert resolved.external_job_id == "12345"
    assert resolved.url_path_identifier == "12345"


# ---------------------------------------------------------------------------
# 6. Request & Response Schema Tests
# ---------------------------------------------------------------------------


def test_job_ingest_request_valid_preserves_original_url_and_optional_company_name() -> None:
    raw_url = "https://boards.greenhouse.io/acme/jobs/12345?gh_src=abc"
    req_without_company = JobIngestRequest(url=raw_url)
    assert req_without_company.url == raw_url
    assert req_without_company.company_name is None

    req_with_company = JobIngestRequest(url=raw_url, company_name="Acme Corp")
    assert req_with_company.url == raw_url
    assert req_with_company.company_name == "Acme Corp"


@pytest.mark.parametrize(
    "bad_url",
    [
        "",
        "   ",
        "\t\n",
        "https://boards.greenhouse.io/acme/jobs/" + ("1" * 2048),
    ],
)
def test_job_ingest_request_rejects_blank_or_oversized_url(bad_url: str) -> None:
    with pytest.raises(ValidationError):
        JobIngestRequest(url=bad_url)


@pytest.mark.parametrize(
    "bad_company_name",
    [
        "",
        "   ",
        "A" * 256,
    ],
)
def test_job_ingest_request_rejects_blank_or_oversized_company_name(
    bad_company_name: str,
) -> None:
    with pytest.raises(ValidationError):
        JobIngestRequest(
            url="https://boards.greenhouse.io/acme/jobs/12345",
            company_name=bad_company_name,
        )


def test_job_ingest_request_rejects_extra_fields() -> None:
    with pytest.raises(ValidationError):
        JobIngestRequest.model_validate({
            "url": "https://boards.greenhouse.io/acme/jobs/12345",
            "unexpected_field": "not_allowed",
        })


def test_job_ingest_response_schemas_constructed_explicitly() -> None:
    now = datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)
    job_id = uuid4()
    source_id = uuid4()
    posting_id = uuid4()

    job = JobSummary(
        id=job_id,
        title="Backend Engineer",
        normalized_title="backend engineer",
        company_name="Acme Corp",
        description_html="<p>Build APIs</p>",
        description_text="Build APIs",
        location_raw="Remote",
        location_normalized="remote",
        entry_level_classification="likely_entry_level",
        created_at=now,
        updated_at=now,
    )
    posting = JobSourcePostingSummary(
        id=posting_id,
        job_id=job_id,
        source_id=source_id,
        external_job_id=None,
        requisition_id=None,
        source_url="https://jobs.ashbyhq.com/acme/Role-123",
        apply_url=None,
        canonical_url="https://jobs.ashbyhq.com/acme/Role-123",
        published_at=None,
        first_seen_at=now,
        last_seen_at=now,
        last_verified_at=None,
        closed_at=None,
        created_at=now,
        updated_at=now,
    )
    source = JobSourceSummary(
        id=source_id,
        company_name="Acme Corp",
        ats_provider="ashby",
        board_identifier="acme",
        api_region="global",
        careers_url="https://jobs.ashbyhq.com/acme",
        is_active=True,
        failure_count=0,
        created_at=now,
        updated_at=now,
    )
    response = JobIngestResponse(
        created=True,
        job=job,
        posting=posting,
        source=source,
    )

    assert response.created is True
    assert response.posting.external_job_id is None
    assert response.source.ats_provider == "ashby"