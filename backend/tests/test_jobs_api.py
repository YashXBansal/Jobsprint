from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional
from uuid import UUID, uuid4

import pytest
from sqlalchemy.orm import Session

from app.api.v1.jobs import get_job_ingestion_service
from app.main import app
from app.models.job import Job, JobSource, JobSourcePosting
from app.models.user import User
from app.schemas.job import (
    JobIngestRequest,
    JobIngestResponse,
    JobSourcePostingSummary,
    JobSourceSummary,
    JobSummary,
)
from app.services.job_ingestion_service import (
    AtsRetrievalError,
    IngestionPersistenceError,
    MissingCompanyNameError,
    PostingIdentityConflictError,
    PostingNormalizationError,
    UnsupportedOrInvalidJobUrlError,
)


def _register_user(
    client,
    *,
    email: str = "candidate1@example.com",
    password: str = "StrongPassword123!",
    full_name: str = "Candidate One",
) -> dict:
    resp = client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": password, "full_name": full_name},
    )
    assert resp.status_code == 200
    return resp.json()


def _auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _build_ingest_response(*, created: bool) -> JobIngestResponse:
    now = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
    job_id = uuid4()
    source_id = uuid4()
    posting_id = uuid4()
    return JobIngestResponse(
        created=created,
        job=JobSummary(
            id=job_id,
            title="Software Engineer I",
            normalized_title="software engineer i",
            company_name="Acme Corp",
            description_html="<p>Entry role</p>",
            description_text="Entry role",
            location_raw="Delhi, India",
            location_normalized="delhi, india",
            entry_level_classification="likely_entry_level",
            created_at=now,
            updated_at=now,
        ),
        posting=JobSourcePostingSummary(
            id=posting_id,
            job_id=job_id,
            source_id=source_id,
            external_job_id="12345",
            requisition_id="REQ-1",
            source_url="https://boards.greenhouse.io/acme/jobs/12345",
            apply_url="https://boards.greenhouse.io/acme/jobs/12345#app",
            canonical_url="https://boards.greenhouse.io/acme/jobs/12345",
            published_at=now,
            first_seen_at=now,
            last_seen_at=now,
            last_verified_at=now,
            closed_at=None,
            created_at=now,
            updated_at=now,
        ),
        source=JobSourceSummary(
            id=source_id,
            company_name="Acme Corp",
            ats_provider="greenhouse",
            board_identifier="acme",
            api_region="global",
            careers_url=None,
            is_active=True,
            failure_count=0,
            created_at=now,
            updated_at=now,
        ),
    )


class _StubIngestionService:
    def __init__(
        self,
        *,
        result: Optional[JobIngestResponse] = None,
        error: Optional[Exception] = None,
    ) -> None:
        self.result = result
        self.error = error
        self.calls: list[JobIngestRequest] = []

    def ingest(self, request: JobIngestRequest) -> JobIngestResponse:
        self.calls.append(request)
        if self.error is not None:
            raise self.error
        assert self.result is not None
        return self.result


def _seed_source(
    db_session: Session,
    *,
    ats_provider: str = "greenhouse",
    board_identifier: Optional[str] = None,
    company_name: str = "Acme Corp",
    api_region: str = "global",
) -> JobSource:
    source = JobSource(
        company_name=company_name,
        ats_provider=ats_provider,
        board_identifier=board_identifier or f"board-{uuid4().hex[:8]}",
        api_region=api_region,
        is_active=True,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()
    return source


def _seed_job(
    db_session: Session,
    *,
    title: str = "Backend Engineer",
    company_name: str = "Acme Corp",
    entry_level_classification: str = "likely_entry_level",
    created_at: Optional[datetime] = None,
    job_id: Optional[UUID] = None,
) -> Job:
    ts = created_at or datetime.now(timezone.utc)
    job = Job(
        id=job_id or uuid4(),
        company_name=company_name,
        title=title,
        normalized_title=title.lower(),
        description_html=f"<p>{title}</p>",
        description_text=title,
        location_raw="Delhi, India",
        location_normalized="delhi, india",
        dedupe_key=f"dk:{uuid4().hex}",
        entry_level_classification=entry_level_classification,
        created_at=ts,
        updated_at=ts,
    )
    db_session.add(job)
    db_session.flush()
    return job


def _seed_posting(
    db_session: Session,
    *,
    job: Job,
    source: JobSource,
    external_job_id: Optional[str] = None,
    canonical_url: Optional[str] = None,
    first_seen_at: Optional[datetime] = None,
    posting_id: Optional[UUID] = None,
) -> JobSourcePosting:
    ts = first_seen_at or datetime.now(timezone.utc)
    canon = canonical_url or f"https://example.com/{source.ats_provider}/jobs/{uuid4().hex}"
    posting = JobSourcePosting(
        id=posting_id or uuid4(),
        job_id=job.id,
        source_id=source.id,
        external_job_id=external_job_id,
        source_url=canon,
        apply_url=f"{canon}/apply",
        canonical_url=canon,
        first_seen_at=ts,
        last_seen_at=ts,
        last_verified_at=ts,
        content_hash="a" * 64,
        content_hash_version="v1",
        normalized_snapshot={"secret_snapshot_marker": "MUST_NOT_LEAK"},
        raw_payload={"secret_raw_payload_marker": "MUST_NOT_LEAK"},
        created_at=ts,
        updated_at=ts,
    )
    db_session.add(posting)
    db_session.flush()
    return posting


# ---------------------------------------------------------------------------
# H1. Authentication tests
# ---------------------------------------------------------------------------


def test_jobs_endpoints_reject_unauthenticated_requests(client):
    stub = _StubIngestionService(result=_build_ingest_response(created=True))
    app.dependency_overrides[get_job_ingestion_service] = lambda: stub
    sample_id = uuid4()

    post_resp = client.post(
        "/api/v1/jobs/manual",
        json={"url": "https://boards.greenhouse.io/acme/jobs/12345"},
    )
    assert post_resp.status_code == 401
    assert stub.calls == []

    list_resp = client.get("/api/v1/jobs")
    assert list_resp.status_code == 401

    detail_resp = client.get(f"/api/v1/jobs/{sample_id}")
    assert detail_resp.status_code == 401


def test_jobs_endpoints_accept_bearer_token_and_httponly_cookie(client, db_session):
    auth_data = _register_user(client, email="bearer.and.cookie@example.com")
    token = auth_data["access_token"]
    job = _seed_job(db_session, title="API Engineer")
    db_session.commit()

    stub = _StubIngestionService(result=_build_ingest_response(created=True))
    app.dependency_overrides[get_job_ingestion_service] = lambda: stub

    # 1. Bearer header path (clear cookies first to prove Bearer header is used)
    client.cookies.clear()
    r1 = client.post(
        "/api/v1/jobs/manual",
        headers=_auth_headers(token),
        json={"url": "https://boards.greenhouse.io/acme/jobs/12345"},
    )
    assert r1.status_code == 201

    r2 = client.get("/api/v1/jobs", headers=_auth_headers(token))
    assert r2.status_code == 200

    r3 = client.get(f"/api/v1/jobs/{job.id}", headers=_auth_headers(token))
    assert r3.status_code == 200

    # 2. HttpOnly jobsprint_token cookie path without Authorization header
    client.cookies.set("jobsprint_token", token)
    c1 = client.post(
        "/api/v1/jobs/manual",
        json={"url": "https://boards.greenhouse.io/acme/jobs/12345"},
    )
    assert c1.status_code == 201

    c2 = client.get("/api/v1/jobs")
    assert c2.status_code == 200

    c3 = client.get(f"/api/v1/jobs/{job.id}")
    assert c3.status_code == 200


@pytest.mark.parametrize(
    ("method", "path", "json_body"),
    [
        (
            "POST",
            "/api/v1/jobs/manual",
            {"url": "https://boards.greenhouse.io/acme/jobs/12345"},
        ),
        ("GET", "/api/v1/jobs", None),
        ("GET", f"/api/v1/jobs/{uuid4()}", None),
    ],
)
def test_jobs_endpoints_reject_inactive_user(client, db_session, method, path, json_body):
    email = f"inactive.{uuid4().hex[:6]}@example.com"
    auth_data = _register_user(client, email=email)
    token = auth_data["access_token"]

    user = db_session.query(User).filter(User.email == email).one()
    user.is_active = False
    db_session.commit()

    stub = _StubIngestionService(result=_build_ingest_response(created=True))
    app.dependency_overrides[get_job_ingestion_service] = lambda: stub

    client.cookies.clear()
    resp = client.request(
        method,
        path,
        headers=_auth_headers(token),
        json=json_body,
    )
    assert resp.status_code == 401
    assert stub.calls == []


# ---------------------------------------------------------------------------
# H2. Manual ingestion tests
# ---------------------------------------------------------------------------


def test_manual_ingestion_returns_201_on_create_and_200_on_idempotent(client):
    auth_data = _register_user(client, email="manual.ingest@example.com")
    headers = _auth_headers(auth_data["access_token"])
    client.cookies.clear()

    # Created = True -> 201 Created
    created_payload = _build_ingest_response(created=True)
    stub_created = _StubIngestionService(result=created_payload)
    app.dependency_overrides[get_job_ingestion_service] = lambda: stub_created

    resp_201 = client.post(
        "/api/v1/jobs/manual",
        headers=headers,
        json={
            "url": "https://boards.greenhouse.io/acme/jobs/12345",
            "company_name": "Acme Fallback",
        },
    )
    assert resp_201.status_code == 201
    body_201 = resp_201.json()
    assert body_201["created"] is True
    assert body_201["job"]["id"] == str(created_payload.job.id)
    assert body_201["posting"]["id"] == str(created_payload.posting.id)
    assert body_201["source"]["id"] == str(created_payload.source.id)
    assert len(stub_created.calls) == 1
    assert stub_created.calls[0] == JobIngestRequest(
        url="https://boards.greenhouse.io/acme/jobs/12345",
        company_name="Acme Fallback",
    )

    # Created = False -> 200 OK
    existing_payload = _build_ingest_response(created=False)
    stub_existing = _StubIngestionService(result=existing_payload)
    app.dependency_overrides[get_job_ingestion_service] = lambda: stub_existing

    resp_200 = client.post(
        "/api/v1/jobs/manual",
        headers=headers,
        json={"url": "https://boards.greenhouse.io/acme/jobs/12345"},
    )
    assert resp_200.status_code == 200
    assert resp_200.json()["created"] is False
    assert len(stub_existing.calls) == 1


@pytest.mark.parametrize(
    ("service_exc", "expected_status", "expected_detail"),
    [
        (
            UnsupportedOrInvalidJobUrlError("bad url"),
            400,
            "Invalid or unsupported ATS posting URL.",
        ),
        (
            MissingCompanyNameError("missing company"),
            422,
            "Required company identity could not be established.",
        ),
        (
            PostingNormalizationError("bad field"),
            422,
            "Posting could not be normalized.",
        ),
        (
            PostingIdentityConflictError("conflict"),
            409,
            "Incoming posting conflicts with existing source identity.",
        ),
        (
            AtsRetrievalError("upstream 502"),
            502,
            "ATS provider failed to supply a valid posting.",
        ),
        (
            IngestionPersistenceError(
                "psycopg2.OperationalError: FATAL password authentication failed for user secret_db_user"
            ),
            500,
            "Internal persistence failure.",
        ),
    ],
)
def test_manual_ingestion_maps_service_exceptions_safely(
    client,
    service_exc,
    expected_status,
    expected_detail,
):
    auth_data = _register_user(client, email=f"err.{expected_status}.{uuid4().hex[:6]}@example.com")
    headers = _auth_headers(auth_data["access_token"])
    client.cookies.clear()

    stub = _StubIngestionService(error=service_exc)
    app.dependency_overrides[get_job_ingestion_service] = lambda: stub

    resp = client.post(
        "/api/v1/jobs/manual",
        headers=headers,
        json={"url": "https://boards.greenhouse.io/acme/jobs/12345"},
    )
    assert resp.status_code == expected_status
    body = resp.json()
    assert body == {"detail": expected_detail}
    assert "psycopg2" not in resp.text
    assert "secret_db_user" not in resp.text
    assert "Traceback" not in resp.text


def test_manual_ingestion_sanitizes_unexpected_exceptions(client):
    auth_data = _register_user(client, email="unexpected.err@example.com")
    headers = _auth_headers(auth_data["access_token"])
    client.cookies.clear()

    stub = _StubIngestionService(
        error=RuntimeError("SENSITIVE_TEST_MARKER_DATABASE_PASSWORD")
    )
    app.dependency_overrides[get_job_ingestion_service] = lambda: stub

    resp = client.post(
        "/api/v1/jobs/manual",
        headers=headers,
        json={"url": "https://boards.greenhouse.io/acme/jobs/12345"},
    )
    assert resp.status_code == 500
    assert resp.json() == {"detail": "Internal server error."}
    assert "SENSITIVE_TEST_MARKER_DATABASE_PASSWORD" not in resp.text
    assert "RuntimeError" not in resp.text
    assert "Traceback" not in resp.text


def test_manual_ingestion_rejects_invalid_request_bodies_with_422(client):
    auth_data = _register_user(client, email="validation@example.com")
    headers = _auth_headers(auth_data["access_token"])
    client.cookies.clear()

    stub = _StubIngestionService(result=_build_ingest_response(created=True))
    app.dependency_overrides[get_job_ingestion_service] = lambda: stub

    for bad_body in [
        {},
        {"url": ""},
        {"url": "   "},
        {"url": "https://boards.greenhouse.io/acme/jobs/1", "company_name": "   "},
        {"url": "https://boards.greenhouse.io/acme/jobs/1", "unexpected_field": "x"},
    ]:
        resp = client.post("/api/v1/jobs/manual", headers=headers, json=bad_body)
        assert resp.status_code == 422

    assert stub.calls == []


# ---------------------------------------------------------------------------
# H3. Job-list tests
# ---------------------------------------------------------------------------


def test_list_jobs_empty_catalogue(client):
    auth_data = _register_user(client, email="empty.list@example.com")
    headers = _auth_headers(auth_data["access_token"])
    client.cookies.clear()

    resp = client.get("/api/v1/jobs", headers=headers)
    assert resp.status_code == 200
    assert resp.json() == {
        "items": [],
        "total": 0,
        "page": 1,
        "page_size": 20,
        "has_next": False,
    }


def test_list_jobs_pagination_ordering_and_validation(client, db_session):
    auth_data = _register_user(client, email="pagination@example.com")
    headers = _auth_headers(auth_data["access_token"])
    client.cookies.clear()

    base_time = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    # Create 5 jobs; two share the exact same created_at to verify deterministic UUID tie-breaking
    id_low = UUID("00000000-0000-0000-0000-00000000000a")
    id_high = UUID("ffffffff-ffff-ffff-ffff-ffffffffffff")

    j_oldest = _seed_job(db_session, title="Job 1 Oldest", created_at=base_time)
    j_tie_low = _seed_job(
        db_session,
        title="Job 2 Tie Low",
        created_at=base_time + timedelta(minutes=1),
        job_id=id_low,
    )
    j_tie_high = _seed_job(
        db_session,
        title="Job 3 Tie High",
        created_at=base_time + timedelta(minutes=1),
        job_id=id_high,
    )
    j_fourth = _seed_job(
        db_session,
        title="Job 4 Newer",
        created_at=base_time + timedelta(minutes=2),
    )
    j_newest = _seed_job(
        db_session,
        title="Job 5 Newest",
        created_at=base_time + timedelta(minutes=3),
    )
    db_session.commit()

    expected_order = [
        str(j_newest.id),
        str(j_fourth.id),
        str(j_tie_high.id),
        str(j_tie_low.id),
        str(j_oldest.id),
    ]

    # Default pagination returns all 5 in deterministic order
    default_resp = client.get("/api/v1/jobs", headers=headers)
    assert default_resp.status_code == 200
    default_data = default_resp.json()
    assert default_data["total"] == 5
    assert default_data["page"] == 1
    assert default_data["page_size"] == 20
    assert default_data["has_next"] is False
    assert [item["id"] for item in default_data["items"]] == expected_order

    # Custom page / page_size
    p1 = client.get("/api/v1/jobs?page=1&page_size=2", headers=headers).json()
    assert p1["total"] == 5
    assert p1["page"] == 1
    assert p1["page_size"] == 2
    assert p1["has_next"] is True
    assert [item["id"] for item in p1["items"]] == expected_order[0:2]

    p2 = client.get("/api/v1/jobs?page=2&page_size=2", headers=headers).json()
    assert p2["total"] == 5
    assert p2["has_next"] is True
    assert [item["id"] for item in p2["items"]] == expected_order[2:4]

    p3 = client.get("/api/v1/jobs?page=3&page_size=2", headers=headers).json()
    assert p3["total"] == 5
    assert p3["has_next"] is False
    assert [item["id"] for item in p3["items"]] == expected_order[4:5]

    # Invalid pagination boundaries
    for bad_query in [
        "page=0",
        "page=-1",
        "page_size=0",
        "page_size=101",
    ]:
        bad_resp = client.get(f"/api/v1/jobs?{bad_query}", headers=headers)
        assert bad_resp.status_code == 422


def test_list_jobs_filters_deduplicate_multi_posting_jobs_and_share_across_users(
    client,
    db_session,
):
    user1 = _register_user(client, email="user.a@example.com", full_name="User A")
    user2 = _register_user(client, email="user.b@example.com", full_name="User B")
    headers_a = _auth_headers(user1["access_token"])
    headers_b = _auth_headers(user2["access_token"])
    client.cookies.clear()

    gh_source_1 = _seed_source(db_session, ats_provider="greenhouse", board_identifier="acme-us")
    gh_source_2 = _seed_source(db_session, ats_provider="greenhouse", board_identifier="acme-eu")
    lever_source = _seed_source(db_session, ats_provider="lever", board_identifier="globex")
    ashby_source = _seed_source(db_session, ats_provider="ashby", board_identifier="ashco")

    # Job 1 has TWO Greenhouse postings and ONE Lever posting -> must appear ONCE in list & provider filter
    job_multi = _seed_job(
        db_session,
        title="Graduate Backend Engineer",
        entry_level_classification="likely_entry_level",
    )
    _seed_posting(db_session, job=job_multi, source=gh_source_1, external_job_id="gh-1")
    _seed_posting(db_session, job=job_multi, source=gh_source_2, external_job_id="gh-2")
    _seed_posting(db_session, job=job_multi, source=lever_source, external_job_id="lv-1")

    # Job 2 has ONE Ashby posting and is not_entry_level
    job_senior = _seed_job(
        db_session,
        title="Staff Distributed Systems Engineer",
        entry_level_classification="not_entry_level",
    )
    _seed_posting(db_session, job=job_senior, source=ashby_source, external_job_id=None)
    db_session.commit()

    # Filter by ats_provider=greenhouse -> distinct total is 1, not 2
    gh_resp = client.get("/api/v1/jobs?ats_provider=greenhouse", headers=headers_a)
    assert gh_resp.status_code == 200
    gh_data = gh_resp.json()
    assert gh_data["total"] == 1
    assert len(gh_data["items"]) == 1
    assert gh_data["items"][0]["id"] == str(job_multi.id)

    # Filter by entry_level_classification=not_entry_level
    cls_resp = client.get(
        "/api/v1/jobs?entry_level_classification=not_entry_level",
        headers=headers_a,
    )
    assert cls_resp.status_code == 200
    cls_data = cls_resp.json()
    assert cls_data["total"] == 1
    assert cls_data["items"][0]["id"] == str(job_senior.id)

    # Combined filters with non-matching intersection -> 0 results
    none_resp = client.get(
        "/api/v1/jobs?ats_provider=greenhouse&entry_level_classification=not_entry_level",
        headers=headers_a,
    )
    assert none_resp.status_code == 200
    assert none_resp.json()["total"] == 0
    assert none_resp.json()["items"] == []

    # Invalid filter values rejected with 422
    assert (
        client.get("/api/v1/jobs?ats_provider=workday", headers=headers_a).status_code
        == 422
    )
    assert (
        client.get(
            "/api/v1/jobs?entry_level_classification=junior",
            headers=headers_a,
        ).status_code
        == 422
    )

    # Shared global catalogue: User B sees the exact same jobs as User A
    list_a = client.get("/api/v1/jobs", headers=headers_a).json()
    list_b = client.get("/api/v1/jobs", headers=headers_b).json()
    assert list_a == list_b
    assert list_b["total"] == 2


# ---------------------------------------------------------------------------
# H4. Job-detail tests
# ---------------------------------------------------------------------------


def test_get_job_detail_returns_all_ordered_postings_and_excludes_internal_payloads(
    client,
    db_session,
):
    auth_data = _register_user(client, email="detail@example.com")
    headers = _auth_headers(auth_data["access_token"])
    client.cookies.clear()

    gh_source = _seed_source(
        db_session,
        ats_provider="greenhouse",
        board_identifier="acme",
        company_name="Acme Corp",
    )
    ashby_source = _seed_source(
        db_session,
        ats_provider="ashby",
        board_identifier="acme-ashby",
        company_name="Acme Corp",
    )
    job = _seed_job(db_session, title="Platform Engineer", company_name="Acme Corp")

    t0 = datetime(2026, 12, 2, 8, 0, tzinfo=timezone.utc)
    p_oldest = _seed_posting(
        db_session,
        job=job,
        source=gh_source,
        external_job_id="1001",
        first_seen_at=t0,
    )
    p_tie_low = _seed_posting(
        db_session,
        job=job,
        source=gh_source,
        external_job_id="1002",
        first_seen_at=t0 + timedelta(hours=1),
        posting_id=UUID("00000000-0000-0000-0000-00000000001a"),
    )
    p_tie_high = _seed_posting(
        db_session,
        job=job,
        source=ashby_source,
        external_job_id=None,
        first_seen_at=t0 + timedelta(hours=1),
        posting_id=UUID("ffffffff-ffff-ffff-ffff-ffffffffffff"),
    )
    db_session.commit()

    resp = client.get(f"/api/v1/jobs/{job.id}", headers=headers)
    assert resp.status_code == 200
    data = resp.json()

    assert data["job"]["id"] == str(job.id)
    assert data["job"]["title"] == "Platform Engineer"

    postings = data["postings"]
    assert [item["posting"]["id"] for item in postings] == [
        str(p_tie_high.id),
        str(p_tie_low.id),
        str(p_oldest.id),
    ]
    assert postings[0]["source"]["id"] == str(ashby_source.id)
    assert postings[0]["source"]["ats_provider"] == "ashby"
    assert postings[0]["posting"]["external_job_id"] is None
    assert postings[1]["source"]["id"] == str(gh_source.id)
    assert postings[2]["source"]["id"] == str(gh_source.id)

    # Public response boundary: raw_payload, normalized_snapshot, content_hash excluded
    raw_text = resp.text
    assert "MUST_NOT_LEAK" not in raw_text
    assert "raw_payload" not in raw_text
    assert "normalized_snapshot" not in raw_text
    assert "content_hash" not in raw_text
    for item in postings:
        assert "raw_payload" not in item["posting"]
        assert "normalized_snapshot" not in item["posting"]
        assert "content_hash" not in item["posting"]


def test_get_job_detail_empty_postings_404_and_422(client, db_session):
    auth_data = _register_user(client, email="detail.edge@example.com")
    headers = _auth_headers(auth_data["access_token"])
    client.cookies.clear()

    orphan_job = _seed_job(db_session, title="Orphan Job Without Postings")
    db_session.commit()

    ok_resp = client.get(f"/api/v1/jobs/{orphan_job.id}", headers=headers)
    assert ok_resp.status_code == 200
    assert ok_resp.json()["job"]["id"] == str(orphan_job.id)
    assert ok_resp.json()["postings"] == []

    missing_resp = client.get(f"/api/v1/jobs/{uuid4()}", headers=headers)
    assert missing_resp.status_code == 404

    invalid_uuid_resp = client.get("/api/v1/jobs/not-a-valid-uuid", headers=headers)
    assert invalid_uuid_resp.status_code == 422


# ---------------------------------------------------------------------------
# H5. OpenAPI tests
# ---------------------------------------------------------------------------


def test_openapi_documents_jobs_endpoints_and_schemas(client):
    schema = app.openapi()
    paths = schema["paths"]

    assert "/api/v1/jobs/manual" in paths
    assert "/api/v1/jobs" in paths
    assert "/api/v1/jobs/{job_id}" in paths

    manual_op = paths["/api/v1/jobs/manual"]["post"]
    assert "security" in manual_op and manual_op["security"]
    assert "200" in manual_op["responses"]
    assert "201" in manual_op["responses"]
    assert "400" in manual_op["responses"]
    assert "401" in manual_op["responses"]
    assert "409" in manual_op["responses"]
    assert "422" in manual_op["responses"]
    assert "500" in manual_op["responses"]
    assert "502" in manual_op["responses"]
    req_ref = manual_op["requestBody"]["content"]["application/json"]["schema"]["$ref"]
    assert req_ref.endswith("/JobIngestRequest")

    list_op = paths["/api/v1/jobs"]["get"]
    assert "security" in list_op and list_op["security"]
    param_names = {p["name"] for p in list_op["parameters"]}
    assert {"page", "page_size", "entry_level_classification", "ats_provider"}.issubset(
        param_names
    )
    list_res_ref = list_op["responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
    assert list_res_ref.endswith("/PaginatedJobsResponse")

    detail_op = paths["/api/v1/jobs/{job_id}"]["get"]
    assert "security" in detail_op and detail_op["security"]
    assert "404" in detail_op["responses"]
    detail_res_ref = detail_op["responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
    assert detail_res_ref.endswith("/JobDetailResponse")