from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import threading
from typing import Any, Callable, Iterator
from uuid import uuid4

import httpx
from fastapi.testclient import TestClient
from sqlalchemy import event, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.api.v1.jobs import get_job_ingestion_service
from app.core.database import get_db
from app.main import app
from app.models.job import (
    Job,
    JobSource,
    JobSourcePosting,
    JobSourcePostingLocation,
    JobSourcePostingRemoteEligibility,
)
from app.services.connectors.ashby import AshbyConnector
from app.services.connectors.greenhouse import GreenhouseConnector
from app.services.connectors.lever import LeverConnector
from app.services.entry_level_classifier import EntryLevelClassifier
from app.services.job_ingestion_service import (
    JobIngestionService,
    MAX_CONCURRENCY_RETRIES,
    PersistenceDisposition,
    _compute_content_hash,
)
from app.services.job_normalizer import JobNormalizer
from app.services.job_url_resolver import resolve_job_url


def _register_and_auth_headers(client: TestClient, email: str) -> dict[str, str]:
    resp = client.post(
        "/api/v1/auth/register",
        json={
            "email": email,
            "password": "StrongPassword123!",
            "full_name": "E2E Candidate",
        },
    )
    assert resp.status_code == 200
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


def _build_service_session_factory(
    db_session: Session,
    session_cls: type[Session] = Session,
) -> sessionmaker[Session]:
    bind = db_session.get_bind()
    return sessionmaker(
        bind=bind,
        class_=session_cls,
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )


def _build_connector_factory(
    transport: httpx.BaseTransport,
    sleep_func: Callable[[float], None] | None = None,
) -> Callable[[str, str], Any]:
    effective_sleep = sleep_func or (lambda _seconds: None)

    def connector_factory(provider: str, api_region: str = "global") -> Any:
        normalized_provider = (provider or "").strip().lower()
        if normalized_provider == "greenhouse":
            return GreenhouseConnector(
                transport=transport,
                sleep_func=effective_sleep,
            )
        if normalized_provider == "lever":
            return LeverConnector(
                transport=transport,
                sleep_func=effective_sleep,
            )
        if normalized_provider == "ashby":
            return AshbyConnector(
                transport=transport,
                sleep_func=effective_sleep,
            )
        raise ValueError(f"Unsupported ATS provider: {provider!r}")

    return connector_factory


@contextmanager
def _override_ingestion_service(
    db_session: Session,
    transport: httpx.BaseTransport,
    *,
    session_cls: type[Session] = Session,
    sleep_func: Callable[[float], None] | None = None,
) -> Iterator[sessionmaker[Session]]:
    service_factory = _build_service_session_factory(db_session, session_cls=session_cls)
    connector_factory = _build_connector_factory(transport, sleep_func=sleep_func)
    service = JobIngestionService(
        session_factory=service_factory,
        connector_factory=connector_factory,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
    )
    prev = app.dependency_overrides.get(get_job_ingestion_service)
    app.dependency_overrides[get_job_ingestion_service] = lambda: service
    try:
        yield service_factory
    finally:
        if prev is not None:
            app.dependency_overrides[get_job_ingestion_service] = prev
        else:
            app.dependency_overrides.pop(get_job_ingestion_service, None)


def test_e2e_greenhouse_ingestion_idempotency_and_readback(client: TestClient, db_session: Session):
    headers = _register_and_auth_headers(client, f"e2e.gh.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/boards/acme/jobs/101"):
            return httpx.Response(
                200,
                json={
                    "id": 101,
                    "internal_job_id": 5001,
                    "title": "Junior Backend Engineer",
                    "absolute_url": "https://boards.greenhouse.io/acme/jobs/101",
                    "location": {"name": "Bengaluru, India"},
                    "content": "<p>Entry-level Python role with 0-1 years experience.</p>",
                    "requisition_id": "GH-101",
                },
            )
        if request.url.path == "/v1/boards/acme":
            return httpx.Response(200, json={"name": "Acme Corp"})
        return httpx.Response(404, json={"error": "not found"})

    with _override_ingestion_service(db_session, httpx.MockTransport(handler)):
        first = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/acme/jobs/101"},
        )
        assert first.status_code == 201
        first_body = first.json()
        assert first_body["created"] is True
        job_id = first_body["job"]["id"]

        second = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/acme/jobs/101"},
        )
        assert second.status_code == 200
        second_body = second.json()
        assert second_body["created"] is False
        assert second_body["job"]["id"] == job_id
        assert second_body["source"]["id"] == first_body["source"]["id"]
        assert second_body["posting"]["id"] == first_body["posting"]["id"]

    list_resp = client.get("/api/v1/jobs", headers=headers)
    assert list_resp.status_code == 200
    assert any(item["id"] == job_id for item in list_resp.json()["items"])

    detail_resp = client.get(f"/api/v1/jobs/{job_id}", headers=headers)
    assert detail_resp.status_code == 200
    assert detail_resp.json()["job"]["id"] == job_id


def test_e2e_lever_and_ashby_ingestion_via_mock_transport(client: TestClient, db_session: Session):
    headers = _register_and_auth_headers(client, f"e2e.ats.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    lever_id = "11111111-2222-3333-4444-555555555555"
    ashby_url = "https://jobs.ashbyhq.com/ashco/graduate-backend-engineer"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.lever.co" and request.url.path.endswith(f"/v0/postings/globex/{lever_id}"):
            return httpx.Response(
                200,
                json={
                    "id": lever_id,
                    "text": "Junior Platform Engineer",
                    "hostedUrl": f"https://jobs.lever.co/globex/{lever_id}",
                    "applyUrl": f"https://jobs.lever.co/globex/{lever_id}/apply",
                    "categories": {"location": "Remote", "commitment": "Full-time"},
                    "workplaceType": "remote",
                    "descriptionPlain": "Entry-level platform role.",
                },
            )
        if request.url.host == "api.ashbyhq.com" and request.url.path.endswith("/posting-api/job-board/ashco"):
            return httpx.Response(
                200,
                json={
                    "jobs": [
                        {
                            "title": "Graduate Backend Engineer",
                            "jobUrl": ashby_url,
                            "applyUrl": f"{ashby_url}/application",
                            "location": "New Delhi, India",
                            "employmentType": "FullTime",
                            "workplaceType": "Hybrid",
                            "isListed": True,
                            "descriptionPlain": "New grad software engineer role.",
                        }
                    ]
                },
            )
        return httpx.Response(404, json={"error": "not found"})

    with _override_ingestion_service(db_session, httpx.MockTransport(handler)):
        lever_resp = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={
                "url": f"https://jobs.lever.co/globex/{lever_id}",
                "company_name": "Globex",
            },
        )
        assert lever_resp.status_code == 201
        assert lever_resp.json()["created"] is True

        ashby_resp = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": ashby_url, "company_name": "AshCo"},
        )
        assert ashby_resp.status_code == 201
        assert ashby_resp.json()["created"] is True
        assert ashby_resp.json()["posting"]["external_job_id"] is None


def test_e2e_invalid_greenhouse_board_metadata_returns_502(client: TestClient, db_session: Session):
    headers = _register_and_auth_headers(client, f"e2e.noco.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/boards/noco/jobs/202"):
            return httpx.Response(
                200,
                json={
                    "id": 202,
                    "internal_job_id": 9002,
                    "title": "Software Engineer I",
                    "absolute_url": "https://boards.greenhouse.io/noco/jobs/202",
                    "location": {"name": "Remote"},
                    "content": "<p>New grad role.</p>",
                },
            )
        if request.url.path == "/v1/boards/noco":
            return httpx.Response(200, json={})
        return httpx.Response(404, json={"error": "not found"})

    with _override_ingestion_service(db_session, httpx.MockTransport(handler)):
        resp = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/noco/jobs/202"},
        )
    assert resp.status_code == 502

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingLocation)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingRemoteEligibility)).scalars().all() == []


def test_e2e_missing_company_metadata_returns_422(client: TestClient, db_session: Session):
    headers = _register_and_auth_headers(client, f"e2e.noco.lever.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    lever_id = "11111111-2222-3333-4444-555555555555"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.lever.co" and request.url.path.endswith(f"/v0/postings/globex/{lever_id}"):
            return httpx.Response(
                200,
                json={
                    "id": lever_id,
                    "text": "Junior Platform Engineer",
                    "hostedUrl": f"https://jobs.lever.co/globex/{lever_id}",
                    "applyUrl": f"https://jobs.lever.co/globex/{lever_id}/apply",
                    "categories": {"location": "Remote", "commitment": "Full-time"},
                    "workplaceType": "remote",
                    "descriptionPlain": "Entry-level platform role.",
                },
            )
        return httpx.Response(404, json={"error": "not found"})

    with _override_ingestion_service(db_session, httpx.MockTransport(handler)):
        resp = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": f"https://jobs.lever.co/globex/{lever_id}"},
        )
    assert resp.status_code == 422

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingLocation)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingRemoteEligibility)).scalars().all() == []


def test_e2e_concurrent_identical_ingestion_converges_201_and_200(
    pg_test_session_factory: sessionmaker[Session],
):
    barrier = threading.Barrier(2)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/boards/raceco/jobs/303"):
            barrier.wait(timeout=5.0)
            return httpx.Response(
                200,
                json={
                    "id": 303,
                    "internal_job_id": 7003,
                    "title": "Associate Backend Engineer",
                    "absolute_url": "https://boards.greenhouse.io/raceco/jobs/303",
                    "location": {"name": "Delhi, India"},
                    "content": "<p>Entry-level backend role.</p>",
                },
            )
        if request.url.path == "/v1/boards/raceco":
            return httpx.Response(200, json={"name": "RaceCo"})
        return httpx.Response(404, json={"error": "not found"})

    def _per_request_db():
        req_db = pg_test_session_factory()
        try:
            yield req_db
        finally:
            req_db.close()

    service = JobIngestionService(
        session_factory=pg_test_session_factory,
        connector_factory=_build_connector_factory(httpx.MockTransport(handler)),
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
    )

    prev_db = app.dependency_overrides.get(get_db)
    prev_svc = app.dependency_overrides.get(get_job_ingestion_service)
    app.dependency_overrides[get_db] = _per_request_db
    app.dependency_overrides[get_job_ingestion_service] = lambda: service

    try:
        setup_client = TestClient(app)
        headers = _register_and_auth_headers(setup_client, f"e2e.race.{uuid4().hex[:6]}@example.com")
        setup_client.cookies.clear()
        setup_client.close()

        def _worker(_idx: int) -> tuple[int, dict[str, Any]]:
            worker_client = TestClient(app)
            worker_client.cookies.clear()
            try:
                r = worker_client.post(
                    "/api/v1/jobs/manual",
                    headers=headers,
                    json={"url": "https://boards.greenhouse.io/raceco/jobs/303"},
                )
                return r.status_code, r.json()
            finally:
                worker_client.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(_worker, [0, 1]))
    finally:
        if prev_db is not None:
            app.dependency_overrides[get_db] = prev_db
        else:
            app.dependency_overrides.pop(get_db, None)
        if prev_svc is not None:
            app.dependency_overrides[get_job_ingestion_service] = prev_svc
        else:
            app.dependency_overrides.pop(get_job_ingestion_service, None)

    statuses = sorted(code for code, _ in results)
    assert statuses == [200, 201]

    by_status = {code: body for code, body in results}
    assert by_status[201]["created"] is True
    assert by_status[200]["created"] is False
    assert by_status[201]["job"]["id"] == by_status[200]["job"]["id"]
    assert by_status[201]["source"]["id"] == by_status[200]["source"]["id"]
    assert by_status[201]["posting"]["id"] == by_status[200]["posting"]["id"]

    verify_db = pg_test_session_factory()
    try:
        assert len(verify_db.execute(select(JobSource)).scalars().all()) == 1
        assert len(verify_db.execute(select(Job)).scalars().all()) == 1
        assert len(verify_db.execute(select(JobSourcePosting)).scalars().all()) == 1
    finally:
        verify_db.close()


def test_e2e_recognized_uniqueness_race_converges_on_retry(
    client: TestClient,
    pg_test_session_factory: sessionmaker[Session],
):
    headers = _register_and_auth_headers(client, f"e2e.retry.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    seed_session = pg_test_session_factory()
    try:
        with seed_session.begin():
            committed_source = JobSource(
                ats_provider="greenhouse",
                api_region="global",
                board_identifier="retryco",
                company_name="RetryCo",
                is_active=True,
                failure_count=0,
            )
            seed_session.add(committed_source)
            seed_session.flush()
            committed_source_id = committed_source.id
    finally:
        seed_session.close()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/boards/retryco/jobs/404"):
            return httpx.Response(
                200,
                json={
                    "id": 404,
                    "internal_job_id": 8004,
                    "title": "Junior Systems Engineer",
                    "absolute_url": "https://boards.greenhouse.io/retryco/jobs/404",
                    "location": {"name": "Bengaluru, India"},
                    "content": "<p>Entry role.</p>",
                },
            )
        if request.url.path == "/v1/boards/retryco":
            return httpx.Response(200, json={"name": "RetryCo"})
        return httpx.Response(404, json={"error": "not found"})

    connector_factory = _build_connector_factory(httpx.MockTransport(handler))
    service = JobIngestionService(
        session_factory=pg_test_session_factory,
        connector_factory=connector_factory,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
    )

    winner_ids: dict[str, Any] = {}
    injected = {"done": False}
    orig_upsert = service._upsert_posting_and_job

    def _competing_winner_and_race(session: Session, source: JobSource, prepared: Any):
        if not injected["done"]:
            injected["done"] = True
            competing_session = pg_test_session_factory()
            try:
                with competing_session.begin():
                    comp_source = competing_session.get(JobSource, committed_source_id)
                    assert comp_source is not None
                    comp_posting, comp_disposition = orig_upsert(competing_session, comp_source, prepared)
                    service._sync_locations(competing_session, comp_posting, prepared)
                    service._sync_remote_eligibility(competing_session, comp_posting, prepared)
                    competing_session.flush()
                    winner_ids["source_id"] = comp_source.id
                    winner_ids["job_id"] = comp_posting.job_id
                    winner_ids["posting_id"] = comp_posting.id
                assert comp_disposition is PersistenceDisposition.INSERTED
            finally:
                competing_session.close()

            raise IntegrityError(
                "INSERT INTO job_source_postings ...",
                params=None,
                orig=Exception(
                    'duplicate key value violates unique constraint "uq_posting_source_external_id"'
                ),
            )

        return orig_upsert(session, source, prepared)

    service._upsert_posting_and_job = _competing_winner_and_race  # type: ignore[method-assign]

    prev = app.dependency_overrides.get(get_job_ingestion_service)
    app.dependency_overrides[get_job_ingestion_service] = lambda: service
    try:
        resp = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/retryco/jobs/404"},
        )
    finally:
        if prev is not None:
            app.dependency_overrides[get_job_ingestion_service] = prev
        else:
            app.dependency_overrides.pop(get_job_ingestion_service, None)

    assert resp.status_code == 200
    body = resp.json()
    assert body["created"] is False
    assert body["source"]["id"] == str(winner_ids["source_id"])
    assert body["job"]["id"] == str(winner_ids["job_id"])
    assert body["posting"]["id"] == str(winner_ids["posting_id"])

    verify_db = pg_test_session_factory()
    try:
        assert len(verify_db.execute(select(JobSource)).scalars().all()) == 1
        assert len(verify_db.execute(select(Job)).scalars().all()) == 1
        assert len(verify_db.execute(select(JobSourcePosting)).scalars().all()) == 1
    finally:
        verify_db.close()


def test_e2e_exhausted_identity_retries_return_409(client: TestClient, db_session: Session):
    headers = _register_and_auth_headers(client, f"e2e.exhaust.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/boards/exhaustco/jobs/409"):
            return httpx.Response(
                200,
                json={
                    "id": 409,
                    "internal_job_id": 8409,
                    "title": "Junior Backend Engineer",
                    "absolute_url": "https://boards.greenhouse.io/exhaustco/jobs/409",
                    "location": {"name": "Delhi, India"},
                    "content": "<p>Entry role.</p>",
                },
            )
        if request.url.path == "/v1/boards/exhaustco":
            return httpx.Response(200, json={"name": "ExhaustCo"})
        return httpx.Response(404, json={"error": "not found"})

    persistence_attempt_session_ids: list[int] = []
    rolled_back_session_ids: set[int] = set()
    closed_without_tx_ids: set[int] = set()

    class _TrackedIdentityRaceSession(Session):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            sid = id(self)

            def _on_after_rollback(_tx: Any) -> None:
                rolled_back_session_ids.add(sid)

            event.listen(self, "after_rollback", _on_after_rollback)

        def close(self) -> None:
            in_tx = self.in_transaction()
            super().close()
            if not in_tx and not self.in_transaction():
                closed_without_tx_ids.add(id(self))

        def flush(self, objects=None):
            for obj in list(self.new):
                if isinstance(obj, JobSourcePosting):
                    if id(self) not in persistence_attempt_session_ids:
                        persistence_attempt_session_ids.append(id(self))
                    raise IntegrityError(
                        "INSERT INTO job_source_postings ...",
                        params=None,
                        orig=Exception(
                            "UNIQUE constraint failed: job_source_postings.source_id, job_source_postings.external_job_id"
                        ),
                    )
            return super().flush(objects)

    with _override_ingestion_service(
        db_session,
        httpx.MockTransport(handler),
        session_cls=_TrackedIdentityRaceSession,
    ):
        resp = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/exhaustco/jobs/409"},
        )

    expected_attempts = MAX_CONCURRENCY_RETRIES + 1
    assert expected_attempts == 3
    distinct_persistence_ids = set(persistence_attempt_session_ids)
    assert len(persistence_attempt_session_ids) == 3
    assert len(distinct_persistence_ids) == 3
    assert distinct_persistence_ids.issubset(rolled_back_session_ids)
    assert distinct_persistence_ids.issubset(closed_without_tx_ids)
    assert resp.status_code == 409

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingLocation)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingRemoteEligibility)).scalars().all() == []


def test_e2e_non_identity_integrity_error_returns_500_with_rollback(client: TestClient, db_session: Session):
    headers = _register_and_auth_headers(client, f"e2e.fk.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/boards/fkco/jobs/505"):
            return httpx.Response(
                200,
                json={
                    "id": 505,
                    "internal_job_id": 9005,
                    "title": "Junior Backend Engineer",
                    "absolute_url": "https://boards.greenhouse.io/fkco/jobs/505",
                    "location": {"name": "Delhi, India"},
                    "content": "<p>Entry role.</p>",
                },
            )
        if request.url.path == "/v1/boards/fkco":
            return httpx.Response(200, json={"name": "FkCo"})
        return httpx.Response(404, json={"error": "not found"})

    class _NonIdentityIntegritySession(Session):
        def flush(self, objects=None):
            for obj in list(self.new):
                if isinstance(obj, JobSourcePostingRemoteEligibility):
                    raise IntegrityError(
                        "INSERT INTO job_source_posting_remote_eligibility ...",
                        params=None,
                        orig=Exception("FOREIGN KEY constraint failed"),
                    )
            return super().flush(objects)

    with _override_ingestion_service(
        db_session,
        httpx.MockTransport(handler),
        session_cls=_NonIdentityIntegritySession,
    ):
        resp = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/fkco/jobs/505"},
        )

    assert resp.status_code == 500
    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingLocation)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingRemoteEligibility)).scalars().all() == []


def test_e2e_identity_conflict_returns_409(client: TestClient, db_session: Session):
    headers = _register_and_auth_headers(client, f"e2e.conflict.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    submitted_url = "https://boards.greenhouse.io/confco/jobs/606"
    submitted_canonical_url = resolve_job_url(submitted_url).canonical_posting_url
    other_canonical_url = "https://boards.greenhouse.io/confco/jobs/606-other"

    source = JobSource(
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="confco",
        company_name="ConfCo",
        is_active=True,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()

    job_a = Job(
        company_name="ConfCo",
        title="Posting A Job",
        normalized_title="posting a job",
        dedupe_key=f"dk:{uuid4().hex}",
        entry_level_classification="unknown",
    )
    job_b = Job(
        company_name="ConfCo",
        title="Posting B Job",
        normalized_title="posting b job",
        dedupe_key=f"dk:{uuid4().hex}",
        entry_level_classification="unknown",
    )
    db_session.add_all([job_a, job_b])
    db_session.flush()

    posting_a = JobSourcePosting(
        source_id=source.id,
        job_id=job_a.id,
        external_job_id="606",
        source_url=other_canonical_url,
        canonical_url=other_canonical_url,
        content_hash="a" * 64,
        content_hash_version="v1",
    )
    posting_b = JobSourcePosting(
        source_id=source.id,
        job_id=job_b.id,
        external_job_id="607",
        source_url=submitted_canonical_url,
        canonical_url=submitted_canonical_url,
        content_hash="b" * 64,
        content_hash_version="v1",
    )
    db_session.add_all([posting_a, posting_b])
    db_session.commit()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/boards/confco/jobs/606"):
            return httpx.Response(
                200,
                json={
                    "id": 606,
                    "internal_job_id": 9006,
                    "title": "Junior QA Engineer",
                    "absolute_url": submitted_url,
                    "location": {"name": "Delhi, India"},
                    "content": "<p>Entry role.</p>",
                },
            )
        if request.url.path == "/v1/boards/confco":
            return httpx.Response(200, json={"name": "ConfCo"})
        return httpx.Response(404, json={"error": "not found"})

    with _override_ingestion_service(db_session, httpx.MockTransport(handler)):
        conflict_resp = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": submitted_url},
        )
        assert conflict_resp.status_code == 409

    db_session.expire_all()
    postings = list(db_session.execute(select(JobSourcePosting)).scalars().all())
    assert len(postings) == 2
    by_ext = {p.external_job_id: p for p in postings}
    assert set(by_ext.keys()) == {"606", "607"}
    assert by_ext["606"].id == posting_a.id
    assert by_ext["606"].job_id == job_a.id
    assert by_ext["606"].canonical_url == other_canonical_url
    assert by_ext["607"].id == posting_b.id
    assert by_ext["607"].job_id == job_b.id
    assert by_ext["607"].canonical_url == submitted_canonical_url


def test_e2e_greenhouse_description_extraction_backfill_and_non_destructive_updates(
    client: TestClient,
    db_session: Session,
):
    headers = _register_and_auth_headers(client, f"e2e.gh.desc.{uuid4().hex[:6]}@example.com")
    client.cookies.clear()

    current_content: dict[str, Any] = {
        "content": (
            "&amp;lt;div class=&amp;quot;content-intro&amp;quot;&amp;gt;"
            "&amp;lt;h2&amp;gt;About the Team&amp;lt;/h2&amp;gt;"
            "&amp;lt;p&amp;gt;We build developer infrastructure &amp;amp;amp; APIs.&amp;lt;/p&amp;gt;"
            "&amp;lt;ul&amp;gt;"
            "&amp;lt;li&amp;gt;0-2 years of Python experience&amp;lt;/li&amp;gt;"
            "&amp;lt;li&amp;gt;Familiarity with PostgreSQL&amp;lt;/li&amp;gt;"
            "&amp;lt;/ul&amp;gt;"
            "&amp;lt;/div&amp;gt;"
        )
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/boards/acme/jobs/701"):
            return httpx.Response(
                200,
                json={
                    "id": 701,
                    "internal_job_id": 9701,
                    "title": "Junior Software Engineer",
                    "absolute_url": "https://boards.greenhouse.io/acme/jobs/701",
                    "location": {"name": "Remote - US"},
                    "content": current_content["content"],
                    "requisition_id": "GH-701",
                },
            )
        if request.url.path == "/v1/boards/acme":
            return httpx.Response(200, json={"name": "Acme Corp"})
        return httpx.Response(404, json={"error": "not found"})

    expected_description_text = (
        "About the Team\n\n"
        "We build developer infrastructure & APIs.\n\n"
        "- 0-2 years of Python experience\n"
        "- Familiarity with PostgreSQL"
    )

    with _override_ingestion_service(db_session, httpx.MockTransport(handler)):
        # 1. Initial Greenhouse ingestion extracts and persists description_text
        first = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/acme/jobs/701"},
        )
        assert first.status_code == 201
        first_body = first.json()
        assert first_body["created"] is True
        assert first_body["posting"]["apply_url"] is None
        assert first_body["job"]["description_text"] == expected_description_text

        job_id = first_body["job"]["id"]
        detail = client.get(f"/api/v1/jobs/{job_id}", headers=headers)
        assert detail.status_code == 200
        assert detail.json()["job"]["description_text"] == expected_description_text

        db_session.expire_all()
        job_row = db_session.execute(select(Job)).scalar_one()
        posting_row = db_session.execute(select(JobSourcePosting)).scalar_one()
        original_job_id = job_row.id
        original_posting_id = posting_row.id
        original_dedupe_key = job_row.dedupe_key
        original_first_seen = posting_row.first_seen_at

        # 2. Simulate legacy persisted Greenhouse row where description_text was NULL
        job_row.description_text = None
        legacy_snapshot = dict(posting_row.normalized_snapshot)
        legacy_snapshot["description_text"] = None
        posting_row.normalized_snapshot = legacy_snapshot
        legacy_hash = _compute_content_hash(legacy_snapshot)
        posting_row.content_hash = legacy_hash
        db_session.commit()

        # 3. Re-ingest same posting -> recovers description_text, snapshot, and content_hash in place
        second = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/acme/jobs/701"},
        )
        assert second.status_code == 200
        assert second.json()["created"] is False
        assert second.json()["job"]["description_text"] == expected_description_text

        db_session.expire_all()
        assert len(db_session.execute(select(Job)).scalars().all()) == 1
        assert len(db_session.execute(select(JobSourcePosting)).scalars().all()) == 1

        recovered_job = db_session.execute(select(Job)).scalar_one()
        recovered_posting = db_session.execute(select(JobSourcePosting)).scalar_one()
        assert recovered_job.id == original_job_id
        assert recovered_posting.id == original_posting_id
        assert recovered_job.dedupe_key == original_dedupe_key
        assert recovered_posting.first_seen_at == original_first_seen
        assert recovered_job.description_text == expected_description_text
        assert (
            recovered_posting.normalized_snapshot["description_text"]
            == expected_description_text
        )
        assert recovered_posting.content_hash != legacy_hash

        # 4. Upstream returns empty content -> snapshot reflects upstream, Job retains last known-good description
        current_content["content"] = None
        third = client.post(
            "/api/v1/jobs/manual",
            headers=headers,
            json={"url": "https://boards.greenhouse.io/acme/jobs/701"},
        )
        assert third.status_code == 200
        assert third.json()["job"]["description_text"] == expected_description_text

        db_session.expire_all()
        protected_job = db_session.execute(select(Job)).scalar_one()
        protected_posting = db_session.execute(select(JobSourcePosting)).scalar_one()
        assert protected_job.id == original_job_id
        assert protected_job.description_text == expected_description_text
        assert protected_job.description_html is not None
        assert protected_posting.normalized_snapshot["description_text"] is None
