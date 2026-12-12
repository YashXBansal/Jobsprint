# JobSprint API v1 Specification

**Base URL:** `/api/v1`
**Documentation UI:** `http://localhost:8000/api/v1/docs`
**OpenAPI schema:** `http://localhost:8000/api/v1/openapi.json`
**Latest evidenced live schema check:** 10 December 2026
**Documentation update:** 12 December 2026

This specification separates HTTP routes observed in the running FastAPI application's OpenAPI schema from service-layer capabilities, schema/DTO definitions, and frontend consumption. The live OpenAPI schema is authoritative for the registered HTTP contract. The 7 December 2026 route inventory is retained below as a historical record; the Phase 2.2.4 Jobs API routes were confirmed in the running application's `/api/v1/openapi.json` on 10 December 2026. The frontend integration status was updated on 12 December 2026; the Phase 2.4.1 frontend work did not add or change backend routes.

## 1. Live, Runtime-Verified Routes

The following paths were present in `GET /api/v1/openapi.json` during the 7 December 2026 verification (historical inventory, retained as a record):

| Method  | Path                                                     | Area              |
| ------- | -------------------------------------------------------- | ----------------- |
| `POST`  | `/api/v1/auth/register`                                  | Authentication    |
| `POST`  | `/api/v1/auth/login`                                     | Authentication    |
| `POST`  | `/api/v1/auth/logout`                                    | Authentication    |
| `GET`   | `/api/v1/auth/me`                                        | Authentication    |
| `GET`   | `/api/v1/profile`                                        | Candidate profile |
| `PATCH` | `/api/v1/profile`                                        | Candidate profile |
| `POST`  | `/api/v1/profile/resume`                                 | Resume upload     |
| `GET`   | `/api/v1/profile/resumes`                                | Resume versions   |
| `GET`   | `/api/v1/profile/resumes/versions/{version_id}/download` | Resume download   |

### Runtime-Verified Jobs API Routes — 10 December 2026 (Phase 2.2.4)

The following paths were confirmed in the running application's `/api/v1/openapi.json` on 10 December 2026:

| Method | Path                    | Area                     | Status                   |
| ------ | ----------------------- | ------------------------ | ------------------------ |
| `POST` | `/api/v1/jobs/manual`   | Manual ATS job ingestion | Verified in live OpenAPI |
| `GET`  | `/api/v1/jobs`          | Paginated persisted jobs | Verified in live OpenAPI |
| `GET`  | `/api/v1/jobs/{job_id}` | Job detail and postings  | Verified in live OpenAPI |

The health endpoint is registered separately at `GET /health`, outside the `/api/v1` prefix.

### Authentication and session handling

- `POST /auth/register` — Register a candidate account and initialize its candidate profile.
- `POST /auth/login` — Authenticate credentials and establish a session according to the active authentication implementation.
- `POST /auth/logout` — Clear the session cookie.
- `GET /auth/me` — Return authenticated user metadata.

Authenticated requests support the application's configured session mechanism. The backend authentication dependency and current route schemas remain authoritative for exact cookie and Bearer-token behavior.

### Candidate profile and resume APIs

- `GET /profile` — Retrieve the candidate profile.
- `PATCH /profile` — Update candidate profile fields.
- `POST /profile/resume` — Upload a PDF or DOCX resume as multipart form data.
- `GET /profile/resumes` — List the Master Resume and historical versions.
- `GET /profile/resumes/versions/{version_id}/download` — Download the original uploaded file for a resume version.

Resume ingestion uses PyMuPDF for PDF text extraction and `python-docx` for DOCX extraction. Extracted candidate facts requiring confirmation must not be silently promoted to verified facts.

### Jobs API (Phase 2.2.4 — Implemented and Verified)

All `/api/v1/jobs` endpoints require an active authenticated user via `get_current_user` (supporting `Authorization: Bearer <JWT>` and the `jobsprint_token` HttpOnly cookie) and return `401 Unauthorized` for missing, invalid, expired, or inactive accounts. The persisted job catalogue is shared across all active authenticated users.

- `POST /jobs/manual` — Authenticate and ingest one supported Greenhouse, Lever, or Ashby posting URL via `JobIngestionService.ingest(JobIngestRequest)`. Returns `201 Created` (`JobIngestResponse`) when a new posting/job is persisted, `200 OK` (`JobIngestResponse`) when ingestion resolves idempotently to an existing posting, `400 Bad Request` (`UnsupportedOrInvalidJobUrlError`), `401 Unauthorized`, `409 Conflict` (`PostingIdentityConflictError`), `422 Unprocessable Entity` (request validation error, `MissingCompanyNameError`, or `PostingNormalizationError`), `500 Internal Server Error` (`IngestionPersistenceError` or unexpected error), and `502 Bad Gateway` (`AtsRetrievalError`).
- `GET /jobs` — Return paginated persisted jobs (`PaginatedJobsResponse`: `items`, `total`, `page`, `page_size`, `has_next`). Supports `page` (default `1`, `>= 1`), `page_size` (default `20`, `1..100`), optional `entry_level_classification` (`likely_entry_level`, `not_entry_level`, `unknown`, `needs_review`), and optional `ats_provider` (`greenhouse`, `lever`, `ashby`). Ordered deterministically by `Job.created_at DESC, Job.id DESC`, with distinct job counts when filtering by `ats_provider`.
- `GET /jobs/{job_id}` — Return one persisted job (`JobSummary`) and all associated source postings (`list[JobPostingDetail]`, each pairing `JobSourcePostingSummary` and `JobSourceSummary`, ordered by `first_seen_at DESC, id DESC`) as `JobDetailResponse`. Returns `404 Not Found` if `job_id` does not exist and `422 Unprocessable Entity` for invalid UUID syntax. Excludes `raw_payload`, `normalized_snapshot`, `content_hash`, and internal metadata.

Concurrent submissions of the same posting are handled in `JobIngestionService`: a recognized source-identity or posting-identity uniqueness conflict is retried a bounded number of times, each attempt using a new database session. If the conflict persists, `PostingIdentityConflictError` is raised and the route returns `409 Conflict`.

Out-of-scope endpoints not implemented in Phase 2.2.4:

- `POST /api/v1/jobs/discover`
- `GET /api/v1/jobs/sources`
- `GET /api/v1/jobs/sources/{id}`
- `POST /api/v1/jobs/apply`

#### Verification status (10 December 2026)

- Automated API tests: 20 passed, 0 failed, 2 warnings. The manual-ingestion endpoint tests use a stub ingestion service.
- Full backend regression: 566 passed, 0 failed, 3 warnings.
- Docker: the backend image was rebuilt and the backend container started successfully.
- Runtime OpenAPI: `POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` were confirmed in the running application's `/api/v1/openapi.json`.
- At that checkpoint, real external ATS end-to-end verification through the live HTTP endpoint to the database had not yet been performed; see Phase 2.2.5 verification status below.

#### Phase 2.2.5 verification status

- Full backend regression: 575 passed, 0 failed, 3 warnings (11 December 2026 recorded result).
- Deterministic end-to-end tests use `httpx.MockTransport` for ATS responses. They do not contact a real external ATS.
- PostgreSQL concurrency and bounded-retry tests passed.
- Not yet performed: live external ATS smoke testing.

## 1.1 Frontend Consumption Status — 12 December 2026

Phase 2.4.1 added the first shared Job Catalogue frontend integration while keeping the backend HTTP contract unchanged. The manual ATS ingestion form was already present and is preserved.

| Frontend surface              | Existing API consumed                    | Current behavior                                                                                                                                                                      |
| ----------------------------- | ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `/jobs` manual-ingestion form | `POST /api/v1/jobs/manual`               | Submits a supported Greenhouse, Lever, or Ashby URL; retains URL validation, optional fallback company name, created/duplicate result handling, and original posting link.            |
| Shared Job Catalogue          | `GET /api/v1/jobs`                       | Loads page 1 with `page_size=20` and uses backend pagination for Previous/Next navigation.                                                                                            |
| Job cards                     | `GET /api/v1/jobs` response `items`      | Displays title, company, optional location, entry-level classification, optional description preview, and a link to `/jobs/{id}`. No ATS provider is inferred from the list response. |
| Job detail link               | `GET /api/v1/jobs/{job_id}` is available | The catalogue links to the detail route; the complete frontend dossier experience is scheduled for Phase 2.4.3.                                                                       |

The Phase 2.4.1 catalogue currently sends `page` and `page_size`. Although the backend already supports `entry_level_classification` and `ats_provider` query parameters, the frontend filter controls are not implemented yet; they are the scope of Phase 2.4.2. The backend filter contract is not being added or changed by that frontend milestone.

The catalogue provides loading, error/retry, empty, out-of-range, and result states. It uses request-sequence protection to prevent stale page responses from replacing newer selections and refreshes page 1 after successful manual ingestion or duplicate resolution.

The authenticated application shell is responsive (mobile drawer below 768px, compact tablet navigation from 768px to 1023px, full sidebar at 1024px and above). These are frontend behaviors, not API routes.

Frontend verification on 12 December 2026: `npm run lint`, `npm run typecheck`, and `npm run build` passed. The build generated 15 static pages and compiled dynamic routes. The build warning about React 18 deprecation in Next.js 16.5.1 is non-failing and does not change this API contract.

## 2. Job Discovery: Service-Layer Status Versus HTTP API

### Existing service-layer components

The backend contains the shared connector contract (`BaseConnector`, `RawJobPosting`, and `ConnectorSourceConfig`) and provider adapters for:

- Greenhouse public job-board API, including targeted individual-posting retrieval and board metadata retrieval.
- Lever public postings API, including global and EU endpoints and targeted individual-posting retrieval.
- Ashby public job-board API, including exact canonical posting URL lookup. Ashby external job IDs may be `None`.

The URL resolver in `backend/app/services/job_url_resolver.py` accepts allowlisted HTTPS ATS posting URLs for Greenhouse, Lever, and Ashby. It validates hosts, ports, credentials, paths, and identifiers; applies provider-aware canonical query handling; and returns provider/board/region/identity/API-endpoint information. It is a supported-ATS URL resolver, not generic career-page scraping.

`JobNormalizer`, `EntryLevelClassifier`, and `JobIngestionService` (`backend/app/services/job_ingestion_service.py`) implement the deterministic transformation and transactional persistence flow.

`JobIngestionService` and the Phase 2.2.4 FastAPI routes are implemented in code, and the Phase 2.2.4 routes were confirmed in the live running server's OpenAPI schema on 10 December 2026. Phase 2.2.5 added deterministic end-to-end tests using `httpx.MockTransport` and PostgreSQL concurrency and bounded-retry tests; live external ATS smoke testing remains pending.

### Current Phase 2 numbering

| Milestone | Scope                                               | Status                   |
| --------- | --------------------------------------------------- | ------------------------ |
| **2.1**   | ATS connector and discovery foundation              | Complete                 |
| **2.2.1** | ATS URL resolver and request/response schemas       | Complete                 |
| **2.2.2** | Targeted ATS connector retrieval                    | Complete                 |
| **2.2.3** | Job ingestion service and transactional persistence | Complete                 |
| **2.2.4** | Authenticated Jobs API                              | Implemented and verified |
| **2.2.5** | End-to-end integration and regression testing       | Complete                 |

### Frontend delivery milestones

| Milestone | Scope                                                                                                               | Status                                            |
| --------- | ------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- |
| **2.4.1** | Manual-ingestion page integration, shared paginated catalogue, reusable job cards, and responsive application shell | Complete; frontend checks passed 12 December 2026 |
| **2.4.2** | Classification/provider filters, reset behavior, and filter-aware pagination                                        | Next; not implemented                             |
| **2.4.3** | Complete frontend job dossier using the existing detail endpoint                                                    | Planned                                           |
| **2.4.4** | Catalogue/dossier integration and regression                                                                        | Planned                                           |

### Job API DTOs

`backend/app/schemas/job.py` defines these Pydantic models:

- `JobIngestRequest` — `url` and optional `company_name` fallback.
- `JobSummary` — canonical job response fields.
- `JobSourcePostingSummary` — source-posting response fields.
- `JobSourceSummary` — source response fields.
- `JobIngestResponse` — `created`, `job`, `posting`, and `source` aggregate response.
- `PaginatedJobsResponse` — `items`, `total`, `page`, `page_size`, and `has_next` paginated list response.
- `JobPostingDetail` — paired `posting` and `source` summaries.
- `JobDetailResponse` — `job` and `postings` detail response.

### Runtime OpenAPI verification status

Historical record: in the live OpenAPI schema checked on 7 December 2026, no job-discovery HTTP routes were registered. In particular, the schema did not contain:

- `GET /api/v1/jobs`
- `GET /api/v1/jobs/{job_id}`
- `POST /api/v1/jobs/discover`
- `POST /api/v1/jobs/manual`
- `GET /api/v1/jobs/sources`
- `POST /api/v1/jobs/sources`

Phase 2.2.4 adds `backend/app/api/v1/jobs.py` and mounts `/api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` in `backend/app/api/v1/router.py`. On 10 December 2026, `POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` were confirmed in the running application's `/api/v1/openapi.json`. `POST /api/v1/jobs/discover`, `GET /api/v1/jobs/sources`, and `POST /api/v1/jobs/sources` remain unimplemented, out-of-scope endpoints.

## 3. Manual ATS URL Ingestion Status

The term **manual ATS URL ingestion** refers to submitting a supported Greenhouse, Lever, or Ashby posting URL. Its implementation is staged:

- **2.2.1 complete:** strict ATS URL resolution and request/response DTO definitions.
- **2.2.2 complete:** targeted provider retrieval for the resolved posting.
- **2.2.3 complete:** orchestration, normalization/classification integration, source/job/posting persistence, idempotency, and atomic rollback behavior (`JobIngestionService`).
- **2.2.4 implemented and verified (10 December 2026: 20 focused API tests, 566-test backend regression, live OpenAPI route inspection):** authenticated HTTP routes (`POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, `GET /api/v1/jobs/{job_id}`) and registration in the versioned router.
- **2.2.5 complete:** deterministic end-to-end integration tests using `httpx.MockTransport`, PostgreSQL concurrency and bounded-retry tests, and a 575-test full backend regression. Live external ATS smoke testing is still pending. Bulk discovery and background worker orchestration are not implemented. The first frontend catalogue integration is complete under Phase 2.4.1; filters and the complete dossier UI remain planned.

Generic JSON-LD `JobPosting` extraction, OpenGraph extraction, and arbitrary career-page scraping are not implemented by the supported-ATS resolver.

## 4. Geographic Reference Data

There are no public HTTP endpoints for GeoNames import or geographic reference-data administration in the verified route list.

Country, Admin1, and populated-place import is performed through service functions under `backend/app/services/geonames/`. These functions receive an existing SQLAlchemy session, parse and reconcile canonical identities and GeoNames IDs, validate hierarchy/invariants, and flush without committing or rolling back. The caller owns the encompassing transaction.

The recorded imported reference snapshot contains:

| Place type          |        Rows |
| ------------------- | ----------: |
| Countries           |         252 |
| Admin1 subdivisions |       3,865 |
| Populated places    |     226,697 |
| **Total**           | **230,814** |

A read-only Admin2 candidate audit covered 47,751 records. It did not insert districts. Automatic Admin2 insertion and city re-parenting remain disabled pending explicit hierarchy and identity authorization. GeoNames alternate-name data has not yet been imported.

## 5. Common API Conventions

- Versioned routers use the `/api/v1` prefix.
- Request/response validation uses Pydantic v2.
- ORM-backed response models use `from_attributes` where appropriate.
- Exact request fields, response models, status codes, authentication behavior, and error details must be read from the live OpenAPI schema and current route implementation rather than inferred from this path-level summary.

## 6. Error and Safety Semantics

- Do not infer candidate work authorization, graduation status, sponsorship needs, or other unconfirmed profile facts.
- Do not treat parser output as a candidate-approved answer.
- Do not auto-submit a job application unless a separately implemented and persisted human-approval workflow explicitly authorizes it.
- Do not interpret a generic `Remote` label as worldwide remote eligibility. Remote mode and geographic scope are distinct concepts and require source evidence.
- Do not treat `Job.dedupe_key` as a unique identity or merge jobs solely because that key matches.
- Do not represent URL resolver DTOs or service-layer connector methods as public HTTP endpoints.

## 7. Related Documentation

- `README.md` — setup, project progress, milestones, tests, and GeoNames snapshot.
- `docs/ARCHITECTURE.md` — services, data model, identity rules, transaction boundaries, and current implementation limits.
