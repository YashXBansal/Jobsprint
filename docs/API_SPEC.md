# JobSprint API v1 Specification

**Base URL:** `/api/v1`
**Documentation UI:** `http://localhost:8000/api/v1/docs`
**OpenAPI schema:** `http://localhost:8000/api/v1/openapi.json`
**Latest evidenced live schema check:** 7 December 2026
**Documentation update:** 9 December 2026

This specification separates HTTP routes observed in the running FastAPI application's OpenAPI schema from service-layer capabilities, schema/DTO definitions, and planned API work. The live OpenAPI schema is authoritative for the registered HTTP contract. The 9 December service-layer commit did not add or register job API routes; the last evidenced runtime route inventory remains the 7 December check.

## 1. Live, Runtime-Verified Routes

The following paths were present in `GET /api/v1/openapi.json` during the 7 December 2026 verification:

| Method | Path | Area |
|---|---|---|
| `POST` | `/api/v1/auth/register` | Authentication |
| `POST` | `/api/v1/auth/login` | Authentication |
| `POST` | `/api/v1/auth/logout` | Authentication |
| `GET` | `/api/v1/auth/me` | Authentication |
| `GET` | `/api/v1/profile` | Candidate profile |
| `PATCH` | `/api/v1/profile` | Candidate profile |
| `POST` | `/api/v1/profile/resume` | Resume upload |
| `GET` | `/api/v1/profile/resumes` | Resume versions |
| `GET` | `/api/v1/profile/resumes/versions/{version_id}/download` | Resume download |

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

## 2. Job Discovery: Service-Layer Status Versus HTTP API

### Existing service-layer components

The backend contains the shared connector contract (`BaseConnector`, `RawJobPosting`, and `ConnectorSourceConfig`) and provider adapters for:

- Greenhouse public job-board API, including targeted individual-posting retrieval and board metadata retrieval.
- Lever public postings API, including global and EU endpoints and targeted individual-posting retrieval.
- Ashby public job-board API, including exact canonical posting URL lookup. Ashby external job IDs may be `None`.

The URL resolver in `backend/app/services/job_url_resolver.py` accepts allowlisted HTTPS ATS posting URLs for Greenhouse, Lever, and Ashby. It validates hosts, ports, credentials, paths, and identifiers; applies provider-aware canonical query handling; and returns provider/board/region/identity/API-endpoint information. It is a supported-ATS URL resolver, not generic career-page scraping.

`JobNormalizer` and `EntryLevelClassifier` provide the deterministic transformations used by the planned ingestion flow.

These are backend service-layer components. They do not imply a callable job HTTP API or a complete persistence-backed ingestion workflow.

### Current Phase 2 numbering

| Milestone | Scope | Status |
|---|---|---|
| **2.1** | ATS connector and discovery foundation | Complete |
| **2.2.1** | ATS URL resolver and request/response schemas | Complete |
| **2.2.2** | Targeted ATS connector retrieval | Complete |
| **2.2.3** | Job ingestion service and transactional persistence | Not started; next milestone |
| **2.2.4** | Authenticated Jobs API | Not started |
| **2.2.5** | End-to-end integration and regression testing | Not started |

### Ingestion DTOs are not routes

`backend/app/schemas/job.py` defines these Pydantic models:

- `JobIngestRequest` — `url` and optional `company_name` fallback.
- `JobSummary` — canonical job response fields.
- `JobSourcePostingSummary` — source-posting response fields.
- `JobSourceSummary` — source response fields.
- `JobIngestResponse` — `created`, `job`, `posting`, and `source` aggregate response.

These DTOs are present in code but are not currently attached to a registered FastAPI job route. A schema class alone does not create an endpoint.

### No registered Jobs API routes

In the live OpenAPI schema checked on 7 December 2026, no job-discovery HTTP routes were registered. In particular, the schema did not contain:

- `GET /api/v1/jobs`
- `GET /api/v1/jobs/{id}`
- `POST /api/v1/jobs/discover`
- `POST /api/v1/jobs/manual`
- `GET /api/v1/jobs/sources`
- `POST /api/v1/jobs/sources`

The 9 December commit `1f9e527` added URL resolution, DTOs, and targeted ATS service methods; it did not add a Jobs router or route registration. Do not treat any of the paths above as callable until implemented, registered, and rechecked in OpenAPI.

## 3. Manual ATS URL Ingestion Status

The term **manual ATS URL ingestion** refers to submitting a supported Greenhouse, Lever, or Ashby posting URL. Its implementation is staged:

- **2.2.1 complete:** strict ATS URL resolution and request/response DTO definitions.
- **2.2.2 complete:** targeted provider retrieval for the resolved posting.
- **2.2.3 pending:** orchestration, normalization/classification integration, source/job/posting persistence, idempotency, and atomic rollback behavior.
- **2.2.4 pending:** authenticated HTTP route(s) and registration in the versioned router.
- **2.2.5 pending:** end-to-end and runtime OpenAPI verification.

Therefore, URL resolution and targeted retrieval exist as service-layer building blocks, but a successful manual-ingestion API request cannot yet be made. Generic JSON-LD `JobPosting` extraction, OpenGraph extraction, and arbitrary career-page scraping are not implemented by the supported-ATS resolver.

## 4. Geographic Reference Data

There are no public HTTP endpoints for GeoNames import or geographic reference-data administration in the verified route list.

Country, Admin1, and populated-place import is performed through service functions under `backend/app/services/geonames/`. These functions receive an existing SQLAlchemy session, parse and reconcile canonical identities and GeoNames IDs, validate hierarchy/invariants, and flush without committing or rolling back. The caller owns the encompassing transaction.

The recorded imported reference snapshot contains:

| Place type | Rows |
|---|---:|
| Countries | 252 |
| Admin1 subdivisions | 3,865 |
| Populated places | 226,697 |
| **Total** | **230,814** |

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
