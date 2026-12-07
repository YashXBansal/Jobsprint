# JobSprint API v1 Specification

**Base URL:** `/api/v1`
**Documentation UI:** `http://localhost:8000/api/v1/docs`
**OpenAPI schema:** `http://localhost:8000/api/v1/openapi.json`
**Live schema checked:** 7 December 2026

This specification separates routes observed in the running FastAPI application's OpenAPI schema from Phase 2 service-layer work and historical route designs. The live OpenAPI schema is authoritative for the currently registered HTTP API.

## Live, runtime-verified routes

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

The health endpoint is registered separately at `GET /health` (outside the `/api/v1` prefix).

### Authentication and session handling

- `POST /auth/register` — Register a candidate account and initialize its candidate profile.
- `POST /auth/login` — Authenticate credentials and establish the session according to the active authentication implementation.
- `POST /auth/logout` — Clear the session cookie.
- `GET /auth/me` — Return authenticated user metadata.

Authenticated requests support the application's configured session mechanism. The backend authentication dependency and current route schemas remain authoritative for exact cookie and Bearer-token behavior.

### Candidate profile and resume APIs

- `GET /profile` — Retrieve the candidate profile.
- `PATCH /profile` — Update candidate profile fields.
- `POST /profile/resume` — Upload a PDF or DOCX resume as multipart form data.
- `GET /profile/resumes` — List the Master Resume and historical versions.
- `GET /profile/resumes/versions/{version_id}/download` — Download the original uploaded file for a resume version.

Resume ingestion uses PyMuPDF for PDF text extraction and `python-docx` for DOCX extraction. Extracted candidate facts that require confirmation must not be silently promoted to verified facts.

## Job discovery: service-layer status versus HTTP API

The backend contains the shared connector contract (`BaseConnector`, `RawJobPosting`, and `ConnectorSourceConfig`) and provider adapters for:

- Greenhouse public job-board API.
- Lever public postings API, including global and EU regions.
- Ashby public job-board API.

The provider adapters are backend service-layer components. In the live OpenAPI schema checked on 7 December 2026, **no job-discovery HTTP routes were registered**. In particular, the schema did not contain:

- `GET /jobs`
- `GET /jobs/{id}`
- `POST /jobs/discover`
- `POST /jobs/manual`
- `GET /jobs/sources`
- `POST /jobs/sources`

Earlier project notes describe these as Phase 2 route/UI surfaces. They are not part of the currently verified HTTP contract and must not be treated as callable API endpoints until implemented, registered, and rechecked in OpenAPI.

### Manual URL ingestion

Manual URL extraction is not documented as an implemented API capability. A code search under `backend/app` performed on 7 December 2026 did not find an implementation for JSON-LD `JobPosting` extraction, OpenGraph extraction, or ATS URL detection/fallback parsing. This remains an implementation/verification gap.

## Geographic reference data

There are no public HTTP endpoints for GeoNames import or geographic reference-data administration in the verified route list.

Country and Admin1 ingestion is performed through service functions:

- `import_countries(session, file_path)`
- `import_admin1_divisions(session, file_path)`

These functions receive an existing SQLAlchemy session, parse and reconcile canonical identities and GeoNames IDs, validate hierarchy/invariants, and call `flush()` without committing or rolling back. The caller owns the encompassing transaction.

The current import contains 252 country records and 3,865 Admin1 subdivision records. City, Admin2, and alternate-name imports are not complete in this snapshot.

## Common API conventions

- Versioned routers use the `/api/v1` prefix.
- Request/response validation uses Pydantic v2.
- ORM-backed response models use `from_attributes` where appropriate.
- Exact request fields, response models, status codes, and error details must be read from the live OpenAPI schema and current route implementation rather than inferred from this path-level summary.

## Error and safety semantics

- Do not infer candidate work authorization, graduation status, sponsorship needs, or other unconfirmed profile facts.
- Do not treat parser output as a candidate-approved answer.
- Do not auto-submit a job application unless a separately implemented and persisted human-approval workflow explicitly authorizes it.
- Do not interpret a generic `Remote` label as worldwide remote eligibility. Remote type and geographic scope are distinct concepts and require source evidence.

## Related documentation

- `README.md` — setup, project progress, tests, and GeoNames snapshot.
- `docs/ARCHITECTURE.md` — services, data model, identity rules, transactions, and current boundaries.
