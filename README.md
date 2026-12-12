# JobSprint — Autonomous AI Job Search & Application Agent

JobSprint is a personal AI job-search and recruitment pipeline platform built around deterministic job normalization, explainable eligibility classification, multi-source job discovery, provenance-aware data, and human approval for consequential application actions.

The repository is developed in dependency-ordered phases. This README distinguishes implemented service-layer capabilities, database foundations, runtime-verified HTTP APIs, and work that is still planned. A schema, DTO, or connector is not described as a working end-to-end feature unless its complete path has been implemented and verified.

## Current Project Status

**Documentation snapshot:** 12 December 2026

**Latest pushed application commit:** `78030ac` — `feat: add paginated job catalogue and responsive navigation`

**Immediately preceding UI commit:** `9cef09b` — `fix: improve mobile profile and resume layouts`

**Recorded Alembic migration head:** `0007`

**Latest recorded full backend test run (11 December 2026):** 575 passed, 0 failed, 3 warnings.

**Latest frontend validation (12 December 2026):** `npm run lint`, `npm run typecheck`, and `npm run build` passed after the Phase 2.4.1 catalogue and responsive-shell changes. The production build generated 15 static pages and compiled the dynamic routes successfully. The build emitted a non-failing Next.js 16 warning that React 18 support is deprecated and React 19 is required before Next.js 17.

**PostgreSQL concurrency and bounded-retry tests:** passed.

**Focused URL-resolver and ATS-targeted-retrieval tests:** 133 passed.

**Focused Phase 2.2.4 Jobs API tests (10 December 2026):** 20 passed, 0 failed, 2 warnings.

**Live OpenAPI inspection (10 December 2026):** `POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` were confirmed in the running application's `/api/v1/openapi.json`.

**Imported geographic reference rows:** 230,814 (252 countries + 3,865 Admin1 subdivisions + 226,697 populated places).

On 10 December 2026, the backend image was rebuilt and the backend container started successfully. The 566-pass full backend regression at that checkpoint included the Phase 2.2.4 Jobs API tests, whose manual-ingestion endpoint tests use a stub ingestion service.

On 11 December 2026, Phase 2.2.5 completed deterministic end-to-end integration testing, PostgreSQL concurrency and bounded-retry testing, and the full backend regression with 575 passed, 0 failed, and 3 warnings. The deterministic E2E tests use `httpx.MockTransport` for ATS responses and do not contact real external ATS services. A live external ATS smoke test has not yet been performed.

### Completed and verified

- **Phase 1 — Platform foundation:** Docker Compose development stack, PostgreSQL schema, authentication, candidate profile, resume ingestion/versioning, structured extraction, and dashboard foundation.
- **Phase 2.1 — ATS connector and discovery foundation:** job/source data model and migrations; Greenhouse, Lever, and Ashby connector adapters; provider-independent normalization; deterministic entry-level classification; and GeoNames reference-data foundations/imports.
- **Phase 2.1 geographic reference data:** 252 country rows, 3,865 Admin1 subdivision rows, and 226,697 populated-place rows imported and independently verified (230,814 total).
- **Phase 2.1 Admin2 audit safety:** a read-only Admin2/district audit was completed. Automatic district insertion and automatic city re-parenting remain disabled; the audit is not an Admin2 import.
- **Phase 2.2.1 — URL resolver and request/response schemas:** strict ATS URL resolution for Greenhouse, Lever, and Ashby, plus Pydantic ingestion request/response DTOs. The resolver test module has 59 passing tests.
- **Phase 2.2.2 — Targeted ATS connector retrieval:** direct Greenhouse and Lever posting retrieval and exact canonical-URL lookup through Ashby's public board API. Targeted retrieval tests plus URL-resolver tests total 133 passing tests.
- **Phase 2.2.3 — Job ingestion service and transactional persistence:** `JobIngestionService` implemented and verified (20/20 focused tests; 546/546 backend suite at the Phase 2.2.3 checkpoint).
- **Phase 2.2.4 — Authenticated Jobs API:** implemented and verified through 20/20 focused API tests (2 warnings), the full backend regression (566 passed, 3 warnings), and live OpenAPI route inspection on 10 December 2026. Its manual-ingestion endpoint tests use a stub ingestion service.
- **Phase 2.2.5 — End-to-end integration and regression:** complete. Deterministic end-to-end tests use `httpx.MockTransport`; PostgreSQL concurrency and bounded-retry tests passed; the full backend regression passed with 575 passed, 0 failed, 3 warnings (11 December 2026 recorded result). Live external ATS smoke testing is still pending.
- **Frontend Phase 2.4.1 — Job catalogue and responsive application shell:** implemented and pushed in `78030ac`. The `/jobs` page retains manual ATS ingestion and now displays the shared persisted catalogue using backend-driven pagination (20 jobs per page), reusable job cards, loading/error/empty/out-of-range states, and previous/next controls.
- **Frontend responsive refinement:** profile and Resume Lab mobile layouts were completed in `9cef09b`; the authenticated shell now includes a mobile navigation drawer, tablet compact rail, and full desktop sidebar in `78030ac`.
- **Documentation/API boundary:** the backend Jobs API contract remains the three routes confirmed in live OpenAPI on 10 December 2026. The 12 December frontend work consumes those existing routes; it adds no backend endpoint or database migration.

### Current milestone and remaining work

- **Phase 2.4.1 — Job catalogue and responsive application shell:** complete, frontend-validated, committed, and pushed (`78030ac`).
- **Profile/Resume Lab responsive refinement:** complete, frontend-validated, committed, and pushed (`9cef09b`).
- **Next milestone — Phase 2.4.2: Catalogue filters.** Add entry-level classification and ATS-provider filters, reset behavior, and pagination reset/persistence behavior. The backend already supports both filter query parameters; the frontend controls are not implemented yet.
- **Phase 2.4.3 — Job dossier:** implement the frontend detail experience using the existing `GET /api/v1/jobs/{job_id}` endpoint. The catalogue's View Details link is present; the complete dossier UI remains future work.
- **Phase 2.4.4 — Integration and regression:** verify filters, pagination, job detail, manual ingestion, error states, and responsive behavior together.
- **Phase 2.2.5 external verification:** live external ATS smoke testing remains pending; the recorded deterministic E2E tests use mocked ATS responses.
- Remaining geographic work includes GeoNames alternate-name import, authoritative ISO 3166-2 crosswalk verification, and broader location-string resolution/ambiguity handling.
- Bulk discovery orchestration, worker deployment, outbox dispatch, matching/scoring, resume tailoring, and approval-gated application workflows remain separate future work.

> **Important status rule:** manual ATS URL ingestion and the first frontend shared-catalogue experience are implemented. The frontend currently requests catalogue pages using `page` and `page_size`; classification/provider filter controls are the next milestone. The backend detail endpoint exists, but the complete frontend dossier remains planned. Live external ATS smoke testing, bulk discovery workers, and application automation are not claimed as complete.

## Phase numbering and roadmap

The current Phase 2 numbering is consolidated as follows. Earlier working notes split the connector, normalizer, and geographic foundations across separate headings; those completed capabilities are grouped under Phase 2.1 here so that the active manual-ingestion sequence has one consistent numbering scheme.

| Milestone | Scope                                                                                                                                  | Status                   |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------- | ------------------------ |
| **2.1**   | ATS connector and discovery foundation: data model, provider adapters, normalizer/classifier, and geographic reference-data foundation | Complete                 |
| **2.2.1** | ATS URL resolver and ingestion request/response schemas                                                                                | Complete                 |
| **2.2.2** | Targeted retrieval for Greenhouse, Lever, and Ashby                                                                                    | Complete                 |
| **2.2.3** | Job ingestion service and transactional persistence                                                                                    | Complete                 |
| **2.2.4** | Authenticated Jobs API                                                                                                                 | Implemented and verified |
| **2.2.5** | End-to-end integration and regression testing                                                                                          | Complete                 |
| **2.4.1** | Frontend shared job catalogue and responsive application shell                                                                         | Complete and validated   |

GeoNames dataset and importer details are a supporting workstream within the Phase 2.1 foundation. Historical commit messages and older notes may contain earlier subsection labels; the table above is the current roadmap numbering.

## Implemented Capabilities

### Phase 1 — Candidate and resume foundation

- Multi-tenant relational foundation using UUID primary keys and user/profile relationships.
- JWT authentication with an HttpOnly `jobsprint_token` cookie and Bearer-token support for API clients.
- Candidate profile sections for identity, eligibility, education, skills, projects, and certifications.
- PDF resume text extraction with PyMuPDF and DOCX extraction with `python-docx`.
- Versioned Master Resume storage, including original-file metadata, SHA-256 checksums, extracted text, and structured extraction payloads.
- Explicit confirmation/verification handling for sensitive or uncertain fields such as graduation status and work authorization.
- Local storage abstraction and provider-agnostic LLM abstraction with deterministic fallback behavior.
- Dark-mode Next.js App Router dashboard foundation, onboarding, profile editor, and Resume Lab.

### Phase 2.1 — ATS connector and discovery foundation

#### Job data model and database foundation

The job domain includes `JobSource`, `Job`, `JobSourcePosting`, `JobSkill`, and `DiscoveryRun`. Later additive migrations provide source API region, requisition IDs, normalized posting snapshots, content-hash versioning, geographic places/aliases/regions, posting locations, remote eligibility, candidate location preferences, source-execution leases, and a transactional-outbox table.

The current migration head is recorded as `0007`. The existence of lease/outbox tables does not mean a worker, dispatcher, or discovery scheduler is operational.

#### ATS connector adapters

The provider connector layer uses `BaseConnector`, `RawJobPosting`, and `ConnectorSourceConfig`.

- **Greenhouse:** public job-board discovery, individual posting retrieval, and board metadata retrieval.
- **Lever:** public postings API support for global and EU regions, pagination, compensation parsing, and individual posting retrieval.
- **Ashby:** public job-board retrieval and exact canonical posting URL lookup. Ashby records may have `external_job_id = None`; the model permits this and canonical URL is the alternative posting identity.

The adapters are service-layer components. Their presence alone does not make bulk discovery HTTP endpoints or automated discovery orchestration available. The separate manual-ingestion HTTP flow and its first frontend catalogue integration are described in Phases 2.2 and 2.4.1. Connector tests mock HTTP responses.

#### Normalization and entry-level classification

`JobNormalizer` converts `RawJobPosting` records into a provider-independent `NormalizedJob`. It handles title normalization, URL normalization, location text normalization, employment/workplace mapping, description fields, publication timestamps, salary validation, a deterministic `dedupe_key`, and a deep-copied raw payload.

`EntryLevelClassifier` is a deterministic, explainable transformation that returns a classification (`likely_entry_level`, `not_entry_level`, `unknown`, or `needs_review`), confidence, reason, and matched signals. It evaluates title and description evidence and distinguishes conflicting or ambiguous experience requirements from clear signals.

Both components are designed as transformations without database writes or external network requests. The `dedupe_key` is an input for candidate matching, not a unique database identity.

#### GeoNames reference-data foundation

The GeoNames subsystem provides strict manifest validation, SHA-256/byte-size verification, safe path checks, streaming UTF-8 TSV/ZIP readers, parsers for countries/Admin1/populated places, Unicode-aware geographic-name normalization, and persistence importers.

The current imported reference snapshot is:

| Dataset                |             Imported rows |
| ---------------------- | ------------------------: |
| `countryInfo.txt`      |             252 countries |
| `admin1CodesASCII.txt` | 3,865 Admin1 subdivisions |
| `cities500.zip`        |  226,697 populated places |
| **Total**              |               **230,814** |

The populated-place source snapshot contained 237,728 records; 226,697 were eligible for the current city/locality model and 11,031 were deferred. The imported city/locality parent resolution recorded 356 country parents and 226,341 Admin1 parents. The imported city population total was 4,387,922,025. These values describe the pinned snapshot, not a claim that every GeoNames feature has been imported.

No verified ISO 3166-2 crosswalk has been applied. Admin1 `subdivision_code` remains `NULL`; raw GeoNames Admin1 codes are not treated as ISO 3166-2 values.

The read-only Admin2 audit covered 47,751 candidate records. Its parent gates were verified and identity-collision checks reported no existing identity match; the special `CD.06.00` case remains explicit. This audit did **not** insert district rows. Automatic Admin2 insertion and city re-parenting remain blocked pending country-specific hierarchy authorization.

GeoNames importers call `flush()` but do not commit or roll back; the caller owns the encompassing transaction. Admin2 import is intentionally restricted to report-only audit behavior at this checkpoint.

### Phase 2.2 — Manual ATS URL ingestion

This milestone is specifically for supported ATS posting URLs. It is not generic career-site scraping, JSON-LD extraction, or OpenGraph-based HTML extraction.

#### 2.2.1 — URL resolver and request/response schemas (complete)

`backend/app/services/job_url_resolver.py` resolves allowlisted HTTPS job URLs for Greenhouse, Lever, and Ashby. It validates hosts, ports, credentials, path structure, IDs/tokens, and query bounds; separates user-submitted ATS hosts from outbound API hosts; removes recognized tracking parameters from canonical identity; and preserves relevant unknown parameters. It also records whether a supported URL uses an application path.

`backend/app/schemas/job.py` defines `JobIngestRequest`, `JobSummary`, `JobSourcePostingSummary`, `JobSourceSummary`, and `JobIngestResponse`. These are DTO/schema definitions; they do not register an HTTP route or perform ingestion themselves.

Verification: `backend/tests/test_job_url_resolver.py` — 59 passed.

#### 2.2.2 — Targeted ATS connector retrieval (complete)

- Greenhouse supports direct retrieval by resolved job ID and board metadata retrieval.
- Lever supports individual posting retrieval through the correct global or EU API host.
- Ashby performs a single public-board lookup and matches the requested canonical posting URL exactly. Unknown identity-bearing query parameters are not guessed away. Ashby `external_job_id` remains `None`.
- Targeted retrieval requests disable redirects; existing board-discovery methods retain their established redirect behavior.

Verification: the focused command covering Ashby, Greenhouse, Lever, and URL resolver tests completed with **133 passed**. The full backend suite completed with **526 passed and 3 warnings** at that checkpoint.

Recent pushed repository checkpoints (from the current `main` history):

- `8826bab` — `docs: record Phase 2.2.5 verification and roadmap status`.
- `494e36e` — `feat(frontend): integrate ATS job ingestion and upgrade Next.js`.
- `9cef09b` — `fix: improve mobile profile and resume layouts`.
- `78030ac` — `feat: add paginated job catalogue and responsive navigation` (current `origin/main` head).

#### 2.2.3 — Job ingestion service and transactional persistence (complete)

`backend/app/services/job_ingestion_service.py` orchestrates URL resolution, targeted ATS retrieval, company/source resolution, normalization, entry-level classification, and atomic persistence to the existing job/source/posting/location/remote-eligibility models. Network calls occur outside the database write transaction, and posting identity uses the database uniqueness constraints on source plus external ID (when present) and source plus canonical URL. Cross-source merging based only on `dedupe_key` is out of scope.

Verification: 20/20 focused ingestion-service tests passed; 546/546 backend suite passed at the Phase 2.2.3 checkpoint.

#### 2.2.4 — Authenticated Jobs API (implemented and verified)

`backend/app/api/v1/jobs.py` implements and `backend/app/api/v1/router.py` registers three authenticated endpoints under `/api/v1/jobs`:

- `POST /api/v1/jobs/manual` — delegates to `JobIngestionService.ingest()`, returning `201 Created` on new ingestion, `200 OK` on idempotent match, and safe HTTP error mappings for domain and unexpected failures.
- `GET /api/v1/jobs` — returns paginated persisted jobs (`PaginatedJobsResponse`) with optional `entry_level_classification` and `ats_provider` filters and distinct job counts.
- `GET /api/v1/jobs/{job_id}` — returns a single job and all associated source postings and sources (`JobDetailResponse`), excluding `raw_payload` and `normalized_snapshot`.

Verification (10 December 2026):

- Automated API tests: 20 passed, 0 failed, 2 warnings. The manual-ingestion endpoint tests use a stub ingestion service.
- Full backend regression: 566 passed, 0 failed, 3 warnings.
- Docker: the backend image was rebuilt and the backend container started successfully.
- Runtime OpenAPI: `POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` were confirmed in the running application's `/api/v1/openapi.json`.
- At that checkpoint, real external ATS end-to-end verification through the live HTTP endpoint to the database had not yet been performed; see Phase 2.2.5 below.

#### 2.2.5 — End-to-end integration and regression (complete)

- Deterministic end-to-end tests use `httpx.MockTransport` to supply ATS responses. They do not contact a real external ATS.
- `JobIngestionService` retries a recognized source-identity or posting-identity uniqueness race a bounded number of times, using a new database session for each attempt. If the conflict persists, it raises `PostingIdentityConflictError`, which the Jobs API maps to `409 Conflict`.
- PostgreSQL concurrency and bounded-retry tests passed.
- Full backend regression: 575 passed, 0 failed, 3 warnings (11 December 2026 recorded result).

Not yet performed: live external ATS smoke testing. Bulk discovery and background worker orchestration are not implemented. The first frontend catalogue integration is complete under Phase 2.4.1; catalogue filters, the full dossier UI, and application automation remain future work.

### Phase 2.4.1 — Frontend job catalogue and responsive application shell

Committed and pushed in `78030ac` (12 December 2026), following the profile/resume responsive refinement in `9cef09b`.

- The existing `/jobs` manual ATS ingestion workflow remains available, including URL validation, optional fallback company name, created-versus-duplicate result handling, and the original posting link.
- The same page loads the shared persisted job catalogue through the existing `listJobs()` helper. It requests page 1 with a page size of 20 and uses backend pagination metadata for Previous/Next navigation; it does not download the full catalogue for client-side pagination.
- Reusable `frontend/src/components/jobs/JobCard.tsx` displays job title, company, location when available, entry-level classification, a description preview when available, and a link to `/jobs/{id}`. It does not invent ATS provider data absent from the list response.
- Catalogue states include initial loading, request errors with retry, an empty catalogue, an out-of-range page, and paginated results. Request sequence protection prevents stale page responses from replacing newer results.
- The authenticated application shell uses a mobile slide-out navigation drawer below 768px, a compact navigation rail from 768px through 1023px, and the full sidebar from 1024px upward. The mobile drawer supports backdrop close, Escape close, focus management, and background-scroll locking.
- Profile and Resume Lab mobile layout refinements are in `9cef09b`.
- Frontend validation on 12 December 2026: `npm run lint`, `npm run typecheck`, and `npm run build` passed. User-reported local frontend/backend recreation and app testing produced no errors. The build emitted the non-failing React 18 deprecation warning under Next.js 16.5.1; React 19 migration is separate technical debt.

**Not included in Phase 2.4.1:** classification/provider filter controls (Phase 2.4.2), the complete job dossier UI (Phase 2.4.3), bulk ATS discovery, worker/scheduler deployment, or automatic application submission.

## Technology Stack

| Layer                         | Technology                                                                                                           |
| ----------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Frontend                      | Next.js App Router, React, TypeScript, Tailwind CSS                                                                  |
| Backend API                   | FastAPI, Pydantic v2                                                                                                 |
| ORM / migrations              | SQLAlchemy 2.0, Alembic                                                                                              |
| Primary database              | PostgreSQL 16                                                                                                        |
| Test database                 | SQLite for standard backend tests; PostgreSQL (`jobsprint_test`) for concurrency and bounded-retry integration tests |
| Cache / broker infrastructure | Redis 7                                                                                                              |
| HTTP connectors               | `httpx`                                                                                                              |
| Resume extraction             | PyMuPDF, `python-docx`                                                                                               |
| Async task dependency         | Celery is installed; a dedicated worker service is not shown in the inspected Compose configuration                  |
| Container orchestration       | Docker Compose                                                                                                       |

## Repository Layout (key paths)

```text
JobSprint/
├── README.md
├── docs/
│   ├── API_SPEC.md
│   └── ARCHITECTURE.md
├── docker-compose.yml
├── backend/
│   ├── alembic/versions/       # migrations 0001 through 0007
│   ├── app/
│   │   ├── api/v1/             # auth, profile/resume, and jobs routes
│   │   ├── core/               # settings, security, database session
│   │   ├── models/             # user, profile, resume, job, geographic models
│   │   └── services/
│   │       ├── connectors/     # Greenhouse, Lever, Ashby ATS adapters
│   │       ├── geonames/       # manifest, readers, parsers, normalization, importers/audits
│   │       ├── job_normalizer.py
│   │       ├── job_url_resolver.py
│   │       └── entry_level_classifier.py
│   └── tests/
└── frontend/
    └── src/app/
```

## Quick Start (Docker Compose)

Create the environment file:

PowerShell:

```powershell
Copy-Item .env.example .env
```

macOS/Linux:

```bash
cp .env.example .env
```

Start the services:

```bash
docker compose up --build -d
```

Apply migrations and inspect the current revision:

```bash
docker compose exec backend alembic upgrade head
docker compose exec backend alembic current
```

The recorded migration head for this documentation snapshot is `0007`.

Run the backend test suite:

```bash
docker compose exec backend pytest -v
```

Access the services:

- Frontend: <http://localhost:3000>
- Backend health: <http://localhost:8000/health>
- FastAPI OpenAPI: <http://localhost:8000/api/v1/docs>

Do not commit `.env`, credentials, local test databases, or raw GeoNames data files.

## GeoNames Dataset Snapshot

Raw files are stored locally under `backend/data/geonames/`, mounted into the backend container at `/app/data/geonames/` through the existing `./backend:/app` bind mount. The root `.gitignore` ignores the raw dataset files and re-includes `manifest.json`.

Snapshot ID: `geonames-reference-2026-12-07`

Manifest: `backend/data/geonames/manifest.json`

Source files: `countryInfo.txt`, `admin1CodesASCII.txt`, `cities500.zip`

| File                   |      Bytes | SHA-256                                                            |
| ---------------------- | ---------: | ------------------------------------------------------------------ |
| `countryInfo.txt`      |     32,112 | `79f8f59ea01cbb40438bf1856dd6c2ff201f03f8fc72d0530b2646aaf603ef04` |
| `admin1CodesASCII.txt` |    151,571 | `2e4867f5397acb056ea26377601b57af37cb4c81399770225018e9e439e91ad3` |
| `cities500.zip`        | 13,952,501 | `16f8d6af2fc976d7a3f0de3deeb0864d2d26c0a3cfe7ab4349d1230c32981965` |

Verify the manifest and source files inside the backend container:

```bash
docker compose exec backend python -c "from app.services.geonames.manifest import load_manifest, verify_manifest_files; m=load_manifest(); v=verify_manifest_files(m, required_filenames=['countryInfo.txt','admin1CodesASCII.txt','cities500.zip']); print(m.snapshot_id, list(v))"
```

The import sequence is countries, Admin1 subdivisions, then populated places so parent records exist before dependent rows are written. Callers own the database transaction; importer functions flush but do not commit or roll back.

### GeoNames attribution

This product includes GeoNames geographical data made available under the Creative Commons Attribution 4.0 License (CC BY 4.0): <https://creativecommons.org/licenses/by/4.0/>. GeoNames data is provided as-is without warranty. Source: <https://www.geonames.org/>.

## Development and Verification Commands

```bash
# Migration state
docker compose exec backend alembic current

# Check ORM/migration drift
docker compose exec backend alembic check

# Full backend tests
docker compose exec backend pytest -q

# Focused ATS connector and URL resolver tests
docker compose exec backend pytest tests/test_ashby_connector.py tests/test_greenhouse_connector.py tests/test_lever_connector.py tests/test_job_url_resolver.py -v

# GeoNames-specific tests
docker compose exec backend pytest tests/services/geonames/ -q

# Git whitespace checks
git diff --check
git diff --cached --check
```

## Roadmap After This Snapshot

- **2.2.5 (complete):** deterministic end-to-end tests with `httpx.MockTransport`, PostgreSQL concurrency and bounded-retry tests, and a 575-test full backend regression. Live external ATS smoke testing remains pending.
- **2.4.1 (complete):** frontend manual-ingestion integration, shared job catalogue, backend-driven pagination, reusable job cards, and responsive application navigation. Frontend lint, typecheck, and production build passed on 12 December 2026.
- **2.4.2 (next):** add entry-level classification and ATS-provider filters; reset pagination when filters change; preserve active filters while navigating catalogue pages. No backend endpoint change is expected because the existing `GET /jobs` API already supports these query parameters.
- **2.4.3:** implement the complete `/jobs/{id}` dossier UI using the existing detail endpoint.
- **2.4.4:** integration and regression across filters, pagination, dossier, manual ingestion, API failures, and responsive layouts.
- Complete GeoNames alternate-name ingestion and authoritative ISO 3166-2 crosswalk verification.
- Design any further Admin2/district import only where country-specific hierarchy semantics and identity gates are verified; keep automatic insertion disabled until explicitly authorized.
- Implement global location tokenization/resolution, ambiguity and confidence handling, and production posting-location integration.
- Design bulk discovery orchestration, scheduler/worker deployment, and outbox dispatch before describing them as active.
- Continue with downstream matching, resume tailoring, human-approved application automation, tracking, notifications, and analytics.

The roadmap is not a statement that these items are already implemented.
