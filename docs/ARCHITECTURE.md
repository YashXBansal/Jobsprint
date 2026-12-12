# JobSprint System Architecture

**Architecture snapshot:** 12 December 2026

**Recorded database migration head:** `0007`

**Imported geographic reference rows:** 230,814 (252 countries + 3,865 Admin1 subdivisions + 226,697 populated places)

**Latest pushed application commit:** `78030ac` (Phase 2.4.1 job catalogue and responsive navigation)

**Backend verification:** the latest recorded full backend regression (11 December 2026) passed with 575 passed, 0 failed, and 3 warnings; PostgreSQL concurrency and bounded-retry tests passed. Deterministic E2E tests use `httpx.MockTransport` and do not contact a real external ATS. Live external ATS smoke testing remains pending. The last evidenced live OpenAPI check for Jobs routes was 10 December 2026.

**Frontend verification (12 December 2026):** `npm run lint`, `npm run typecheck`, and `npm run build` passed after Phase 2.4.1. The production build generated 15 static pages and compiled the dynamic routes. A non-failing Next.js 16.5.1 warning notes that React 18 support is deprecated and React 19 is required before Next.js 17.

This document separates implemented components, database foundations, service-layer capabilities, runtime-verified HTTP routes, and planned workflows. It does not treat schema presence or DTO definitions as proof of an operational service/API.

## 1. System Overview

JobSprint is a candidate and job-discovery platform. Its architecture prioritizes deterministic processing, source provenance, zero-fabrication guardrails, conservative identity handling, and explicit human approval for consequential application actions.

```text
Candidate / Browser
        |
        v
Next.js App Router Frontend
        +--> Authenticated shell (mobile drawer / tablet rail / desktop sidebar)
        +--> /jobs manual ATS ingestion + shared paginated catalogue
        |
        | /api/v1/*
        v
FastAPI Backend
   |                         |
   |                         +--> LLMProvider / deterministic extraction fallback
   +----------------------------> StorageService (resume files and versions)
   +----------------------------> SQLAlchemy services and models
                                      |
                                      +--> PostgreSQL (primary database)
                                      +--> Redis (cache/broker infrastructure)

ATS manual ingestion path (service layer and FastAPI routes complete; verified by API tests, live OpenAPI inspection, deterministic end-to-end tests with mocked ATS transport, and PostgreSQL concurrency tests; live external ATS smoke testing pending):

Submitted supported ATS URL
        |
        v
Job URL Resolver (implemented)
        |
        v
Targeted ATS Connector (implemented)
        |
        v
RawJobPosting
        |
        v
JobNormalizer + EntryLevelClassifier (implemented)
        |
        v
Job Ingestion Service + transactional persistence (Phase 2.2.3; complete)
        |
        v
JobSource / Job / JobSourcePosting / posting location / remote eligibility
```

Docker Compose defines PostgreSQL, Redis, backend, and frontend services. Celery is present as a backend dependency, but the inspected Compose configuration does not define a dedicated Celery worker service. Redis/Celery presence and database lease/outbox tables do not establish that background discovery, an outbox dispatcher, or scheduled ingestion is operational.

## 2. Current Phase 2 Numbering

The current Phase 2 roadmap uses one consistent sequence:

| Milestone | Scope                                                                                                                                     | Status                   |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------- | ------------------------ |
| **2.1**   | ATS connector and discovery foundation: schema, provider adapters, normalization/classification, and geographic reference-data foundation | Complete                 |
| **2.2.1** | ATS URL resolver and request/response schemas                                                                                             | Complete                 |
| **2.2.2** | Targeted retrieval for Greenhouse, Lever, and Ashby                                                                                       | Complete                 |
| **2.2.3** | Job ingestion service and transactional persistence                                                                                       | Complete                 |
| **2.2.4** | Authenticated Jobs API                                                                                                                    | Implemented and verified |
| **2.2.5** | End-to-end integration and regression                                                                                                     | Complete                 |

Older working notes split the foundation across separate labels for schema, connectors, normalization, and GeoNames. This architecture consolidates those completed capabilities under Phase 2.1. The 2.2.1–2.2.5 numbering is the active manual ATS URL-ingestion sequence.

## 3. Service Boundaries

### Frontend — `frontend/`

- Next.js App Router, React, TypeScript, and Tailwind CSS.
- Public login/onboarding surfaces are separated from authenticated application routes.
- Dashboard, profile, and Resume Lab surfaces form the established application foundation.
- Profile and Resume Lab responsive refinements are complete (`9cef09b`).
- The authenticated application shell and first Job Discovery catalogue experience are implemented (`78030ac`).
- `/jobs` preserves manual ATS ingestion and adds the shared paginated catalogue, using the existing `listJobs()` helper and backend pagination metadata. Classification/provider filter controls are the next milestone (Phase 2.4.2).
- `JobCard` renders title, company, optional location, entry-level classification, optional description preview, and a `/jobs/{id}` link. The complete dossier UI remains Phase 2.4.3.
- Responsive shell breakpoints: mobile drawer below 768px, compact tablet rail from 768px to 1023px, and full sidebar at 1024px and above.

### Frontend catalogue and responsive shell — Phase 2.4.1

The frontend consumes the existing authenticated Jobs API; Phase 2.4.1 did not add HTTP routes, database tables, migrations, or dependencies.

- `frontend/src/app/(app)/jobs/page.tsx` retains the manual ATS ingestion form and result presentation, then renders the shared catalogue below it.
- Initial catalogue retrieval uses `listJobs({ page: 1, page_size: 20 })`. Page changes call the same helper with backend pagination parameters. The UI uses the response's `items`, `total`, `page`, `page_size`, and `has_next` values rather than paginating a locally downloaded full dataset.
- A monotonically increasing request sequence prevents stale catalogue responses from overwriting a newer page selection. Loading, retryable error, empty-catalogue, out-of-range-page, and result states are represented in the UI.
- Successful ingestion, including an idempotent duplicate result, triggers a refresh of catalogue page 1.
- `frontend/src/components/jobs/JobCard.tsx` handles blank/null location and description values and does not infer ATS provider information that is not present in `JobSummary`.
- The backend already accepts `entry_level_classification` and `ats_provider` on `GET /jobs`, but the Phase 2.4.1 frontend does not yet expose those controls. Phase 2.4.2 adds them without requiring a new endpoint.
- The catalogue's details link targets `/jobs/{id}`. The backend detail endpoint exists; the full dossier UI is Phase 2.4.3.

The responsive application shell is controlled by `frontend/src/app/(app)/layout.tsx`, `Sidebar.tsx`, and `TopNav.tsx`. It uses a mobile drawer below 768px, a compact rail at 768–1023px, and a full sidebar at 1024px and above. The drawer handles backdrop close, Escape close, focus restoration/trapping, and background-scroll locking.

### Backend API — `backend/app/api/`

- FastAPI with Pydantic v2 request/response validation.
- SQLAlchemy 2.0 ORM and Alembic migrations.
- Versioned routes are mounted under `/api/v1`; the health route is registered at `/health`.
- Database sessions use `app.core.database.SessionLocal`; request dependencies yield and close sessions.
- The earlier live OpenAPI inspection, dated **7 December 2026** (historical), listed authentication and profile/resume routes only. Phase 2.2.4 adds `backend/app/api/v1/jobs.py` (`POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, `GET /api/v1/jobs/{job_id}`) and registers it in `backend/app/api/v1/router.py`. These three routes were confirmed in the running application's `/api/v1/openapi.json` on **10 December 2026**; live external ATS smoke testing remains pending.

### Storage — `StorageService`

- Local development storage is mounted at `/app/storage` through the `resume_storage` Docker volume.
- Resume files are user-scoped and SHA-256 deduplicated according to the storage-service design.
- A storage abstraction separates domain services from the backing store.

### AI / extraction — `LLMProvider` and `ResumeParser`

- LLM integration is provider-abstracted and configured through environment settings.
- Structured extraction uses schema validation and deterministic fallback behavior.
- Candidate-sensitive values remain unconfirmed until reviewed by the candidate.

### ATS connector layer — `backend/app/services/connectors/`

- `BaseConnector` provides shared HTTP request behavior, timeout/retry handling, redirect control, and connector error types.
- `RawJobPosting` is the provider-independent intermediate representation.
- `ConnectorSourceConfig` carries provider, company name, board identifier, and API region.
- Greenhouse, Lever, and Ashby connectors translate provider payloads into `RawJobPosting` records.
- Lever supports global and EU API hosts.
- Ashby may not provide a stable external job ID; `external_job_id` is nullable and canonical posting URL is the alternate identity.
- Board-discovery methods retain their existing redirect behavior. Newly added targeted retrieval methods disable redirects.

#### Targeted retrieval behavior

- **Greenhouse:** individual posting retrieval by resolved job ID and board metadata retrieval.
- **Lever:** individual posting retrieval by resolved posting ID through the global or EU API host.
- **Ashby:** one public-board retrieval followed by exact matching of the requested canonical posting URL; Ashby `external_job_id` remains `None`.

These are service-layer methods, not HTTP endpoints. They do not by themselves orchestrate persistence or expose a user-facing ingestion route.

### ATS URL resolver — `backend/app/services/job_url_resolver.py`

`resolve_job_url()` accepts supported ATS posting URLs for Greenhouse, Lever, and Ashby and returns a `ResolvedJobUrl` with provider, board token, region, available external ID/path identifier, original and normalized submitted URLs, canonical posting URL, apply-path flag, API endpoint, and stripped tracking parameters.

The resolver uses explicit user-submitted hostname allowlists, separate from outbound API hosts. It requires HTTPS, rejects credentials and disallowed/malformed ports, validates path/identity structure, bounds URL/query lengths, and preserves non-tracking and unknown query parameters unless provider-specific canonical rules exclude them. It is a resolver for supported ATS URLs, not a general-purpose career-page scraper or JSON-LD/OpenGraph parser.

### Job normalization and eligibility — `job_normalizer.py`, `entry_level_classifier.py`

- `JobNormalizer` converts a `RawJobPosting` and `ConnectorSourceConfig` into a provider-independent `NormalizedJob`.
- It handles title normalization, canonical URL normalization, source/apply URL separation, location text normalization, employment/workplace mapping, descriptions, timestamps, salary validation, deterministic `dedupe_key`, and copied raw payload.
- `EntryLevelClassifier` evaluates title and description signals and returns classification, confidence, reason, and matched signals.
- These are deterministic transformation layers without database writes or external ATS requests.

**Canonical URL boundary:** the URL resolver's `canonical_posting_url` is the authoritative posting identity for manual ATS ingestion. `JobNormalizer` independently normalizes the connector's `source_url`; its result must not silently overwrite the resolver's canonical URL. This distinction matters, for example, because the resolver applies provider-aware query handling while the generic normalizer uses its own URL rules.

### GeoNames reference-data subsystem — `backend/app/services/geonames/`

- Strict manifest parsing and schema validation.
- SHA-256 and byte-size verification.
- Safe dataset filename/path checks and symlink rejection.
- Strict UTF-8 streaming TSV and ZIP-member reading without extracting archives.
- Country, Admin1, and populated-place parsing and import.
- Unicode-aware canonical geographic-name normalization.
- Read-only Admin2 audit and explicitly gated district-import functions.
- Importer transaction ownership remains with the caller; importers flush but do not commit or roll back.

## 4. Database and Migration Architecture

PostgreSQL is the application database. SQLite is used by the backend test fixture. JSON-bearing ORM models use `JSONType` (PostgreSQL JSONB variant and SQLite JSON) where declared.

### Migration history

| Revision | Purpose                                                                                                                                                                                  |
| -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0001`   | Initial Phase 1 schema: users, candidate profiles, education, skills, projects, certifications, resumes, resume versions, and audit logs.                                                |
| `0002`   | Adds project dates and certification details.                                                                                                                                            |
| `0003`   | Adds job sources, jobs, source postings, job skills, and discovery runs.                                                                                                                 |
| `0004`   | Adds non-negative constraints for job experience and salary values.                                                                                                                      |
| `0005`   | Adds source API region, requisition/snapshot metadata, leases/outbox, geographic places, posting locations, remote eligibility, regions/memberships, and candidate location preferences. |
| `0006`   | Adds geographic identity keys, curation/provenance and posting-location resolution metadata.                                                                                             |
| `0007`   | Adds geographic population and GeoNames alternate-name provenance/flags with language-aware uniqueness.                                                                                  |

The recorded migration head is `0007`. The Phase 2.2.1 and 2.2.2 work did not add a migration.

### Phase 1 entities

- `User` / `users`
- `CandidateProfile` / `candidate_profiles`
- `Education` / `educations`
- `Skill` / `skills`
- `CandidateSkill` / `candidate_skills`
- `Project` / `projects`
- `Certification` / `certifications`
- `Resume` / `resumes`
- `ResumeVersion` / `resume_versions`
- `AuditLog` / `audit_logs`

The profile is user-scoped. Resume versions preserve original file metadata and structured extraction history.

### Job discovery entities

- `JobSource` — provider/company board source and source lifecycle metadata.
- `Job` — job-level aggregate.
- `JobSourcePosting` — provider-specific posting identity and source data.
- `JobSkill` — extracted skill relationship for a job.
- `DiscoveryRun` — source/batch discovery tracking.
- `SourceExecutionLease` and `TransactionalOutbox` — database foundations; operational worker/dispatcher behavior is not asserted.
- `JobSourcePostingLocation` and `JobSourcePostingRemoteEligibility` — posting-level physical location and remote eligibility structures.

### Source and posting identity rules

`JobSource` is identified by provider, API region, and board identifier when a board identifier exists. For sources without a board identifier, a partial unique index enforces provider/region/careers-URL uniqueness when the careers URL is present.

`JobSourcePosting` has database uniqueness constraints on:

- `(source_id, external_job_id)`
- `(source_id, canonical_url)`

For Ashby, `external_job_id` may be `NULL`, so canonical URL is the usable posting identity. The database constraints are the final guard against duplicate postings.

`Job.dedupe_key` is indexed but **not unique**. It is a soft matching signal, not a source identity key and not authorization to merge jobs. For the current Phase 2.2 manual-ingestion scope, a genuinely new source posting is persisted as its own `Job`; cross-source merging is deferred until a separate matching policy is designed.

`JobSourcePosting` stores `content_hash`, `content_hash_version`, `normalized_snapshot`, and `raw_payload`, as well as first/last-seen, verification, and closure timestamps. The snapshot and raw payload serve different purposes: the normalized snapshot supports stable downstream processing; the raw payload preserves source evidence.

### Database session and transaction conventions

`SessionLocal` is configured with `autocommit=False` and `autoflush=False`. The `get_db()` dependency yields a session and closes it; it does not itself commit a write transaction. A service that owns a write operation must define its commit/rollback boundary explicitly.

The existing GeoNames importers demonstrate caller-owned transactions: the caller uses `with session.begin():`, while importer functions flush and do not commit or roll back.

**Phase 2.2.3 transaction boundary (implemented in `JobIngestionService`):** resolves and fetches from the ATS before opening the database write transaction (`with session.begin():`); then persists the source, job, posting, and related location/remote-eligibility rows atomically. Any failure rolls back the complete write. The HTTP route delegates to `JobIngestionService` without holding a database write transaction open during external ATS network requests.

**Bounded identity-uniqueness retry (Phase 2.2.5):** `JobIngestionService` wraps the atomic write in a bounded retry loop (`MAX_CONCURRENCY_RETRIES = 2`, i.e. up to three attempts). Each attempt uses a new session and its own `with session.begin():` transaction. An attempt is retried only when its `IntegrityError` is recognized as a source-identity uniqueness race (`uq_job_source_provider_region_board`) or a posting-identity uniqueness race (`uq_posting_source_external_id` or `uq_posting_source_canonical_url`). Other integrity errors, other database errors, and domain errors are not retried. If a recognized race persists after the retries, `PostingIdentityConflictError` is raised.

## 5. Geographic Entities and Identity

### Geographic entities

- `GeographicPlace` supports country, subdivision, city, and district tiers, with deterministic `identity_key`, name/normalized name, ISO country code, optional subdivision code, parent, coordinates, GeoNames ID, population, and curation flag.
- `GeographicPlaceAlias` stores alternate names and provenance/language/quality flags. The schema exists; the `alternateNamesV2.zip` import is not complete.
- `GeographicRegion` and `GeographicRegionMembership` represent named regions/metros and member places.
- `JobSourcePostingLocation` supports multiple posting locations, ordinal ordering, raw text, optional place/region reference, and resolution status.
- `JobSourcePostingRemoteEligibility` separates remote mode from geographic scope and allowed-country/region lists.
- `CandidateLocationPreference` stores candidate preferences separately from job location and eligibility.

### Canonical identity and hierarchy rules

| Entity                                                     | Identity key            | Rule                                           |
| ---------------------------------------------------------- | ----------------------- | ---------------------------------------------- |
| Country                                                    | `country:<ISO_ALPHA2>`  | Example: `country:IN`.                         |
| Admin1 without verified ISO crosswalk                      | `geoname:<geonames_id>` | `subdivision_code` remains `NULL`.             |
| Subdivision with independently verified ISO 3166-2 mapping | `iso3166-2:<FULL_CODE>` | Only after authoritative crosswalk validation. |
| GeoNames city/district                                     | `geoname:<geonames_id>` | External GeoNames identity.                    |
| Legacy row with no canonical external identity             | `legacy:place:<uuid>`   | Backfill-only identity.                        |

Country rows have no parent. Admin1 subdivisions point to a country. Imported cities point to an Admin1 subdivision where a valid parent was resolved, otherwise to the country. Districts require verified, country-specific Admin2 hierarchy semantics. Raw GeoNames Admin1 codes are not ISO 3166-2 codes; no automatic FIPS/GeoNames-to-ISO substitution is allowed.

## 6. GeoNames Snapshot and Import Safety

### Imported snapshot

Snapshot ID: `geonames-reference-2026-12-07`

Manifest: `backend/data/geonames/manifest.json`

| Dataset file           |      Bytes | SHA-256                                                            |
| ---------------------- | ---------: | ------------------------------------------------------------------ |
| `countryInfo.txt`      |     32,112 | `79f8f59ea01cbb40438bf1856dd6c2ff201f03f8fc72d0530b2646aaf603ef04` |
| `admin1CodesASCII.txt` |    151,571 | `2e4867f5397acb056ea26377601b57af37cb4c81399770225018e9e439e91ad3` |
| `cities500.zip`        | 13,952,501 | `16f8d6af2fc976d7a3f0de3deeb0864d2d26c0a3cfe7ab4349d1230c32981965` |

Verified imported totals:

| Place type         |        Rows |
| ------------------ | ----------: |
| Country            |         252 |
| Admin1 subdivision |       3,865 |
| City/locality      |     226,697 |
| **Total**          | **230,814** |

The city/locality import produced 356 country-parent rows and 226,341 Admin1-parent rows. It recorded zero invalid city-parent relationships, missing city GeoNames IDs, missing coordinates, or duplicate GeoNames IDs. No ISO 3166-2 codes were assigned to imported Admin1 rows.

### Admin2 audit status

A read-only Admin2 candidate audit covered 47,751 records. Parent verification gates were marked verified and identity-collision checks reported no existing match. `CD.06.00` remains a special-case record in the audit. No district rows were inserted by this audit. Automatic Admin2 insertion is intentionally blocked, and automatic city re-parenting is not authorized. The audit is evidence for review, not an import approval.

### Dataset and importer boundaries

- `manifest.json` pins source URLs, hashes, sizes, and optional ZIP member expectations.
- Readers stream UTF-8 TSV/ZIP data without extracting archives; parsers validate required fields, numeric values, duplicates, and line context.
- `normalize_geographic_name` uses Unicode normalization/case folding and script-aware handling of combining marks and joiners.
- Country, Admin1, and populated-place persistence is performed through caller-owned transactions. Importers call `flush()`; they do not commit/rollback.
- Admin2 remains report-only unless a separately authorized policy is established. Do not describe the read-only audit as a district import.

## 7. Discovery, Deduplication, and Remote Eligibility

The data model separates a job-level record from source-specific posting evidence. For the current manual-ingestion milestone, the operational policy is conservative:

- Match an existing posting using source plus external ID when the ID exists, and source plus resolver-provided canonical URL.
- If those identity paths resolve to different existing posting records, fail safely; do not merge them.
- Use the database unique constraints as the final defense against concurrent duplicate writes.
- Retry a recognized source- or posting-identity uniqueness race a bounded number of times (Section 4); if it persists, fail with `PostingIdentityConflictError`.
- Preserve first-seen time and refresh last-seen/verification time on a repeated observation.
- Keep normalized snapshots and raw provider payloads separate.
- Do not merge distinct `Job` rows solely because their `dedupe_key` matches. Cross-source matching is a later, separately specified feature.
- Do not treat `is_prospect` talent-pool entries as actionable job openings without an explicit policy.

Physical location and remote eligibility remain distinct:

- `JobSourcePostingLocation` stores physical work-location text and optional geographic resolution. Unresolved/ambiguous states must remain explicit.
- `JobSourcePostingRemoteEligibility` stores remote mode (`onsite_only`, `hybrid`, `fully_remote`, or `unknown`) separately from scope (`none`, `worldwide`, `country_list`, `region_list`, or `unknown`).
- A generic `Remote` label is not proof of worldwide eligibility.
- A company headquarters address is not automatically a job location or remote-eligibility boundary.

**Phase 2.2.3 planned behavior:** create unresolved posting-location records from available raw location text and conservative remote-eligibility defaults. No live location-resolution pipeline is claimed yet.

## 8. Zero-Fabrication and Human-Control Invariants

- Never infer work authorization, sponsorship needs, graduation status, or demographic answers.
- Extracted resume facts remain unverified until candidate confirmation.
- Do not classify personal projects or virtual job simulations as full-time corporate employment.
- Eligibility classification must remain explainable and preserve unknown/conflicting evidence.
- Never submit an application without an explicit persisted human-approval record.
- Never infer remote geographic scope from candidate preferences or an unqualified `Remote` string.
- Never silently assign official ISO subdivision codes from unverified source codes.
- Never fabricate a company name from an ATS board token when creating a source.

## 9. Testing and Verification

- Backend tests use the configured SQLite fixture where possible; foreign-key enforcement is enabled for SQLite connections.
- The `db_session` fixture creates tables for a test and drops them after the test. It uses a SQLAlchemy session with `autocommit=False` and `autoflush=False`.
- Connector tests mock HTTP responses and do not require live ATS availability.
- GeoNames tests use controlled fixtures/synthetic datasets and do not require production database writes.

Historical verification for the Phase 2.2.2 URL-resolution/targeted-retrieval checkpoint (superseded by the 10 December 2026 results below):

| Test scope                                     |                 Result |
| ---------------------------------------------- | ---------------------: |
| URL resolver module                            |              59 passed |
| Focused ATS connector + URL resolver selection |             133 passed |
| Full backend suite                             | 526 passed, 3 warnings |
| Recorded migration head                        |                 `0007` |

The full suite completed and printed its final passing summary. Warnings were present but did not fail the run.

Phase 2.2.4 verification (10 December 2026):

| Verification                              | Result                                                                                    |
| ----------------------------------------- | ----------------------------------------------------------------------------------------- |
| Phase 2.2.4 focused Jobs API tests        | 20 passed, 0 failed, 2 warnings                                                           |
| Full backend regression                   | 566 passed, 0 failed, 3 warnings                                                          |
| Docker                                    | Backend image rebuilt and backend container started successfully                          |
| Live OpenAPI route inspection             | `POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` confirmed |
| Real external ATS end-to-end verification | Pending at that checkpoint (see Phase 2.2.5 verification below)                           |

The manual-ingestion endpoint tests use a stub ingestion service. `JobIngestionService` itself passed its Phase 2.2.3 tests and the full backend suite passed, but a complete real ATS-to-HTTP-to-database workflow had not been exercised at that checkpoint; Phase 2.2.5 verification is recorded below.

Phase 2.2.5 verification:

| Verification                                   | Result                                                                      |
| ---------------------------------------------- | --------------------------------------------------------------------------- |
| Full backend regression                        | 575 passed, 0 failed, 3 warnings                                            |
| PostgreSQL concurrency and bounded-retry tests | Passed                                                                      |
| Deterministic end-to-end tests                 | Use `httpx.MockTransport` for ATS responses; no real external ATS contacted |
| Live external ATS smoke test                   | Pending                                                                     |

Deterministic end-to-end tests verify this system's behavior against mocked ATS responses. They do not verify live ATS availability, live response contents, or rate limits; those are covered only by the pending live external ATS smoke test.

### Frontend verification — 12 December 2026

| Check                                                 | Result                                                                |
| ----------------------------------------------------- | --------------------------------------------------------------------- |
| `npm run lint`                                        | Passed                                                                |
| `npm run typecheck` (`next typegen` + `tsc --noEmit`) | Passed                                                                |
| `npm run build`                                       | Passed; 15 static pages generated and dynamic routes compiled         |
| Local frontend/backend recreation and app smoke check | User reported no errors; detailed scenario inventory was not recorded |

The production build emitted a non-failing warning that React 18 support is deprecated in Next.js 16.5.1 and will be removed in Next.js 17. React 19 migration is tracked separately and was not part of Phase 2.4.1.

## 10. Current Implementation Checkpoints

| Commit    | Change                                                            | State                                        |
| --------- | ----------------------------------------------------------------- | -------------------------------------------- |
| `8826bab` | `docs: record Phase 2.2.5 verification and roadmap status`        | Pushed to `origin/main`                      |
| `494e36e` | `feat(frontend): integrate ATS job ingestion and upgrade Next.js` | Pushed to `origin/main`                      |
| `9cef09b` | `fix: improve mobile profile and resume layouts`                  | Pushed to `origin/main`                      |
| `78030ac` | `feat: add paginated job catalogue and responsive navigation`     | Pushed to `origin/main`; current `main` head |

The two latest frontend milestones were validated with `npm run lint`, `npm run typecheck`, and `npm run build` on 12 December 2026.

## 11. Next Architectural Steps

1. **2.4.2 — Catalogue filters (next):** expose the existing `entry_level_classification` and `ats_provider` query parameters in the frontend; reset pagination when filters change and preserve selected filters during page navigation. No new backend endpoint is expected.
2. **2.4.3 — Job dossier:** implement the frontend detail page using the existing `GET /api/v1/jobs/{job_id}` contract, including loading, not-found, and error states and source-posting details.
3. **2.4.4 — Integration and regression:** exercise filtering, pagination, detail navigation, manual ingestion, error handling, and responsive behavior together.
4. **External ATS verification:** perform a controlled live smoke test against a supported external ATS; existing deterministic E2E tests use mocked ATS responses.
5. Complete GeoNames alternate-name ingestion and authoritative ISO 3166-2 crosswalk verification.
6. Keep Admin2 import blocked until country-specific hierarchy mappings and identity gates receive explicit authorization.
7. Implement broader location tokenization/resolution and ambiguity/confidence handling.
8. Design and verify bulk discovery orchestration, worker deployment, and outbox dispatch before describing them as active.
9. Continue downstream matching/scoring, resume tailoring, approval-gated application automation, tracking, notifications, and analytics.

## 12. GeoNames Attribution

This product includes GeoNames geographical data made available under the Creative Commons Attribution 4.0 License (CC BY 4.0): <https://creativecommons.org/licenses/by/4.0/>. GeoNames data is provided as-is without warranty. Source: <https://www.geonames.org/>.
