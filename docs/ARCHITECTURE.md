# JobSprint System Architecture

**Architecture snapshot:** 20 December 2026

**Recorded database migration head:** `0007`

**Imported geographic reference rows:** 230,814 (252 countries + 3,865 Admin1 subdivisions + 226,697 populated places)

**Latest pushed application commit:** `34a3a88` (`feat(discovery): add distributed source lease lifecycle`); the user confirmed a successful push from `main` to `origin/main` (`4bebbdc..34a3a88`). The commit contains Phase 2.5.4 backend implementation and tests. At the post-push check before this documentation refresh, the only reported working-tree change was the local machine-specific `frontend/next.config.mjs` `allowedDevOrigins` edit; it remains outside the commit.

**Backend verification (20 December 2026):** full backend regression passed with **823 passed, 0 failed, 18 warnings** (801.84s). The focused Phase 2.5.3–2.5.4 suite passed with **165 passed, 0 failed, 17 warnings** (373.46s), including PostgreSQL lease/fencing integration tests. PostgreSQL-gated tests were enabled against the isolated `jobsprint_test` database. Discovery connector responses are mocked in automated tests; this is not broad live-provider certification. The last evidenced live OpenAPI check for Jobs routes was 10 December 2026; Phase 2.5.1–2.5.4 did not add routes.

**Frontend verification (15 December 2026):** `npm run lint`, `npm run typecheck`, and `npm run build` passed after authentication-resilience work. Browser verification covered filters, catalogue/dossier flows, responsive layouts, pagination with 25 synthetic PostgreSQL records, and session recovery after an API outage. A non-failing Next.js 16.5.1 warning notes that React 18 support is deprecated and React 19 is required before Next.js 17.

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

ATS manual ingestion path (service layer and FastAPI routes complete; verified by API tests, live OpenAPI inspection, deterministic end-to-end tests with mocked ATS transport, and PostgreSQL concurrency tests; one user-run live manual-ingestion smoke test succeeded, but this is not broad provider certification):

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

In-process board discovery and fenced execution path (Phase 2.5.1–2.5.4; explicitly invoked, not scheduled):

```text
Active JobSource registry
        |
        v
BoardDiscoveryService captures immutable source snapshot
        |
        v
SourceExecutionLeaseService.acquire()
        |
        +--> already leased / inactive / missing: skip without a run
        |
        v
Create per-source DiscoveryRun
        |
        +--> start SourceLeaseHeartbeat renewal thread
        |
        v
Provider connector.fetch_postings()
        |
        v
RawJobPosting records
        |
        v
JobIngestionService per-posting persistence
        +--> validate LeaseGrant and fence each attempt/retry
        |
        v
Stop + join heartbeat
        |
        +--> validate grant and finalize run + source health atomically
        |
        +--> terminal/cleanup failure: run-only fallback (no source-health write)
        |
        v
Release exact lease grant when heartbeat termination is confirmed
```

The source registry is synchronized through a CLI, not an HTTP endpoint. The current board-discovery and lease-coordination services are invoked in-process; Docker Compose still has no dedicated discovery worker or scheduler.

Docker Compose defines PostgreSQL, Redis, backend, and frontend services. Celery is present as a backend dependency, but the inspected Compose configuration does not define a dedicated Celery worker service. Phases 2.5.3–2.5.4 provide on-demand board discovery with source-execution lease/heartbeat coordination, but Redis/Celery presence and database outbox tables do not establish recurring background discovery or an outbox dispatcher. As of this snapshot, no dedicated discovery worker/scheduler is running in Compose.

## 2. Current Phase 2 Numbering

The canonical roadmap retains Phase 2.3 and its original sub-phase breakdown. Earlier working notes temporarily used “2.3” for job normalization/classification; the later consolidated sequence grouped those discovery-foundation capabilities under 2.1 and formally used 2.3 for Frontend Job Discovery Integration. The six 2.3.x steps were initially proposed; when the initial frontend integration was closed, the catalogue/dossier/filter/regression work was refined into the dedicated Phase 2.4 plan. The mapping below preserves the original labels and records where the functionality was actually delivered.

| Milestone | Scope                                                                                                             | Status                                                                        |
| --------- | ----------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| **2.1**   | ATS connector and discovery foundation: schema, adapters, normalization/classification, geographic reference data | Complete                                                                      |
| **2.2.1** | ATS URL resolver and request/response schemas                                                                     | Complete                                                                      |
| **2.2.2** | Targeted retrieval for Greenhouse, Lever, and Ashby                                                               | Complete                                                                      |
| **2.2.3** | Ingestion service and transactional persistence                                                                   | Complete                                                                      |
| **2.2.4** | Authenticated Jobs API                                                                                            | Implemented and verified                                                      |
| **2.2.5** | End-to-end integration and regression                                                                             | Complete                                                                      |
| **2.3**   | Frontend Job Discovery Integration (initial architecture/API integration and manual submission)                   | Complete; `494e36e`                                                           |
| **2.3.1** | Frontend architecture and API integration foundation                                                              | Complete; `494e36e`                                                           |
| **2.3.2** | Manual ATS URL submission and ingestion feedback                                                                  | Complete; `494e36e`                                                           |
| **2.3.3** | Persisted job catalogue and pagination                                                                            | Re-scoped and complete in 2.4.1                                               |
| **2.3.4** | Job detail view and source information                                                                            | Re-scoped and complete in 2.4.3                                               |
| **2.3.5** | Search, filters, and loading/empty/error states                                                                   | Filters/states complete in 2.4.1–2.4.2; free-text search deferred             |
| **2.3.6** | Frontend/backend integration regression                                                                           | Expanded regression complete in 2.4.4                                         |
| **2.4.1** | Shared catalogue and responsive application shell                                                                 | Complete; `78030ac`                                                           |
| **2.4.2** | Classification/provider filters and filter-aware pagination                                                       | Complete; `39bedf8`                                                           |
| **2.4.3** | Frontend job dossier                                                                                              | Complete; `d205f6a`                                                           |
| **2.4.4** | Catalogue/dossier integration and regression                                                                      | Complete; browser-verified 15 December 2026                                   |
| **2.5**   | Automated Job Discovery & Ingestion                                                                               | **In progress** — in-process capability delivered; runtime automation pending |
| **2.5.1** | ATS board-fetch and ingestion primitives                                                                          | Complete                                                                      |
| **2.5.2** | Manifest-driven source registry and synchronization CLI                                                           | Complete                                                                      |
| **2.5.3** | In-process board discovery, per-posting persistence, and `DiscoveryRun` telemetry                                 | Complete; `895c119`                                                           |
| **2.5.4** | Distributed source leases, grant fencing, and heartbeat lifecycle                                                 | Complete; `34a3a88`                                                           |
| **2.6**   | Candidate-job matching and relevance ranking                                                                      | Planned                                                                       |
| **2.7**   | Job alerts and notifications                                                                                      | Planned                                                                       |
| **Later** | Human-approved application automation                                                                             | Planned                                                                       |

**Sub-phase interpretation:** 2.3.1–2.3.2 represent the initial Phase 2.3 implementation pushed in `494e36e`. The original proposed 2.3.3–2.3.6 work was moved into Phase 2.4 and delivered there. These rows are traceability mappings, not duplicate implementation claims. “Search” in the original 2.3.5 label does not mean free-text search shipped: the current Jobs API has no search parameter, so free-text search remains deferred.

## 3. Service Boundaries

### Frontend — `frontend/`

- Next.js App Router, React, TypeScript, and Tailwind CSS.
- Public login/onboarding surfaces are separated from authenticated application routes.
- Dashboard, profile, and Resume Lab surfaces form the established application foundation.
- Profile and Resume Lab responsive refinements are complete (`9cef09b`).
- The initial frontend/API integration and manual ATS submission experience were delivered in Phase 2.3 (`494e36e`). The expanded catalogue/dossier experience is complete under Phase 2.4.
- `/jobs` preserves manual ATS ingestion and renders the shared paginated catalogue, using the existing `listJobs()` helper and backend pagination metadata. Classification/provider filters, combined filtering, reset behavior, and filter-aware pagination are complete.
- `JobCard` renders title, company, optional location, entry-level classification, optional description preview, and a `/jobs/{id}` link. The dossier is implemented and consumes the existing detail endpoint.
- Authentication resilience in `AuthProvider` distinguishes checking/authenticated/unauthenticated/unavailable session states, preserves the token during transient API failures, and exposes a retry panel; pushed in `19fd2a2`.
- Responsive shell breakpoints: mobile drawer below 768px, compact tablet rail from 768px to 1023px, and full sidebar at 1024px and above.

### Frontend integration — Phase 2.3 and Phase 2.4

#### Phase 2.3 — Frontend Job Discovery Integration (initial milestone)

The initial frontend integration was formally completed and pushed in `494e36e` (`feat(frontend): integrate ATS job ingestion and upgrade Next.js`). It established the initial frontend architecture/API integration and the manual supported-ATS URL submission workflow with ingestion feedback. The original proposed 2.3.1–2.3.6 decomposition is preserved in Section 2. Its initial 2.3.1–2.3.2 scope shipped with this milestone; catalogue, dossier, filters, and broader integration regression were re-scoped into Phase 2.4.

#### Phase 2.4.1 — Shared catalogue and responsive application shell

Completed and pushed in `78030ac`.

- `frontend/src/app/(app)/jobs/page.tsx` retains the manual ATS ingestion form and renders the shared persisted catalogue.
- Initial retrieval uses `listJobs({ page: 1, page_size: 20 })`; page changes use backend pagination metadata rather than client-side slicing.
- `frontend/src/components/jobs/JobCard.tsx` displays safe summary fields and links to `/jobs/{id}`.
- Loading, retryable error, empty-catalogue, out-of-range-page, and result states are represented. Request sequence protection prevents stale requests from overwriting newer page selections.
- Successful ingestion, including an idempotent duplicate result, refreshes page 1.
- The responsive shell uses a mobile drawer below 768px, a compact rail at 768–1023px, and a full sidebar at 1024px and above.

#### Phase 2.4.2 — Classification/provider filters

Completed and pushed in `39bedf8`.

- Uses existing `entry_level_classification` and `ats_provider` parameters on `GET /api/v1/jobs`.
- Supports classification-only, provider-only, and combined filtering.
- Filter changes reset the page to 1; page navigation retains active filters; reset and zero-result states were exercised.
- No backend route, schema, or migration change was required. Free-text search remains deferred because the API does not expose a search parameter.

#### Phase 2.4.3 — Job dossier

Completed and pushed in `d205f6a`.

- `/jobs/[id]` uses `GET /api/v1/jobs/{job_id}` and displays the job plus associated source postings.
- Loading, API error, malformed UUID, and valid-but-missing job states are handled.
- `description_text` is rendered as plain text; untrusted `description_html` is not injected. External URLs are validated and rendered with safe new-tab attributes.
- Catalogue-to-dossier navigation and browser Back behavior were verified.

#### Phase 2.4.4 — Integration and regression

Completed and browser-verified on 15 December 2026.

- Manual ingestion and duplicate idempotency/refresh; filters retained after duplicate refresh; classification/provider and combined filters; reset/no-match; dossier navigation and invalid/missing IDs.
- Responsive viewports checked at 390×844, 768×1024, and 1366×768.
- Browser pagination tested against an isolated PostgreSQL database with 25 synthetic jobs: 20 on page 1 and 5 on page 2.
- The disposable pagination database was separate from `jobsprint_db`; cleanup of that disposable database was not yet confirmed in the recorded checkpoint.

#### Authentication resilience — `19fd2a2`

The frontend API client now exposes typed `ApiError` failures (`http` versus `network`). `AuthProvider` distinguishes `checking`, `authenticated`, `unauthenticated`, and `unavailable` states. Only a confirmed HTTP 401 from `/auth/me` for the token still in storage clears the local token. Network errors, 403, and 5xx failures preserve the token and display `SessionUnavailablePanel` with a Retry action. Explicit user-initiated logout clears local state immediately and performs a best-effort server logout request.

Runtime test: backend stopped → frontend refreshed → unavailable panel shown and token retained; backend restarted → Retry clicked → session restored without page refresh or another login. `npm run lint`, `npm run typecheck`, `npm run build`, and focused auth tests passed. This is frontend session handling; it did not add an API route or migration.

### Backend API — `backend/app/api/`

- FastAPI with Pydantic v2 request/response validation.
- SQLAlchemy 2.0 ORM and Alembic migrations.
- Versioned routes are mounted under `/api/v1`; the health route is registered at `/health`.
- Database sessions use `app.core.database.SessionLocal`; request dependencies yield and close sessions.
- The earlier live OpenAPI inspection, dated **7 December 2026** (historical), listed authentication and profile/resume routes only. Phase 2.2.4 adds `backend/app/api/v1/jobs.py` (`POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, `GET /api/v1/jobs/{job_id}`) and registers it in `backend/app/api/v1/router.py`. These three routes were confirmed in the running application's `/api/v1/openapi.json` on **10 December 2026**. Phase 2.5.1–2.5.4 add connector/CLI/service-layer capabilities only; there is no public board-discovery route. One user-run live manual-ingestion smoke test succeeded; broad provider certification and scheduled polling remain pending.

### Storage — `StorageService`

- Local development storage is mounted at `/app/storage` through the `resume_storage` Docker volume.
- Resume files are user-scoped and SHA-256 deduplicated according to the storage-service design.
- A storage abstraction separates domain services from the backing store.

### AI / extraction — `LLMProvider` and `ResumeParser`

- LLM integration is provider-abstracted and configured through environment settings.
- Structured extraction uses schema validation and deterministic fallback behavior.
- Candidate-sensitive values remain unconfirmed until reviewed by the candidate.

### Source registry — `backend/app/services/source_registry.py` (Phase 2.5.2)

- Validates a manifest of known ATS board configurations and synchronizes them to `JobSource` records.
- Canonical source identity is `(ats_provider, api_region, board_identifier)`; provider-specific region rules are enforced.
- `backend/app/cli/sync_sources.py` exposes `python -m app.cli.sync_sources` with manifest selection and `--dry-run` support.
- Synchronization is idempotent, rejects duplicate/invalid entries, preserves operational health fields, and does not deactivate sources merely because they are omitted from a manifest.
- `backend/data/sources/manifest.example.json` is illustrative; it is not a production-ready company registry.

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

The connector methods are service-layer capabilities, not HTTP endpoints. Board-level `fetch_postings()` is consumed by `BoardDiscoveryService` in Phase 2.5.3; the connector alone does not own source selection, run telemetry, or persistence.

### ATS URL resolver — `backend/app/services/job_url_resolver.py`

`resolve_job_url()` accepts supported ATS posting URLs for Greenhouse, Lever, and Ashby and returns a `ResolvedJobUrl` with provider, board token, region, available external ID/path identifier, original and normalized submitted URLs, canonical posting URL, apply-path flag, API endpoint, and stripped tracking parameters.

The resolver uses explicit user-submitted hostname allowlists, separate from outbound API hosts. It requires HTTPS, rejects credentials and disallowed/malformed ports, validates path/identity structure, bounds URL/query lengths, and preserves non-tracking and unknown query parameters unless provider-specific canonical rules exclude them. It is a resolver for supported ATS URLs, not a general-purpose career-page scraper or JSON-LD/OpenGraph parser.

### In-process board discovery and source execution — `backend/app/services/board_discovery_service.py` (Phases 2.5.3–2.5.4)

`BoardDiscoveryService` coordinates registered ATS boards and enforces source-execution ownership without holding a database session open during network I/O:

- Reads active `JobSource` entries with a nonblank board identifier and required provider/company configuration; URL-only/manual sources are excluded.
- Copies primitive source configuration into an immutable snapshot, then closes the selection session before acquiring a lease or contacting an ATS.
- Uses one batch identifier per invocation. For each source it acquires a `SourceExecutionLease` before creating/committing the `DiscoveryRun`; already-leased, inactive, and missing sources are represented as skipped outcomes without creating a run.
- Compares the acquired grant's provider, region, board identifier, and company name against the original snapshot before any connector fetch. Identity drift prevents the fetch.
- Starts `SourceLeaseHeartbeat`, which renews the grant on a dedicated thread. A lock-protected admission/stop gate coordinates renewal and posting admission; database work, network I/O, waits, and joins are outside the gate lock.
- Calls the provider connector's `fetch_postings()` method and delegates each returned posting to `JobIngestionService` for normalization, classification, and transactional persistence.
- Each posting is persisted in its own transaction/session. The discovery path passes the `LeaseGrant` into `JobIngestionService`, which validates ownership/fencing on each persistence attempt, including retry attempts. Manual ATS URL ingestion remains independent of leases.
- Terminal outcomes (lease lost, validation failure, source deactivation, source-configuration drift, or heartbeat failure) stop further posting admissions; they are not treated as ordinary per-posting errors.
- The heartbeat is stopped and joined before normal finalization and release. When safe, fenced finalization validates the grant and updates `DiscoveryRun` plus `JobSource` health in one transaction.
- Terminal and finalization failures use a separate run-only fallback guarded by `DiscoveryRun.id` and `status == "running"`. That path does not load/update `JobSource` health and cannot overwrite another run. A fallback failure is surfaced explicitly.
- If the heartbeat thread remains alive after the bounded join, the service does not claim clean shutdown and does not release the lease. It reports cleanup failure and attempts the run-only fallback.
- Result accounting distinguishes completed/partial/failed/skipped source outcomes and reports cleanup errors separately from the primary source error. Lease tokens are not included in logs, errors, results, or execution metadata.
- Existing `closed_at` values are preserved. The service does not infer closure from absence and does not implement missing-posting detection or automatic reopening.

`SourceExecutionLeaseService` (`backend/app/services/source_execution_lease_service.py`) implements database-time lease acquisition, conditional renewal, two-savepoint grant validation, expiry/takeover fencing through monotonically increasing `fencing_version`, and source-first conditional release. The existing lease table from migration `0005` is reused; Phase 2.5.4 added no ORM model or Alembic migration.

The service remains an explicitly invoked in-process capability. No recurring scheduler, dedicated discovery worker/deployment, production runtime composition root, transactional-outbox dispatcher, or public discovery HTTP endpoint is operational. Phase 2.5.4 did not add an HTTP route or migration.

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
- `SourceExecutionLease` — existing lease table, now actively used by the Phase 2.5.4 discovery execution path for acquisition, renewal, grant validation/fencing, and conditional release.
- `TransactionalOutbox` — database foundation only; no producer/dispatcher lifecycle or operational consumer is implemented.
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

**Phase 2.5.3 discovery transaction boundaries:** source selection/configuration snapshotting is completed and its session is closed before any ATS network request. A `DiscoveryRun` row is committed before the corresponding board fetch. Each discovered posting is then written through a separate `JobIngestionService` transaction/session, isolating failures between postings.

**Phase 2.5.4 lease/fencing boundaries:** `SourceExecutionLeaseService.acquire()` serializes source ownership transitions by locking the `JobSource` row before the lease row. Renewal conditionally updates only the lease row using database time and the exact grant identity/fencing version. `validate_grant()` uses the two-savepoint protocol to retain the source-row lock in the caller's posting/finalization transaction while checking lease identity and expiry; normal validation does not retain a lease-row lock that would block heartbeat renewal. Discovery persistence validates the grant before writes on every attempt. Finalization validates first and commits the run and source-health changes together. Lease/heartbeat/validation/terminal failures use a separate guarded update of only the running `DiscoveryRun`, without touching source health. Release locks the source before conditionally clearing the exact lease grant. The heartbeat must be terminated before normal release; if it remains alive after the bounded join, release is withheld. This is service-layer coordination for an explicitly invoked in-process discovery run, not a deployed scheduler/worker runtime.

Phase 2.5.4 reuses the existing `SourceExecutionLease` table and adds no migration. The `TransactionalOutbox` table remains unused by an operational dispatcher.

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

The data model separates a job-level record from source-specific posting evidence. Manual ingestion and Phase 2.5.3 board discovery both reuse conservative source/posting identity and persistence rules:

- Match an existing posting using source plus external ID when the ID exists, and source plus resolver-provided canonical URL.
- If those identity paths resolve to different existing posting records, fail safely; do not merge them.
- Use the database unique constraints as the final defense against concurrent duplicate writes.
- Retry a recognized source- or posting-identity uniqueness race a bounded number of times (Section 4); if it persists, fail with `PostingIdentityConflictError`.
- Preserve first-seen time and refresh last-seen/verification time on a repeated observation.
- For board discovery, use the registered `JobSource` identity rather than creating or reactivating sources from connector payloads; validate the source's complete identity against the immutable snapshot and acquired lease grant before fetch and finalization.
- Fence each discovery posting-persistence attempt and source-health mutation with the exact `LeaseGrant` (worker, secret token, and monotonically increasing fencing version); never expose the token in diagnostics.
- Do not update source health after terminal lease/heartbeat/validation failures or when heartbeat shutdown cannot be confirmed; use the guarded run-only fallback instead.
- Persist each discovered posting independently, and preserve an existing `closed_at` timestamp. Discovery in this milestone does not determine whether a posting missing from the latest board response is closed.
- Keep normalized snapshots and raw provider payloads separate.
- Do not merge distinct `Job` rows solely because their `dedupe_key` matches. Cross-source matching is a later, separately specified feature.
- Do not treat `is_prospect` talent-pool entries as actionable job openings without an explicit policy.

Physical location and remote eligibility remain distinct:

- `JobSourcePostingLocation` stores physical work-location text and optional geographic resolution. Unresolved/ambiguous states must remain explicit.
- `JobSourcePostingRemoteEligibility` stores remote mode (`onsite_only`, `hybrid`, `fully_remote`, or `unknown`) separately from scope (`none`, `worldwide`, `country_list`, `region_list`, or `unknown`).
- A generic `Remote` label is not proof of worldwide eligibility.
- A company headquarters address is not automatically a job location or remote-eligibility boundary.

**Ingestion behavior:** create unresolved posting-location records from available raw location text and conservative remote-eligibility defaults. No live location-resolution pipeline is claimed yet.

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

Phase 2.2.5 verification (historical checkpoint, 11 December 2026):

| Verification                                   | Result                                      |
| ---------------------------------------------- | ------------------------------------------- |
| Full backend regression                        | 575 passed, 0 failed, 3 warnings            |
| PostgreSQL concurrency and bounded-retry tests | Passed                                      |
| Deterministic end-to-end tests                 | Use `httpx.MockTransport` for ATS responses |
| Live external ATS smoke test                   | Pending at that checkpoint                  |

After that checkpoint, one user-run live manual-ingestion smoke test against a supported ATS posting succeeded, including duplicate/idempotent handling. This is one controlled observation, not broad provider-wide certification; rate limits, recurring polling, and provider-wide reliability remain unverified.

### Latest verification — 20 December 2026

| Check                                                                                                                                 | Result                                                                                   |
| ------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| Full backend suite with `JOBSPRINT_TEST_DATABASE_URL` set to isolated `jobsprint_test`                                                | **823 passed, 0 failed, 18 warnings** (801.84s); process exit code `0`                   |
| Focused Phase 2.5.3–2.5.4 suite (lease service, ingestion, board discovery, heartbeat, lifecycle, and PostgreSQL integration modules) | **165 passed, 0 failed, 17 warnings** (373.46s); process exit code `0`                   |
| PostgreSQL expired-lease takeover/stale-owner fencing regression                                                                      | **1 passed** (1.36s); stale-owner fencing check passed                                   |
| `npm run lint`                                                                                                                        | Passed on 15 December 2026; not rerun for the backend-only Phase 2.5.4 commit            |
| `npm run typecheck`                                                                                                                   | Passed on 15 December 2026; not rerun for the backend-only Phase 2.5.4 commit            |
| `npm run build`                                                                                                                       | Passed on 15 December 2026; not rerun for the backend-only Phase 2.5.4 commit            |
| Authentication outage/recovery browser check                                                                                          | Passed on 15 December 2026; token preserved during outage and Retry restored the session |
| Catalogue pagination / filters / dossier / responsive checks                                                                          | Browser-verified on 15 December 2026 as recorded under Phase 2.4.4                       |
| Migration head                                                                                                                        | Recorded as `0007`; Phase 2.5.4 reused the existing lease table and added no migration   |
| Live Jobs OpenAPI                                                                                                                     | Last evidenced on 10 December 2026; Phase 2.5.1–2.5.4 added no HTTP route                |
| Backend milestone commit                                                                                                              | `34a3a88` pushed to `origin/main`                                                        |

Warnings did not fail the backend tests. They include pytest-asyncio configuration, Starlette/Passlib deprecations, an invalid escape-sequence warning in the GeoNames manifest module, and unregistered `pg` markers. The earlier Next.js 16.5.1 / React 18 deprecation warning remains non-failing frontend technical debt.

## 10. Current Implementation Checkpoints

| Commit    | Change                                                            | State                                          |
| --------- | ----------------------------------------------------------------- | ---------------------------------------------- |
| `494e36e` | `feat(frontend): integrate ATS job ingestion and upgrade Next.js` | Pushed; initial Phase 2.3 frontend integration |
| `9cef09b` | `fix: improve mobile profile and resume layouts`                  | Pushed                                         |
| `78030ac` | `feat: add paginated job catalogue and responsive navigation`     | Pushed; Phase 2.4.1                            |
| `39bedf8` | `feat: add job catalogue filters`                                 | Pushed; Phase 2.4.2                            |
| `d205f6a` | `feat(frontend): add job dossier detail page`                     | Pushed; Phase 2.4.3                            |
| `19fd2a2` | `fix(auth): preserve sessions during API outages`                 | Pushed; authentication resilience              |
| `895c119` | `feat(discovery): add in-process ATS board discovery`             | Pushed; Phase 2.5.3                            |
| `34a3a88` | `feat(discovery): add distributed source lease lifecycle`         | Pushed; Phase 2.5.4                            |

The user-confirmed push output advanced `main` on `origin` from `4bebbdc` to `34a3a88`. The post-push `git status --short` showed only the machine-specific `frontend/next.config.mjs` `allowedDevOrigins` edit; it was not staged or included in `34a3a88`.

## 11. Next Architectural Steps

1. **Phase 2.5 — Scheduled runtime:** connect the completed and lease-coordinated in-process `BoardDiscoveryService` to a scheduler and dedicated worker; define cadence, concurrency, deployment, process supervision, and operational observability. No recurring poller or dedicated worker is running today.
2. **Phase 2.5 — Transactional outbox:** implement the outbox producer/dispatcher/delivery lifecycle, retry policy, idempotent consumers, and failure recovery. The table exists, but no dispatcher is operational.
3. **Phase 2.5 — Posting availability lifecycle:** specify multi-observation and provider-health rules before setting `closed_at`. A single missing result or source outage must not close a posting. Distinguish confirmed closed, temporarily unavailable, stale/unverified, and currently observed states. `closed_at IS NULL` is not a verified-open status.
4. **Phase 2.5 — Live provider verification:** repeat board-fetch and end-to-end discovery checks against each provider under controlled conditions, including rate limits, transient failures, empty-board responses, and partial posting failures. Current automated discovery tests use mocked connector responses and do not constitute broad live-provider certification.
5. **Phase 2.5 — First-discovery scope:** initially poll a curated registry of known company boards. Discovering entirely new companies and locating their ATS boards automatically is a separate later capability.
6. **Geographic completion:** import GeoNames alternate names with provenance; validate an authoritative ISO 3166-2 crosswalk; keep Admin2 import and automatic city re-parenting disabled until hierarchy/identity gates are approved; implement deterministic posting-location resolution and ambiguity/confidence handling; integrate remote mode and geographic scope into live ATS ingestion.
7. **Phase 2.6:** candidate-job matching and explainable relevance ranking, after reliable automated ingestion is established.
8. **Phase 2.7:** job alerts and notifications with user-controlled preferences, deduplication, and delivery lifecycle.
9. **Later:** resume tailoring, application tracking, and human-approved application automation. No automatic application submission is implemented.

## 12. GeoNames Attribution

This product includes GeoNames geographical data made available under the Creative Commons Attribution 4.0 License (CC BY 4.0): <https://creativecommons.org/licenses/by/4.0/>. GeoNames data is provided as-is without warranty. Source: <https://www.geonames.org/>.
