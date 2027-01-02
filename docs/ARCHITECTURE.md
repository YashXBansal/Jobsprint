# JobSprint System Architecture

**Architecture snapshot:** 2 January 2027

**Repository Alembic revision:** `0009` (used by the isolated WP4 integration database). The user-reported application database `jobsprint_db` remains at revision `0008` and was not migrated.

**Current `main` / `origin/main` baseline:** `66137db` — `test(discovery): verify recurring scheduler lifecycle`. The user-confirmed push output shows both refs at this commit.

**Imported geographic reference rows:** 230,814 (252 countries + 3,865 Admin1 subdivisions + 226,697 populated places)

**Historical Phase 2.5.7.3 merge baseline:** `b665e2b` — PR #1 merged broker-backed worker integration into `main` on 29 December 2026. Earlier milestones remain `adc8537` (2.5.7.1), `b21d3d1` (2.5.7.2), `5617ef2` (2.5.7.3 WP1), and `2032c9c` (2.5.7.3 WP2). Phase 2.5.6 Unit 5 is complete at `518d263`; Phase 2.5.7.3 WP1–WP3 is complete. Phase 2.5.8 WP2/WP3 and WP4 U0–U2 are also complete; current HEAD is `66137db`.

**Historical WP3 CI verification (29 December 2026):** the required GitHub Actions job **Mandatory discovery worker broker integration** succeeded for PR #1 and the post-merge push to `main`. The mandatory integration module contains 11 tests; all passed and the workflow fails if any test is skipped. The job used an Ubuntu Linux runner, PostgreSQL 16 and Redis 7 service containers, the built backend image, and a real Celery prefork worker container. Coverage includes dispatch/consume, duplicate delivery, acknowledgement-loss expiry/reclaim and fencing, reconciliation, redaction, readiness gating, and process/container child lifecycle. PR #1 was merged as `b665e2b`. This is CI verification of broker integration at revision `0008`; it is not evidence of a production deployment, live-provider certification, or exactly-once delivery.

**Phase 2.5.8 WP4 U2 verification (2 January 2027, user-reported):** the real scheduler lifecycle module reported **4 passed, 2 warnings**; the hardened broker integration suite **12 passed, 2 warnings**; U0/U1 fake connector scenarios **47 passed, 2 warnings**; PostgreSQL scheduler/advisory-lock tests **6 passed, 2 warnings**; and the selected unit/in-memory regression group **423 passed, 2 warnings**. These local Linux Docker runs used isolated PostgreSQL `jobsprint_test` at revision `0009`, isolated Redis DB 15, the production scheduler CLI, and a real Linux Celery prefork worker. U2 covers successful execution, persisted schedule finalization/no immediate redispatch, provider pacing/concurrency, and graceful shutdown. It is not a GitHub Actions result or production deployment.

**Earlier user-reported verification (28 December 2026):** 103 WP1 worker tests passed; Dispatch/worker-boundary regression tests (SourceDispatchService, DiscoveryWorkerBoundary, DiscoveryRuntime) reported 96 passed and 7 skipped; WP2 focused CLI tests reported 44 passed and 2 warnings; WP2 Python compilation passed. The general Docker Compose backend regression reported 1,330 passed, 27 skipped, and 28 warnings in 492.63 seconds, but it ran without `JOBSPRINT_TEST_DATABASE_URL`, so PostgreSQL-gated tests were skipped. A dedicated PostgreSQL subset reported 25 passed and 1,332 deselected in 25.34 seconds against `jobsprint_test`. The readiness smoke check returned `READINESS_OK revision=0008`. These are user-reported executions, not tests run by the documentation author. At the 28 December checkpoint, the connector/regression results did not establish broad live-provider certification or broker execution; the separate WP3 Linux CI validation is recorded above. The last evidenced live OpenAPI check for Jobs routes remains 10 December 2026.

**Phase 2.5.8 WP2 due-aware source scheduling validation (31 December 2026, user-reported; not executed by the documentation author):** focused WP2 regression **544 passed, 24 skipped**; full non-integration backend regression **1,402 passed, 5 skipped, 34 deselected**; PostgreSQL-marked regression **34 passed**; schedule overflow regression **54 passed**; migration `0008` → `0009` **successful on an isolated test database**; legacy bootstrap dry-run and apply **successful**; `git diff --check` **passed with only line-ending warnings**. The newly updated WP2 Linux broker integration workflow has **not yet been validated** against its exact latest version; its new pre-`0009` compatibility check is **pending** and is not claimed to have passed. `jobsprint_db` has not been migrated and remains at revision `0008`. Historical WP3 broker CI verification at revision `0008` remains historical evidence only.

**Historical backend verification (20 December 2026, retained):** full backend regression **823 passed, 0 failed, 18 warnings** (801.84s); focused Phase 2.5.3–2.5.4 suite **165 passed, 0 failed, 17 warnings** (373.46s). These are historical figures, not latest Phase 2.5.6 results; details remain in Section 9.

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

In-process board discovery and fenced execution path (Phases 2.5.1–2.5.6; service lifecycle):

```text
Operator CLI (app.cli.discover; SOURCE_UUID or --all; optional --dry-run)
        |
        +--> --dry-run: preview_discovery() SELECT-only eligibility preview
        |
        +--> discover: BoardDiscoveryService
                          |
                          v
                  SourceExecutionLeaseService.acquire()
                          |
                          v
                  DiscoveryRun + heartbeat
                          |
                          v
                  ATS connector.fetch_postings()
                          |
                          v
                  JobIngestionService (fenced persistence)
                          |
                          v
                  fenced run/source-health finalization
```

### Broker-backed dispatch and worker runtime — Phase 2.5.7.3 (WP1–WP3 complete)

```text
Operator (one-shot)
  |
  +--> python -m app.cli.dispatch_sources [--limit N]
  |       |
  |       v
  |     SourceDispatchService.dispatch_batch()
  |       |
  |       v
  |     CeleryDispatchPublisher (redacted argsrepr)
  |       |
  |       v
  |     Redis broker / configured discovery queue
  |
  +--> python -m app.cli.check_worker_readiness
          |
          v
        PostgreSQL connectivity + read-only Alembic compatibility check

Docker Compose discovery-worker service
  |
  +--> readiness gate must exit 0 before Celery starts
  |
  v
Celery parent (broker connection / prefork supervision only)
  |
  v
Linux prefork child (PID-local process context)
  |
  v
execute_claimed_source(source_id, claim_token, dispatch_version)
  |
  v
DiscoveryWorkerBoundary.execute_dispatch()
  |
  v
BoardDiscoveryService / claim consume / lease + fencing / run creation
  |
  v
ATS connector -> JobIngestionService -> fenced persistence/finalization
```

### Recurring scheduler orchestration — Phase 2.5.8 WP3

```text
Docker Compose discovery-scheduler (separate long-lived process)
  |
  +--> check_worker_readiness (PostgreSQL + Alembic compatibility)
  |
  +--> scheduler startup checks (PostgreSQL + schema + broker)
  |
  +--> PostgreSQL session advisory-lock singleton
  |
  +--> recurring provider dispatch cycles
  |      +--> monotonic provider pacing (cold start waits full interval)
  |      +--> PostgreSQL outstanding-work / due-source checks
  |      +--> SourceDispatchService.dispatch_batch(limit=1, provider=...)
  |      +--> durable claim -> CeleryDispatchPublisher -> Redis queue
  |
  +--> recurring bounded reconciliation cycles
         +--> DiscoveryRunReconciliationService page
         +--> cursor retained/advanced across scheduler cycles

Redis queue -> discovery-worker -> Celery prefork task -> fenced discovery lifecycle
```

The scheduler invokes dispatch and reconciliation services directly; it does not shell out to the one-shot `dispatch_sources` or `reconcile_runs` CLIs.

**Ownership and reliability invariants:** PostgreSQL durable claims, claim tokens/versions, execution leases, fencing, and `DiscoveryRun` state are authoritative; Redis is only the delivery transport. The Celery parent does not construct the database engine or domain runtime. Worker children lazily create PID-local context/runtime state. `worker_process_init` performs only an in-memory context reset, and shutdown disposal is best-effort behind `may_dispose_engine()`. The actual worker is exercised in Linux prefork CI; Windows local validation uses the supported serial/solo path for tests that do not require prefork semantics.

The Celery configuration uses JSON serialization, a disabled result backend, early acknowledgement (`task_acks_late=False`), disabled worker-lost rejection/automatic task retry, disabled publish retry, prefetch multiplier `1`, and configured worker concurrency (default `1`). The publisher sends the minimum three task arguments and provides redacted `argsrepr`/safe `kwargsrepr`; task code and logs must never disclose claim tokens or raw request arguments.

**Early-ack limitation:** this is not exactly-once execution and does not promise broker redelivery after a child crash. If an early-acknowledged message is lost before claim consumption, the active claim becomes reclaimable after its database authorization expiry; a later recurring scheduler dispatch cycle (or an explicit one-shot dispatch CLI invocation) can publish a new dispatch version/token. If a claim has been consumed and a run is left running after a crash, lease expiry plus reconciliation is the recovery path; the scheduler invokes bounded reconciliation cycles, while `reconcile_runs` remains a manual one-page CLI. Duplicate messages remain safe through atomic claim consumption and database lease/fencing checks.

**Readiness:** `check_worker_readiness` runs in a short-lived process before the worker parent. It performs bounded PostgreSQL connectivity/revision checks, requires revision `0009` or a compatible descendant whose ancestry includes `0009`, applies a transaction-local statement timeout, never migrates or writes business data, and disposes its own engine before exiting. Revision `0008` and older are rejected.

**Historical integration verification at revision `0008` (29 December 2026):** the required GitHub Actions job **Mandatory discovery worker broker integration** passed for PR #1 and the post-merge push to `main`. Its 11-test module ran with the built backend image, real Redis/PostgreSQL service containers, and an actual prefork worker container. The workflow failed if tests were skipped. PR #1 was merged as `b665e2b`. This is historical WP3 verification at revision `0008`, not validation of the updated WP2 workflow version.

**Operational boundary:** Docker Compose defines separate `discovery-scheduler` and `discovery-worker` services. The scheduler initiates recurring due-aware dispatch and bounded reconciliation; the worker consumes the configured queue. `dispatch_sources` remains a one-shot operator command, and `reconcile_runs` remains a one-page manual command, but neither is the recurring loop. The transactional-outbox table exists, but no producer/dispatcher lifecycle is operational. Phase 2.5.8 WP2/WP3 and WP4 U0–U2 are complete; Phase 2.5 remains in progress because U3–U6 and other operational/domain work remain.

### Dedicated recurring scheduler runtime — Phase 2.5.8 WP3 (complete; `4eeb9d7`)

`backend/app/cli/run_scheduler.py` starts `DiscoverySchedulerRuntime` from `backend/app/services/discovery_scheduler.py`. The process is separate from FastAPI and the Celery worker. `SchedulerAdvisoryLock` in `backend/app/services/scheduler_lock.py` uses a PostgreSQL session advisory lock to enforce singleton ownership.

- **Startup:** bounded checks verify PostgreSQL connectivity, Alembic compatibility (revision `0009` or a compatible descendant), and broker readiness before the scheduler acquires the advisory lock. Startup or lock failure is fail-closed.
- **Dispatch:** recurring provider cycles call the existing `SourceDispatchService` and publisher. Pacing uses process-local monotonic elapsed time; cold start waits one full configured interval; at most one outstanding work item per provider is admitted. PostgreSQL remains authoritative for due-source eligibility, claims, active runs, and leases.
- **Reconciliation:** recurring cycles invoke bounded `DiscoveryRunReconciliationService` pages and retain/advance cursor state across cycles. The standalone `reconcile_runs` CLI remains one bounded page per invocation.
- **Deployment:** Compose defines `discovery-scheduler` separately from `discovery-worker`; run one scheduler instance in normal deployment. The advisory lock is the fail-closed safeguard against accidental competing instances.
- **Non-goals:** this is not Celery Beat, adds no queue, no public route, and does not activate the existing transactional-outbox table. Production-required schedule and per-provider admission settings must be configured explicitly.

### Phase 2.5.8 WP4 U0–U2 — Integration verification (partial WP4 completion)

U0/U1 (`8528a16`) provide the isolated PostgreSQL/Redis harness and deterministic network-free fake connector/barrier scenarios. U2 (`66137db`) adds scheduler lifecycle harness support and four real-process integration tests using the actual scheduler CLI, isolated Redis/PostgreSQL, and a real Linux prefork worker. They verify successful discovery/persistence, terminal run/claim/lease state, next-schedule persistence and no immediate redispatch, provider pacing/no catch-up, one-outstanding-work-item admission under a barrier, bounded startup, graceful shutdown, and no orphan containers/processes. U2 changed tests/harness only; no production application source files were modified. U3 failure/recovery, U4 CI extension, U5 operational configuration closeout, and U6 evidence closeout remain pending.

## 2. Current Phase 2 Numbering

The canonical roadmap retains Phase 2.3 and its original sub-phase breakdown. Earlier working notes temporarily used “2.3” for job normalization/classification; the later consolidated sequence grouped those discovery-foundation capabilities under 2.1 and formally used 2.3 for Frontend Job Discovery Integration. The six 2.3.x steps were initially proposed; when the initial frontend integration was closed, the catalogue/dossier/filter/regression work was refined into the dedicated Phase 2.4 plan. The mapping below preserves the original labels and records where the functionality was actually delivered.

| Milestone           | Scope                                                                                                             | Status                                                                                                                          |
| ------------------- | ----------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| **2.1**             | ATS connector and discovery foundation: schema, adapters, normalization/classification, geographic reference data | Complete                                                                                                                        |
| **2.2.1**           | ATS URL resolver and request/response schemas                                                                     | Complete                                                                                                                        |
| **2.2.2**           | Targeted retrieval for Greenhouse, Lever, and Ashby                                                               | Complete                                                                                                                        |
| **2.2.3**           | Ingestion service and transactional persistence                                                                   | Complete                                                                                                                        |
| **2.2.4**           | Authenticated Jobs API                                                                                            | Implemented and verified                                                                                                        |
| **2.2.5**           | End-to-end integration and regression                                                                             | Complete                                                                                                                        |
| **2.3**             | Frontend Job Discovery Integration (initial architecture/API integration and manual submission)                   | Complete; `494e36e`                                                                                                             |
| **2.3.1**           | Frontend architecture and API integration foundation                                                              | Complete; `494e36e`                                                                                                             |
| **2.3.2**           | Manual ATS URL submission and ingestion feedback                                                                  | Complete; `494e36e`                                                                                                             |
| **2.3.3**           | Persisted job catalogue and pagination                                                                            | Re-scoped and complete in 2.4.1                                                                                                 |
| **2.3.4**           | Job detail view and source information                                                                            | Re-scoped and complete in 2.4.3                                                                                                 |
| **2.3.5**           | Search, filters, and loading/empty/error states                                                                   | Filters/states complete in 2.4.1–2.4.2; free-text search deferred                                                               |
| **2.3.6**           | Frontend/backend integration regression                                                                           | Expanded regression complete in 2.4.4                                                                                           |
| **2.4.1**           | Shared catalogue and responsive application shell                                                                 | Complete; `78030ac`                                                                                                             |
| **2.4.2**           | Classification/provider filters and filter-aware pagination                                                       | Complete; `39bedf8`                                                                                                             |
| **2.4.3**           | Frontend job dossier                                                                                              | Complete; `d205f6a`                                                                                                             |
| **2.4.4**           | Catalogue/dossier integration and regression                                                                      | Complete; browser-verified 15 December 2026                                                                                     |
| **2.5**             | Automated Job Discovery & Ingestion                                                                               | **In progress** — recurring scheduler and successful scheduler-to-worker path verified; failure recovery/CI/domain work pending |
| **2.5.1**           | ATS board-fetch and ingestion primitives                                                                          | Complete                                                                                                                        |
| **2.5.2**           | Manifest-driven source registry and synchronization CLI                                                           | Complete                                                                                                                        |
| **2.5.3**           | In-process board discovery, per-posting persistence, and `DiscoveryRun` telemetry                                 | Complete; `895c119`                                                                                                             |
| **2.5.4**           | Distributed source leases, grant fencing, and heartbeat lifecycle                                                 | Complete; `34a3a88`                                                                                                             |
| **2.5.5**           | Shared runtime composition, read-only discovery preview, and one-shot discovery CLI                               | Complete; `01b3ee9`, `f8ec267`, `e01bfdd`                                                                                       |
| **2.5.6**           | Operational reliability: BaseException-safe cleanup, graceful CLI shutdown, stale-run reconciliation service/CLI  | Complete; Units 1–5, `518d263`                                                                                                  |
| **2.5.7.1**         | Celery-independent process-local worker execution boundary                                                        | Complete; `adc8537`                                                                                                             |
| **2.5.7.2**         | Durable source selection, dispatch claims, and dispatch-aware execution                                           | Complete; `b21d3d1`                                                                                                             |
| **2.5.7.3 WP1**     | Celery app, publisher, discovery task, process context, lifecycle signals, and worker settings                    | Complete; `5617ef2`                                                                                                             |
| **2.5.7.3 WP2**     | One-shot dispatch CLI and read-only worker readiness gate                                                         | Complete; `2032c9c`                                                                                                             |
| **2.5.7.3 WP3**     | Real Redis/Celery/PostgreSQL worker integration and runtime verification                                          | Complete; PR #1 merged as `b665e2b`; required Linux CI passed 29 December 2026                                                  |
| **2.5.8 WP2**       | Due-aware source scheduling, migration `0009`, Retry-After integration, and bounded legacy schedule bootstrap CLI | Complete (`1938b16`); user-reported checks passed; updated WP2 Linux broker workflow validation pending                         |
| **2.5.8 WP3**       | Dedicated scheduler runtime, PostgreSQL advisory-lock singleton, provider pacing and bounded reconciliation       | Complete (`4eeb9d7`)                                                                                                            |
| **2.5.8 WP4 U0/U1** | Isolated integration harness and deterministic fake connector/barrier scenarios                                   | Complete (`8528a16`)                                                                                                            |
| **2.5.8 WP4 U2**    | Real scheduler-to-worker happy path, pacing/concurrency and graceful process lifecycle                            | Complete (`66137db`); user-reported Linux Docker tests passed                                                                   |
| **2.6**             | Candidate-job matching and relevance ranking                                                                      | Planned                                                                                                                         |
| **2.7**             | Job alerts and notifications                                                                                      | Planned                                                                                                                         |
| **Later**           | Human-approved application automation                                                                             | Planned                                                                                                                         |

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
- The earlier live OpenAPI inspection, dated **7 December 2026** (historical), listed authentication and profile/resume routes only. Phase 2.2.4 adds `backend/app/api/v1/jobs.py` (`POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, `GET /api/v1/jobs/{job_id}`) and registers it in `backend/app/api/v1/router.py`. These three routes were confirmed in the running application's `/api/v1/openapi.json` on **10 December 2026**. Phase 2.5.1–2.5.4 and Phase 2.5.8 WP2 add connector/CLI/service-layer capabilities only; Phase 2.5.8 WP3 later added recurring polling through the separate scheduler runtime. There is still no public board-discovery route. One user-run live manual-ingestion smoke test succeeded; broad provider certification remains pending.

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

### In-process board discovery and source execution — `backend/app/services/board_discovery_service.py` (Phases 2.5.3–2.5.6)

`BoardDiscoveryService` coordinates registered ATS boards and enforces source-execution ownership without holding a database session open during network I/O:

- Reads active `JobSource` entries with a nonblank board identifier and required provider/company configuration; URL-only/manual sources are excluded.
- Copies primitive source configuration into an immutable snapshot, then closes the selection session before acquiring a lease or contacting an ATS.
- Uses one batch identifier per invocation. For each source it acquires a `SourceExecutionLease` before creating/committing the `DiscoveryRun`; already-leased, inactive, and missing sources are represented as skipped outcomes without creating a run.
- Compares the acquired grant's provider, region, board identifier, and company name against the original snapshot before any connector fetch. Identity drift prevents the fetch.
- Starts `SourceLeaseHeartbeat`, which renews the grant on a dedicated thread. A lock-protected admission/stop gate coordinates renewal and posting admission; database work, network I/O, waits, and joins are outside the gate lock.
- Calls the provider connector's `fetch_postings()` method and delegates each returned posting to `JobIngestionService` for normalization, classification, and transactional persistence.
- Each posting is persisted in its own transaction/session. The discovery path passes the `LeaseGrant` into `JobIngestionService`, which validates ownership/fencing on each persistence attempt, including retry attempts. Manual ATS URL ingestion remains independent of leases.
- Terminal outcomes (lease lost, validation failure, source deactivation, source-configuration drift, or heartbeat failure) stop further posting admissions; they are not treated as ordinary per-posting errors.
- The heartbeat is stopped and joined before normal finalization and release. When safe, fenced finalization validates the grant and updates `DiscoveryRun`, `JobSource` health, and the recurring schedule (`next_discovery_at`, `schedule_failure_count`) in one database-time transaction. `completed`/`partial` use the provider or global success interval and reset the failure streak; failed outcomes apply bounded exponential retry backoff and increment it.
- Schedule deadline arithmetic uses the database timestamp as its base and caps `next_discovery_at` at the maximum representable timezone-aware UTC datetime, so an accepted extreme delay cannot raise `OverflowError` and interrupt finalization. Valid provider `Retry-After` delta/date guidance is combined with local backoff using `max(...)`; absolute HTTP-date deadlines remain authoritative.
- Terminal and finalization failures use a separate run-only fallback guarded by `DiscoveryRun.id` and `status == "running"`. That path does not update `JobSource` health or schedule without an exact live lease grant and cannot overwrite another run. A fallback failure is surfaced explicitly.
- If the heartbeat thread remains alive after the bounded join, the service does not claim clean shutdown and does not release the lease. It reports cleanup failure and attempts the run-only fallback.
- Result accounting distinguishes completed/partial/failed/skipped source outcomes and reports cleanup errors separately from the primary source error. Lease tokens are not included in logs, errors, results, or execution metadata.
- Existing `closed_at` values are preserved. The service does not infer closure from absence and does not implement missing-posting detection or automatic reopening.
- `preview_discovery()` performs a strictly read-only `JobSource` inspection. It never acquires, inspects, renews, validates, or releases a lease; never creates a `DiscoveryRun`, starts a heartbeat, calls the injected clock or a connector, updates source health, or writes to the database. `eligible=true` only means the source is currently active with complete board configuration; it does not establish lease availability or guarantee success.
- A `BaseException` escaping after acquisition/release boundaries is handled by an idempotent cleanup boundary that preserves and re-raises the original exception. Cleanup closes posting admission, stops and boundedly joins the heartbeat, terminalizes a still-running run through the guarded run-only update, and releases the exact grant only when heartbeat termination is confirmed.
- Every propagating `BaseException` receives a machine-readable `DiscoveryCleanupDisposition` (`state`: `safe_to_dispose`, `disposal_blocked`, or `unknown`) attached as `discovery_cleanup_disposition` and retained as `last_cleanup_disposition`. The service-wide heartbeat registry is authoritative for liveness and fails closed (`True`) on operational inspection errors; shutdown signals and other BaseExceptions are not swallowed. Cleanup issues are fixed sanitized tokens, never exception text or lease secrets.

`SourceExecutionLeaseService` (`backend/app/services/source_execution_lease_service.py`) implements database-time lease acquisition, conditional renewal, two-savepoint grant validation, expiry/takeover fencing through monotonically increasing `fencing_version`, and source-first conditional release. Acquisition locks the `JobSource` row before the lease row; new ownership starts at fencing version `1`, and expired/released lease takeovers increment the version. Renewal updates only when same source/worker/token/fencing generation is still unexpired. Validation checks ownership and expiry without retaining a lease-row lock that would block renewal. Release locks the source first and conditionally clears ownership for the exact grant while retaining fencing. The existing lease table from migration `0005` is reused; no new migration was added through Phase 2.5.6.

Phase 2.5.7.3 WP3 adds the broker-backed Celery execution path and the Docker Compose `discovery-worker` service; the required Linux PostgreSQL/Redis prefork integration job passed at revision `0008` on 29 December 2026 and is retained as historical verification. Phase 2.5.8 WP2 adds due-aware source scheduling on top of this lifecycle and migration `0009`, without introducing a scheduler or new queue. The earlier `BoardDiscoveryService` lifecycle remains reusable in-process and through the worker boundary. At the time of the WP2 design, the scheduler was not yet present; Phase 2.5.8 WP3 later added the recurring scheduler process. There is no Celery Beat schedule, no operational transactional-outbox producer/dispatcher, and no public discovery HTTP endpoint. WP3 and WP2 added no public HTTP route; WP2 added migration `0009`.

### Discovery runtime composition — `backend/app/services/discovery_runtime.py` (Phase 2.5.5)

- `build_discovery_runtime()` constructs one `SourceExecutionLeaseService` and passes that exact instance to both `JobIngestionService` and `BoardDiscoveryService`, preserving shared ownership/fencing semantics.
- Importing the module performs no database I/O and does not create an engine; when no `session_factory` is supplied, `SessionLocal` is resolved lazily inside the builder.
- The composition helper itself contains no scheduler, worker, CLI, or API wiring. Recurring scheduling is supplied by the separate Phase 2.5.8 WP3 runtime.

### Discovery CLI and graceful shutdown — `backend/app/cli/discover.py` (Phases 2.5.5–2.5.6)

- The operator CLI accepts exactly one scope (`SOURCE_UUID` or `--all`) and optional `--dry-run`. Argument parsing and validation occur before database/runtime imports; `--help` and usage errors never initialize the engine or process signal state.
- `--dry-run` calls only the read-only preview path and never acquires/inspects a lease, creates a run, starts a heartbeat, invokes a connector, updates source health, or writes to the database.
- After validation, SIGINT/SIGTERM handlers are installed all-or-nothing on the main thread. Installation failure restores any recorded prior handlers and prevents runtime/database loading. Handlers perform no database work, cleanup, logging, or engine disposal; they only record and raise `GracefulShutdown`, a `BaseException` carrying the signal number. Repeated signals during cleanup, disposal, or restoration are ignored.
- The first shutdown signal is deferred while runtime/database dependencies import and the engine reference is handed to the CLI, then raised into the normal service cleanup path. Handler restoration enters the one-way handling state before detaching saved handlers so a signal during restoration cannot interrupt restoration or replace the original exception.
- Exit codes: `0` success/empty/successful dry-run; `1` failed result, cleanup/finalization error, unexpected runtime error, or engine-disposal failure; `2` argument/usage error; `3` partial without failure/cleanup error; `4` single `AlreadyLeased` skip or non-empty batch all skipped; `5` missing/not-discoverable source or single inactive/not-found skip; `130` SIGINT/KeyboardInterrupt; `143` SIGTERM.
- The shared SQLAlchemy engine is disposed at most once and only when both the cleanup disposition and a fresh `has_live_heartbeats()` result confirm no service-owned heartbeat may still be running. Normal completion also requires that confirmation. A live heartbeat, unknown/unconfirmed liveness, or a liveness-check `Exception` skips disposal and prints a sanitized warning. An in-flight primary `BaseException` (including `SystemExit`/custom BaseException) is propagated unchanged and is not replaced by a later liveness or disposal failure.

### Stale DiscoveryRun reconciliation — service and CLI (Phase 2.5.6 Units 3–4)

`DiscoveryRunReconciliationService` (`backend/app/services/discovery_run_reconciliation_service.py`) and `backend/app/cli/reconcile_runs.py` provide a manual one-shot path that can mark eligible stale running records as failed:

- **Eligibility:** only `status == "running"` with strict `started_at < stale_before` (timezone-aware UTC cutoff), optional source filter, deterministic `(started_at, id)` ordering, and a page limit of 1–500 (default 100). Run age is candidate selection only and never establishes abandonment.
- **Locking and transactions:** each candidate is processed in its own transaction with lock order `JobSource` -> `SourceExecutionLease` -> `DiscoveryRun`. PostgreSQL sessions apply local statement and lock timeouts. The candidate query uses a separate read-only session/transaction.
- **Fail-closed decisions:** missing lease row, invalid/partial lease shape, malformed or missing run fencing metadata, run fencing generation ahead of the lease, matching active lease, or database timeout all defer the run. Active matching leases are not treated as dead executions. A run whose fencing generation is behind the lease is superseded and may be reconciled even if a successor currently holds an active lease; matching expired/released leases are eligible; legacy runs without a version are reconciled only when no active lease exists.
- **Mutation:** eligible rows receive a guarded update requiring the same run id/source id and `status == "running"`, setting `status='failed'`, `finished_at` from database time, `error_message='ReconciledStaleRun'`, and sanitized `execution_metadata` markers (`interrupted`, `reconciled`, `reconciliation_reason`, `reconciled_at`). In the same transaction, when the run fencing generation matches an expired/released lease generation, reconciliation also increments `JobSource.schedule_failure_count` and sets `next_discovery_at` from retry backoff using database time, capped at the maximum representable timezone-aware UTC datetime. Already-terminal or changed rows are skipped; repeat invocation does not re-reconcile the same run.
- **Boundary:** reconciliation never releases a lease and never updates `JobSource` health fields. Its only source-field mutation is the guarded schedule update for a matching expired/released lease generation. A stale worker cannot overwrite a successor because lease/fencing checks gate all execution and persistence paths.
- **CLI:** exactly one scope (`SOURCE_UUID` or `--all`), mandatory timezone-aware ISO-8601 `--stale-before` normalized to UTC, optional `--limit` 1–500 (default 100), and paired `--cursor-started-at`/`--cursor-run-id`. The CLI prints per-item disposition/reason lines, a summary with candidate/reconciled/deferred/skipped/failed counts, and `next_cursor` when present. It processes at most one page and never automatically paginates; the next page is a separate manual invocation using the emitted cursor. Exit codes are `0` no failed/deferred, `1` failed candidate/unexpected error/disposal failure, `2` usage error, `3` deferred without failures, `130` KeyboardInterrupt.
- **Known limitation:** a live heartbeat thread can continue renewing a lease even when the main execution thread is stuck. That lease remains active, so reconciliation defers the matching run and must not reclaim it. There is no automatic recovery for live-but-stuck executions. Reconciliation is operator-triggered and state-changing, not a scheduler, automatic retry loop, or posting-closure policy.

### Broker-backed worker integration — Phase 2.5.7.3 WP3 (complete)

The merged implementation adds a complete broker-to-worker path without changing the public FastAPI route contract:

- **Celery application:** `backend/app/worker/celery_app.py` creates the application, routes the discovery task to the configured queue, uses JSON serialization, disables result storage, uses early acknowledgement, disables task/publish retry, and sets prefetch multiplier `1` with configured concurrency (default `1`).
- **Publisher:** `backend/app/worker/dispatch_publisher.py` implements the existing `DispatchPublisher` contract, makes a single publish attempt, classifies accepted/definite/ambiguous outcomes, and sets redacted Celery argument representations. The claim token travels only in the message payload needed by the database consume operation; it is not a log/result/metadata field.
- **Task and child context:** `discovery_tasks.py` validates the three-field dispatch payload, obtains the PID-local process context, and calls `DiscoveryWorkerBoundary.execute_dispatch()`. `process_context.py` lazily composes a `SourceDispatchService` and boundary inside the worker child; engine disposal is allowed only when `may_dispose_engine()` approves.
- **Signals:** `signals.py` registers lifecycle receivers at app initialization. The production `worker_process_init` receiver only resets in-memory state; child-side context/runtime creation remains lazy. Shutdown disposal is best-effort and never a correctness requirement.
- **Readiness CLI:** `app.cli.check_worker_readiness` performs a bounded, read-only PostgreSQL connectivity/Alembic gate. It accepts `0009` or a compatible descendant whose ancestry includes `0009`, rejects `0008` and older, does not run migrations, and exits before the worker parent starts if readiness fails.
- **Dispatch CLI:** `app.cli.dispatch_sources` performs one bounded dispatch batch per invocation. Under WP2 it claims only due sources. It does not loop or schedule future runs.
- **Compose:** `docker-compose.yml` defines `discovery-worker`; the service waits for healthy PostgreSQL/Redis dependencies and executes the readiness gate before `celery -A app.worker.celery_app:celery_app worker`.
- **Historical CI integration at revision `0008`:** `.github/workflows/discovery-worker-integration.yml` for WP3 provisioned PostgreSQL 16 and Redis 7 services, migrated `jobsprint_test` to `0008`, provisioned a separate pre-`0008` database, built the backend image, and launched the real prefork worker container. The workflow used `--confcutdir=tests/integration` to load the dedicated Alembic-preserving integration fixture without the parent application test conftest and rejected any skipped integration tests. The WP2 update extends this workflow for revision `0009` and adds a pre-`0009` compatibility check, but the exact latest workflow version has **not yet been validated** and that new compatibility check is **pending**.

The 11 integration test cases cover: one-shot real dispatch; duplicate message delivery; early-ack child loss and claim expiry/reclaim/fencing; stale-run reconciliation; child-side test connector factory injection; publisher and built-in worker-log redaction; ambiguous broker publish failure; readiness failure before worker startup; Billiard nested worker-loss diagnostic sanitization; container PID-namespace child termination; and host-process signal termination. GitHub Actions reported the required job successful for PR #1 and again after merge to `main` on 29 December 2026.

The fake connector is confined to the integration test bootstrap; production worker execution uses the normal connector factory. The test proves the broker/worker/claim/lease/run integration path, not real external ATS service availability.

### Due-aware source scheduling — Phase 2.5.8 WP2 (complete; `1938b16`)

WP2 adds durable per-source cadence to `JobSource` and integrates it into the existing dispatch, lease, finalization, reconciliation, and connector paths. It does **not** introduce a recurring scheduler, Celery Beat schedule, or a new dispatch queue, and it adds no public HTTP route.

- **Schema / migration `0009`:** `JobSource.next_discovery_at` is nullable and stores the timezone-aware due deadline. Existing rows remain `NULL` after migration so legacy sources are not immediately dispatchable merely because the schema changed; the migration later installs a database `now()` default for future direct inserts. `JobSource.schedule_failure_count` is non-null, defaults to `0`, and is constrained nonnegative. A composite due-source index supports active due selection. Downgrade refuses to drop scheduling state while any row has a non-null deadline or nonzero failure count.
- **Policy (`discovery_schedule_policy.py`):** a validated global success interval and optional provider-specific overrides select the success cadence; global min/max and retry base/max bound the values. Failure backoff is capped exponential growth driven by `schedule_failure_count`, which saturates at its maximum value. Production requires explicit schedule settings; local development uses bounded fallback values. No per-source interval column or administrative API is added.
- **Due-aware dispatch and leases (`source_eligibility.py`, `source_dispatch_service.py`, `source_execution_lease_service.py`):** dispatch candidate selection requires active, eligible status and a due deadline no later than the database clock (`clock_timestamp()` on PostgreSQL). Claiming locks and re-reads the source, claim, lease, and running run, then revalidates due/active/lease/run state before advancing. Future-scheduled, inactive, ineligible, claimed, leased, or running sources are not admitted. Manual acquisition locks the source and checks claim/lease/run state so manual execution cannot race an active dispatch. Fencing generations and stale-worker protections are unchanged.
- **Finalization and reconciliation (`board_discovery_service.py`, `discovery_run_reconciliation_service.py`):** successful (`completed`/`partial`) fenced finalization resets `schedule_failure_count` and schedules the provider/global success interval; failed finalization increments the count and schedules retry backoff in the same transaction using database time. Deadline addition is capped at the maximum representable timezone-aware UTC datetime so accepted extreme policy delays cannot overflow and interrupt finalization. Reconciliation advances only the retry schedule for a matching expired/released generation; active matching leases, missing/unknown lease state, or invalid fencing defer without modifying the schedule.
- **Retry-After integration (`connectors/base.py`):** strict ASCII nonnegative integer delta-seconds and validated HTTP-date forms are accepted; past dates become zero delay and malformed, negative, or unrepresentable values fall back to normal bounded retry behavior. Valid provider guidance is honored for in-process retries and propagated after exhausted rate-limit retries to finalization. The schedule uses `max(local_backoff, provider_delay)` and preserves absolute HTTP-date not-before deadlines, avoiding application-clock-derived retry timing.
- **Source registry (`source_registry.py`):** newly registered sources and explicitly reactivated sources receive an immediately due database-clock schedule. Ordinary metadata repair preserves existing recurring deadlines.
- **Legacy bootstrap CLI (`app.cli.bootstrap_source_schedules`, `legacy_schedule_bootstrap.py`):** operator-triggered, bounded to at most 500 rows per invocation (`--limit` defaults to 100), and **dry-run/read-only by default**. It requires a timezone-aware `--rollout-start-at` and positive `--spread-window-seconds`, and persists only when `--apply` is supplied. Active legacy rows with `next_discovery_at IS NULL` receive a deterministic SHA-256 offset over `provider:source_id` across the rollout window; existing deadlines are preserved, inactive rows are skipped, PostgreSQL uses `FOR UPDATE SKIP LOCKED`, and each invocation processes one page without auto-pagination.
- **Worker readiness:** `check_worker_readiness` requires migration `0009` or a compatible descendant whose ancestry includes `0009`; revision `0008` and older are rejected.
- **Operational boundary:** WP2 supplies due-aware state and policy; Phase 2.5.8 WP3 supplies the recurring scheduler process that calls the dispatch service. The `dispatch_sources` CLI remains one-shot for explicit operator use. No Celery Beat schedule or new dispatch queue exists.

**WP2 validation record — 31 December 2026 (user-reported, documentation author did not execute):** focused WP2 regression **544 passed, 24 skipped**; full non-integration backend regression **1,402 passed, 5 skipped, 34 deselected**; PostgreSQL-marked regression **34 passed**; schedule overflow regression **54 passed**; migration `0008` → `0009` **successful on isolated test database**; legacy bootstrap dry-run and apply **successful**; `git diff --check` **passed with only line-ending warnings**. The updated WP2 Linux broker integration workflow has **not yet been validated** against its exact latest version; its new pre-`0009` compatibility check is **pending** and not claimed to have passed. Historical WP3 broker CI at revision `0008` remains historical. `jobsprint_db` has not been migrated and remains at revision `0008`.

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

| Revision | Purpose                                                                                                                                                                                                                                                                                         |
| -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0001`   | Initial Phase 1 schema: users, candidate profiles, education, skills, projects, certifications, resumes, resume versions, and audit logs.                                                                                                                                                       |
| `0002`   | Adds project dates and certification details.                                                                                                                                                                                                                                                   |
| `0003`   | Adds job sources, jobs, source postings, job skills, and discovery runs.                                                                                                                                                                                                                        |
| `0004`   | Adds non-negative constraints for job experience and salary values.                                                                                                                                                                                                                             |
| `0005`   | Adds source API region, requisition/snapshot metadata, leases/outbox, geographic places, posting locations, remote eligibility, regions/memberships, and candidate location preferences.                                                                                                        |
| `0006`   | Adds geographic identity keys, curation/provenance and posting-location resolution metadata.                                                                                                                                                                                                    |
| `0007`   | Adds geographic population and GeoNames alternate-name provenance/flags with language-aware uniqueness.                                                                                                                                                                                         |
| `0008`   | Adds `dispatch_eligible_at` and the `source_dispatch_claims` table for durable source dispatch claim state, reservation/authorization windows, publication telemetry, and state constraints.                                                                                                    |
| `0009`   | Adds nullable `JobSource.next_discovery_at` (legacy rows remain `NULL`, then a database `now()` default for future inserts), non-null `JobSource.schedule_failure_count` default `0` with nonnegative check, and the active due-source index; downgrade is blocked while schedule state exists. |

The recorded migration head is `0009`. Migration `0005` introduced source-execution lease infrastructure, `0007` introduced geographic population/GeoNames metadata, `0008` introduced dispatch eligibility and durable source dispatch claims, and `0009` introduced due-aware source scheduling fields. Migration `0008` is a linear child of `0007` and belongs to Phase 2.5.7.2, not WP1 or WP2 of Phase 2.5.7.3. Migration `0009` is a linear child of `0008` and belongs to Phase 2.5.8 WP2. The production `jobsprint_db` has not been migrated by WP2 and remains at revision `0008`; migration `0009` was verified only on isolated test databases.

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

- `JobSource` — provider/company board source, source lifecycle and dispatch eligibility metadata, and recurring discovery schedule fields (`next_discovery_at`, `schedule_failure_count`) from migration `0009`. `NULL` deadlines on legacy rows require explicit schedule bootstrap before due-aware dispatch can claim them.
- `Job` — job-level aggregate.
- `JobSourcePosting` — provider-specific posting identity and source data.
- `JobSkill` — extracted skill relationship for a job.
- `DiscoveryRun` — source/batch discovery tracking. Its `execution_metadata` JSON column (from migration `0003`) now persists fencing version, cleanup/finalization markers, interrupted/reconciled state, and sanitized diagnostic context used by Phase 2.5.4–2.5.6; lease tokens are never included. Reconciliation updates only running rows through guarded state transitions and records sanitized reconciliation metadata.
- `SourceExecutionLease` — existing lease table from migration `0005`, used by discovery execution for source-first acquisition, renewal, grant validation/fencing, and conditional release. Its check constraint enforces that ownership fields are either all null or all populated; released leases retain their fencing version, and expiry is indexed for takeover.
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

**Phase 2.5.4 lease/fencing boundaries:** `SourceExecutionLeaseService.acquire()` serializes source ownership transitions by locking the `JobSource` row before the lease row. Renewal conditionally updates only the lease row using database time and the exact grant identity/fencing version. `validate_grant()` uses the two-savepoint protocol to retain the source-row lock in the caller's posting/finalization transaction while checking lease identity and expiry; normal validation does not retain a lease-row lock that would block heartbeat renewal. Discovery persistence validates the grant before writes on every attempt. Finalization validates first and commits the run, source-health changes, and (under WP2) schedule changes together. Lease/heartbeat/validation/terminal failures use a separate guarded update of only the running `DiscoveryRun`, without touching source health or schedule state. Release locks the source before conditionally clearing the exact lease grant. The heartbeat must be terminated before normal release; if it remains alive after the bounded join, release is withheld. This is the underlying service-layer lease coordination. The service remains callable in-process and is also reached through the Phase 2.5.7.3 WP3 Celery worker boundary. The separate recurring scheduler was added later in Phase 2.5.8 WP3.

**Phase 2.5.8 WP2 scheduling boundaries:** dispatch eligibility and claim revalidation compare `next_discovery_at` against database time under the same source/claim/lease/run lock order. Fenced finalization updates the run, source health, and schedule fields atomically only under current ownership/fencing; run-only fallback cannot mutate the schedule without an exact live grant. Reconciliation updates retry scheduling only for a matching expired/released generation and defers active/unknown/ambiguous state. Legacy bootstrap runs in bounded locked pages and only writes when `--apply` is explicit. Schedule deadline arithmetic is capped at the maximum representable timezone-aware UTC datetime.

**Phase 2.5.5–2.5.6 lifecycle and disposal boundaries:** the discovery cleanup boundary begins before lease acquisition. When any `BaseException` escapes, cleanup closes posting admission, stops and boundedly joins the heartbeat, updates a still-running `DiscoveryRun` through the guarded run-only fallback, releases the exact lease grant only when heartbeat termination is confirmed, and publishes a machine-readable `DiscoveryCleanupDisposition` without replacing the original exception. The service-owned heartbeat registry is consulted for liveness. The discovery CLI disposes the shared engine at most once and only when cleanup disposition and a fresh `has_live_heartbeats()` result both confirm no live service-owned heartbeat; live/unknown liveness or an inspection error skips disposal with a sanitized warning and preserves any in-flight primary exception or signal outcome.

**Phase 2.5.6 reconciliation boundaries:** candidate selection reads only `running` rows older than the timezone-aware cutoff, with optional source filter, deterministic `(started_at, id)` ordering, and a bounded page; age is selection only. Each candidate then runs in its own transaction, locking `JobSource` -> `SourceExecutionLease` -> `DiscoveryRun`. PostgreSQL sessions apply local statement and lock timeouts. A guarded update changes only a still-running row to `failed` with `finished_at` and sanitized reconciliation metadata; active matching leases, missing/unknown lease state, inconsistent fencing/metadata, or database timeouts are deferred. Already-terminal/changed rows are skipped. Under WP2, a matching expired/released lease generation may also update `JobSource.next_discovery_at` and `schedule_failure_count` in that same transaction; reconciliation never releases a lease or updates source-health fields, and one invocation of the standalone reconciliation CLI never automatically fetches the next page. The separate Phase 2.5.8 WP3 scheduler repeatedly invokes the service with cursor state across cycles.

Phase 2.5.4 reused the existing `SourceExecutionLease` table; Phase 2.5.5 and Phase 2.5.6 Units 1–5 added no migration. Phase 2.5.7.2 added `0008`; Phase 2.5.8 WP2 added `0009`; the `TransactionalOutbox` table remains unused by an operational dispatcher.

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
- Preserve the original `BaseException` through discovery cleanup. Callers must rely on the attached `DiscoveryCleanupDisposition` (`safe_to_dispose`, `disposal_blocked`, or `unknown`), not exception text, and must treat unknown/inconsistent cleanup or liveness state fail-closed.
- Use run age only to select stale-reconciliation candidates; age alone never establishes abandonment or authorizes a terminal state change.
- A valid active matching lease is not a dead execution. Reconciliation defers such a run rather than reclaiming the lease.
- Fencing generations ensure a stale worker cannot overwrite a successor execution; stale run metadata or fencing state that cannot be validated fails closed.
- Stale-run reconciliation updates the guarded running `DiscoveryRun`; when the run fencing generation matches an expired/released lease generation, it also atomically updates only `JobSource.next_discovery_at` and `schedule_failure_count`. It never releases a lease and never updates `JobSource` health.
- The `reconcile_runs` CLI is a manual one-shot operator operation over one bounded page and does not itself automatically paginate. The separate Phase 2.5.8 WP3 scheduler invokes bounded reconciliation pages across recurring cycles. Neither path recovers live-but-stuck executions; the scheduler defers a matching active lease. The retry-scheduling effect remains the guarded schedule update for a matching expired/released lease generation.
- A live heartbeat can continue renewing a lease even when the main execution thread is stuck. Recurring scheduler reconciliation must defer that active lease; no automatic recovery exists for this live-but-stuck case.
- Due-aware dispatch requires active, eligible source state and a database-time `next_discovery_at` deadline that is due; future deadlines and `NULL` legacy deadlines are not claimed. Finalization/reconciliation schedule transitions use database time, respect lease fencing, reset the failure streak on success, and apply bounded backoff plus valid Retry-After guidance on failure. WP2 itself does not add a scheduler; the separate Phase 2.5.8 WP3 runtime provides recurring dispatch/reconciliation. No Celery Beat schedule or new dispatch queue is introduced.
- Legacy source schedules are initialized only through the bounded, dry-run-by-default bootstrap CLI with explicit `--apply`; existing non-null deadlines are preserved.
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

- Backend tests use the configured isolated test database; SQLite fixtures enable foreign-key enforcement where possible, and PostgreSQL-gated tests run when `JOBSPRINT_TEST_DATABASE_URL` points to the isolated `jobsprint_test` database.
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

### Latest WP3 CI verification — 29 December 2026

| Verification                                         | Result                                                                                                                                               |
| ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| Required Actions job                                 | **Mandatory discovery worker broker integration — succeeded** for PR #1 and the post-merge push to `main`                                            |
| Integration module                                   | **11 passed; 0 skipped** (the workflow explicitly fails if skipped tests are reported)                                                               |
| Runner/services                                      | Ubuntu Linux; PostgreSQL 16 and Redis 7 service containers                                                                                           |
| Worker execution                                     | Backend image built and actual Celery prefork worker container launched for integration tests                                                        |
| Coverage                                             | Dispatch/consume, duplicates, acknowledgement-loss reclaim/fencing, reconciliation, publisher/log redaction, readiness gate, PID/container lifecycle |
| Merge baseline                                       | PR #1 merged into `main` as `b665e2b`                                                                                                                |
| Alembic migration head at this historical checkpoint | `0008`; no Phase 2.5.7.3 migration was required                                                                                                      |
| Public Jobs API                                      | Unchanged; WP1–WP3 added no HTTP route                                                                                                               |

This WP3 result is retained as historical verification at revision `0008`; it is not validation of the updated WP2 integration workflow.

### Phase 2.5.8 WP2 validation — 31 December 2026 (user-reported)

The documentation author did not execute these runs. Migration testing used isolated test databases only; `jobsprint_db` was not migrated and remains at revision `0008`.

| Check                                        | Result                                                                                                             |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| Focused WP2 regression                       | **544 passed, 24 skipped**                                                                                         |
| Full non-integration backend regression      | **1,402 passed, 5 skipped, 34 deselected**                                                                         |
| PostgreSQL-marked regression                 | **34 passed**                                                                                                      |
| Schedule overflow regression                 | **54 passed**                                                                                                      |
| Migration `0008` → `0009`                    | **Successful on isolated test database**                                                                           |
| Legacy bootstrap dry-run and apply           | **Successful**                                                                                                     |
| `git diff --check`                           | **Passed**, with only line-ending warnings                                                                         |
| Latest WP2 Linux broker integration workflow | **Pending validation** against exact latest version; new pre-`0009` compatibility check not claimed to have passed |

### Earlier user-reported verification — 28 December 2026

These local results were reported by the user; the documentation author did not execute them:

| Check                                                                                                        | Result                                                                                           |
| ------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------ |
| WP1 worker tests                                                                                             | **103 passed**                                                                                   |
| Dispatch/worker-boundary regression tests (SourceDispatchService, DiscoveryWorkerBoundary, DiscoveryRuntime) | **96 passed, 7 skipped**                                                                         |
| WP2 focused dispatch/readiness CLI tests                                                                     | **44 passed, 2 warnings**                                                                        |
| WP2 Python compilation                                                                                       | Passed for all four WP2 files with `python -W error -m py_compile`                               |
| General full backend regression                                                                              | **1,330 passed, 27 skipped, 28 warnings in 492.63 seconds**                                      |
| General suite PostgreSQL gating                                                                              | Skipped because `JOBSPRINT_TEST_DATABASE_URL` was not configured                                 |
| PostgreSQL integration subset                                                                                | **25 passed, 1,332 deselected, 28 warnings in 25.34 seconds** against dedicated `jobsprint_test` |
| Live worker readiness smoke                                                                                  | `READINESS_OK revision=0008` against `jobsprint_test`                                            |
| Migration head at that checkpoint                                                                            | `0008`                                                                                           |

The general backend suite's PostgreSQL-gated tests were skipped in that run; the separate PostgreSQL subset and the later WP3 GitHub Actions job provide distinct evidence.

### Phase 2.5.8 WP4 U2 integration verification — 2 January 2027 (user-reported)

The implementation report and test summaries were supplied by the user; the documentation author did not execute the commands. Final runs used isolated PostgreSQL `jobsprint_test` at revision `0009`, isolated Redis DB 15, a Linux Docker runner, the production scheduler CLI, and a real Linux Celery prefork worker. The fake connector was deterministic and made no external ATS requests.

| Check                                                             | Result                                  |
| ----------------------------------------------------------------- | --------------------------------------- |
| Real scheduler lifecycle integration module                       | **4 passed, 2 warnings**                |
| Broker integration module with poison ambient `CELERY_BROKER_URL` | **12 passed, 2 warnings**               |
| U0/U1 fake connector scenarios                                    | **47 passed, 2 warnings**               |
| PostgreSQL scheduler/advisory-lock suite                          | **6 passed, 2 warnings**                |
| Selected unit/in-memory regression group                          | **423 passed, 2 warnings**              |
| Isolated broker-target guard                                      | **1 passed, 11 deselected, 2 warnings** |
| Python compilation and `git diff --check`                         | Passed; diff check exit code `0`        |

U2 covers the successful scheduler-to-worker path, persisted completed run/postings/jobs and terminal claim/lease state, future `next_discovery_at` with no immediate redispatch, provider cold-start pacing/no catch-up burst, one-outstanding-work-item admission under the U1 barrier, and bounded startup/graceful shutdown without orphan processes. The broker-target test asserts the effective publisher **write** connection targets isolated Redis DB 15 and no socket attempt reaches the poison endpoint; it does not separately test a read connection. These are local Linux Docker results, not WP4 GitHub Actions CI. U2 changes test harness/integration-test code only and does not verify the entire repository suite.

### Historical verification — 20 December 2026

These results are retained as historical evidence from the Phase 2.5.3–2.5.4 checkpoint and are not the latest Phase 2.5.6 results.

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

| Commit                                     | Change                                                                     | State                                                                  |
| ------------------------------------------ | -------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| `494e36e`                                  | `feat(frontend): integrate ATS job ingestion and upgrade Next.js`          | Pushed; initial Phase 2.3 frontend integration                         |
| `9cef09b`                                  | `fix: improve mobile profile and resume layouts`                           | Pushed                                                                 |
| `78030ac`                                  | `feat: add paginated job catalogue and responsive navigation`              | Pushed; Phase 2.4.1                                                    |
| `39bedf8`                                  | `feat: add job catalogue filters`                                          | Pushed; Phase 2.4.2                                                    |
| `d205f6a`                                  | `feat(frontend): add job dossier detail page`                              | Pushed; Phase 2.4.3                                                    |
| `19fd2a2`                                  | `fix(auth): preserve sessions during API outages`                          | Pushed; authentication resilience                                      |
| `895c119`                                  | `feat(discovery): add in-process ATS board discovery`                      | Pushed; Phase 2.5.3                                                    |
| `34a3a88`                                  | `feat(discovery): add distributed source lease lifecycle`                  | Pushed; Phase 2.5.4                                                    |
| `01b3ee9`                                  | `feat(discovery): add runtime composition and per-source execution`        | Committed; Phase 2.5.5 — Production Composition                        |
| `f8ec267`                                  | `feat(discovery): add read-only discovery preview`                         | Committed; Phase 2.5.5                                                 |
| `e01bfdd`                                  | `feat(discovery): add one-shot discovery CLI`                              | Committed; Phase 2.5.5                                                 |
| `875e498`                                  | `fix(discovery): clean up interrupted lease lifecycles`                    | Reported pushed; Phase 2.5.6 Unit 1                                    |
| `5a2e1d7`                                  | `test: isolate SQLite test database`                                       | Test infrastructure; not a functional unit                             |
| `ddcf865`                                  | `fix(discovery): handle graceful CLI shutdown`                             | Reported pushed; Phase 2.5.6 Unit 2                                    |
| `0e1d164`                                  | `fix(discovery): reconcile stale discovery runs`                           | Reported pushed; Phase 2.5.6 Unit 3                                    |
| `154663c`                                  | `feat(discovery): add stale run reconciliation CLI`                        | Reported pushed; Phase 2.5.6 Unit 4                                    |
| `518d263`                                  | `docs(discovery): document phase 2.5.6 reliability`                        | Complete; Phase 2.5.6 Unit 5                                           |
| `adc8537532fd3f5a6646551cb3bf0bf0c4e6af0e` | `feat(discovery): add worker execution boundary`                           | Complete; Phase 2.5.7.1                                                |
| `b21d3d1beef2878674fb00c67e8cd98fddbd8e52` | `feat(discovery): add source selection and dispatch`                       | Complete; Phase 2.5.7.2                                                |
| `5617ef2`                                  | `feat(discovery): add Celery worker foundation`                            | Complete; Phase 2.5.7.3 WP1                                            |
| `2032c9c`                                  | `feat(discovery): add dispatch and readiness CLIs`                         | Complete; Phase 2.5.7.3 WP2                                            |
| `b665e2b`                                  | `Merge pull request #1 from YashXBansal/validation/wp3-broker-integration` | Merged to `main`; Phase 2.5.7.3 WP3 complete; required Linux CI passed |
| `1938b16`                                  | Phase 2.5.8 WP2 due-aware scheduling and migration `0009`                  | Complete; due-aware source scheduling                                  |
| `4eeb9d7`                                  | `feat(discovery): add dedicated scheduler runtime`                         | Complete; Phase 2.5.8 WP3                                              |
| `8528a16`                                  | `test(discovery): add WP4 integration scenarios`                           | Complete; WP4 U0/U1                                                    |
| `66137db`                                  | `test(discovery): verify recurring scheduler lifecycle`                    | Pushed to `origin/main`; WP4 U2                                        |

`5a2e1d7` remains recorded separately as test-infrastructure work, not a functional unit. Historical Phase 2.5.6/2.5.7 commits and later Phase 2.5.8/WP4 commits remain separately identifiable.

## 11. Next Architectural Steps

Phase 2.5.6 Units 1–5, Phase 2.5.7.1–2.5.7.3, Phase 2.5.8 WP2/WP3, and Phase 2.5.8 WP4 U0–U2 are implemented. The dedicated scheduler runtime exists, and U2 has locally verified the successful scheduler-to-worker lifecycle with isolated PostgreSQL/Redis and a real Linux prefork worker. Phase 2.5 remains in progress because failure/recovery coverage, mandatory CI integration, operational closeout, live-provider certification, and posting availability policy remain incomplete.

1. **Phase 2.5.8 WP4 U3 — Failure and recovery E2E:** prove transient failure/backoff and valid/invalid/absent `Retry-After`, broker ambiguity and outage recovery, claim expiry/reclaim, worker termination before/after claim consumption and during execution, stale lease/run reconciliation, and retry only after the persisted deadline. Preserve early-ack semantics and lease/fencing rules; do not assume broker redelivery.
2. **Phase 2.5.8 WP4 U4 — CI integration:** add a required recurring-lifecycle integration job while preserving the existing `broker-integration` job. Run mandatory PostgreSQL/Redis/scheduler/prefork scenarios with no skips and collect sanitized diagnostics. The U2 local Docker results are not a GitHub Actions result.
3. **Phase 2.5.8 WP4 U5/U6 — Operations and closeout:** complete the production environment-variable matrix, one-scheduler-instance deployment guidance, worker shutdown/restart expectations, and explicit evidence mapping for every acceptance criterion. Do not invent production defaults for settings intentionally required by validators.
4. **Phase 2.5 — Transactional outbox lifecycle:** the table exists, but no producer/dispatcher lifecycle is operational. Give it a separate design for a concrete domain event and idempotent consumer; do not introduce a parallel source-discovery delivery state machine over durable claims and Redis.
5. **Phase 2.5 — Posting availability lifecycle:** specify multi-observation and provider-health rules before setting `closed_at`. A single missing result or source outage must not close a posting. Distinguish confirmed closed, temporarily unavailable, stale/unverified, and currently observed states. `closed_at IS NULL` is not a verified-open status.
6. **Phase 2.5 — Live provider verification:** repeat board-fetch and end-to-end discovery checks against each provider under controlled conditions, including rate limits, transient failures, empty-board responses, and partial posting failures. U0–U2 use deterministic fake connectors and do not establish live-provider certification.
7. **Phase 2.5 — Operational recovery boundary:** a matching active lease must be deferred during reconciliation. A live heartbeat can still renew while the main execution thread is stuck; do not reclaim it solely due to run age. U3 should prove recovery after actual worker/lease failure without treating a live lease as abandoned.
8. **Phase 2.5 — First-discovery scope:** initially poll a curated registry of known company boards. Discovering entirely new companies and locating their ATS boards automatically is a separate later capability.
9. **Geographic completion:** import GeoNames alternate names with provenance; validate an authoritative ISO 3166-2 crosswalk; keep Admin2 import and automatic city re-parenting disabled until hierarchy/identity gates are approved; implement deterministic posting-location resolution and ambiguity/confidence handling; integrate remote mode and geographic scope into live ATS ingestion.
10. **Phase 2.6:** candidate-job matching and explainable relevance ranking, after reliable automated ingestion is established.
11. **Phase 2.7:** job alerts and notifications with user-controlled preferences, deduplication, and delivery lifecycle.
12. **Later:** resume tailoring, application tracking, and human-approved application automation. No automatic application submission is implemented.

The scheduler runtime and U2 local integration pass do not establish a production rollout, exactly-once delivery, live ATS reliability, or completion of all Phase 2.5.8 WP4 units.

## 12. GeoNames Attribution

This product includes GeoNames geographical data made available under the Creative Commons Attribution 4.0 License (CC BY 4.0): <https://creativecommons.org/licenses/by/4.0/>. GeoNames data is provided as-is without warranty. Source: <https://www.geonames.org/>.
