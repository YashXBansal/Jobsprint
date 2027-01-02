# JobSprint API v1 Specification

**Base URL:** `/api/v1`
**Documentation UI:** `http://localhost:8000/api/v1/docs`
**OpenAPI schema:** `http://localhost:8000/api/v1/openapi.json`
**Latest evidenced live schema check:** 10 December 2026 (not re-run for the scheduler work)
**Documentation update:** 2 January 2027
**Current `main` / `origin/main` baseline:** `66137db` (`test(discovery): verify recurring scheduler lifecycle`)
**Repository Alembic revision:** `0009` (isolated WP4 integration DB); the user-reported application DB `jobsprint_db` remains at `0008` and was not migrated

Migration `0005` introduced source-execution lease infrastructure, `0007` introduced the geographic population/GeoNames metadata work, `0008` introduced source dispatch eligibility and durable source dispatch claims under Phase 2.5.7.2, and `0009` introduced due-aware source scheduling fields under Phase 2.5.8 WP2.

This specification separates HTTP routes observed in the running FastAPI application's OpenAPI schema from service-layer capabilities, schema/DTO definitions, CLI tooling, and frontend consumption. The live OpenAPI schema is authoritative for the registered HTTP contract. The 7 December 2026 route inventory is retained below as a historical record; the three Jobs API routes were confirmed in the running application's `/api/v1/openapi.json` on 10 December 2026. The initial frontend integration (Phase 2.3), catalogue/dossier work (Phase 2.4), authentication resilience (`19fd2a2`), Phase 2.5.1–2.5.6 Units 1–5, Phase 2.5.7.3 WP1–WP3, Phase 2.5.8 WP2/WP3, and WP4 U0–U2 did not introduce public HTTP routes. `BoardDiscoveryService`, lease/heartbeat and reconciliation services, scheduling policy/bootstrap, durable dispatch claims, `DiscoverySchedulerRuntime`, `SchedulerAdvisoryLock`, worker boundary, Celery task, dispatch/readiness/scheduler CLIs, and the Docker Compose worker/scheduler are internal service/operator/runtime components, not public HTTP endpoints. The three Jobs API paths below remain the latest evidenced live Jobs API contract; the latest evidenced live OpenAPI inspection is still dated 10 December 2026.

Phase 2.5.7.1 (`adc8537`) introduced the Celery-independent process-local discovery execution boundary. Phase 2.5.7.2 (`b21d3d1`) added durable source selection/dispatch claims and dispatch-aware execution. Phase 2.5.7.3 WP1 (`5617ef2`) added the Celery application foundation, dispatch publisher, discovery task, process context, and lifecycle signals. WP2 (`2032c9c`) added the one-shot `dispatch_sources` and read-only `check_worker_readiness` operator/runtime CLIs. WP3 was implemented and merged through PR #1 (`b665e2b`): the real Redis/Celery/PostgreSQL prefork integration path and mandatory Linux CI verification passed at revision `0008`. None of Phase 2.5.7.3 WP1–WP3 added HTTP routes. Phase 2.5.8 WP3 (`4eeb9d7`) later added the separate recurring scheduler process and Docker Compose service; WP4 U0–U2 integration work (`8528a16`, `66137db`) adds only tests/harness support and no HTTP routes.

Phase 2.5.8 WP2 builds on the existing dispatch, claim, lease, run, and Celery path. Migration `0009` adds nullable `JobSource.next_discovery_at` and non-null `JobSource.schedule_failure_count` (default `0`, constrained nonnegative). Due-aware dispatch limits claim selection to eligible sources whose database-time deadline has arrived; success intervals, capped failure backoff, valid provider `Retry-After` guidance, fenced finalization, stale-run reconciliation, and a bounded legacy schedule bootstrap CLI use these fields. WP2 itself adds **no recurring scheduler, no Celery Beat schedule, no new dispatch queue, and no public HTTP routes**; the recurring scheduler was added separately in Phase 2.5.8 WP3. `jobsprint_db` has not been migrated by WP2 and remains at revision `0008`; validation used isolated test databases only. The newly updated WP2 Linux broker integration workflow has not yet been validated against its exact latest version, and its new pre-`0009` compatibility check is pending verification.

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

HTTP endpoints not registered in the current API (the Phase 2.2.4 scope list is retained):

- `POST /api/v1/jobs/discover` — not registered as an HTTP endpoint. Discovery is implemented as an in-process service and is accessible through the one-shot `app.cli.discover` operator CLI; neither the service nor the CLI is an HTTP endpoint.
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
- At the 11 December 2026 checkpoint, live external ATS smoke testing had not yet been performed; one user-run manual-ingestion smoke test against a supported ATS posting later succeeded. This single observation is not broad provider certification.

## 1.1 Frontend Consumption Status — 15 December 2026

The initial frontend integration was delivered in **Phase 2.3** and pushed in `494e36e`. The broader catalogue and dossier experience was then broken into **Phase 2.4.1–2.4.4**. These frontend milestones consume the existing authenticated Jobs API and did not add HTTP routes, database tables, migrations, or backend dependencies.

### Phase 2.3 — Frontend Job Discovery Integration

The original proposed breakdown and its final disposition are recorded here so the milestone numbering remains traceable:

| Original sub-phase | Deliverable                                          | Final disposition                                                                                                                   |
| ------------------ | ---------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| **2.3.1**          | Frontend architecture and API integration foundation | Complete; delivered in `494e36e`.                                                                                                   |
| **2.3.2**          | Manual ATS URL submission and ingestion feedback     | Complete; delivered in `494e36e`, retained in the current `/jobs` page.                                                             |
| **2.3.3**          | Persisted job catalogue and pagination               | Re-scoped and completed as Phase 2.4.1 (`78030ac`).                                                                                 |
| **2.3.4**          | Job detail view and source information               | Re-scoped and completed as Phase 2.4.3 (`d205f6a`).                                                                                 |
| **2.3.5**          | Search, filters, and loading/empty/error states      | Filters and UI states completed in Phase 2.4.1–2.4.2. Free-text search is deferred because the current API has no search parameter. |
| **2.3.6**          | Frontend/backend integration regression              | Expanded and browser-verified in Phase 2.4.4.                                                                                       |

The six 2.3.x entries were originally a proposed decomposition, not six separately recorded historical commits. When the initial frontend integration was closed, the remaining catalogue/dossier work was re-baselined under Phase 2.4. This avoids counting the same implementation twice.

### Phase 2.4 — Catalogue and dossier delivery

| Milestone | Frontend behavior                                                                                                                     | Existing API used                                                        | Status                                      |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ | ------------------------------------------- |
| **2.4.1** | Shared job catalogue, reusable job cards, backend pagination (20 per page), loading/error/empty/out-of-range states, responsive shell | `GET /api/v1/jobs`; manual submission remains `POST /api/v1/jobs/manual` | Complete; `78030ac`                         |
| **2.4.2** | Classification/provider filters, combined filters, reset, page reset on filter change, filter retention during pagination             | `GET /api/v1/jobs?entry_level_classification=...&ats_provider=...`       | Complete; `39bedf8`                         |
| **2.4.3** | Job dossier, source postings, safe plain-text description rendering, external URL validation, error/not-found states                  | `GET /api/v1/jobs/{job_id}`                                              | Complete; `d205f6a`                         |
| **2.4.4** | Manual-ingestion/catalogue/dossier integration and regression; responsive and real-browser pagination checks                          | Existing three Jobs API routes                                           | Complete; browser-verified 15 December 2026 |

The catalogue supports backend pagination; the browser test used 25 synthetic records in a disposable PostgreSQL database (20 on page 1 and 5 on page 2). No synthetic records were seeded into the development database. Classification/provider filters, combined filters, filter reset, no-match state, manual-ingestion duplicate refresh, and dossier navigation were also exercised. No free-text search is exposed in the frontend because the API does not currently define it.

### Frontend authentication resilience

Authentication resilience was implemented and pushed in `19fd2a2` (`fix(auth): preserve sessions during API outages`). This is client-side session handling, not a new API route:

- `apiFetch` distinguishes network failures from HTTP response failures through a typed `ApiError`.
- Only a confirmed HTTP `401` from `/auth/me`, for the token still held by the browser, clears the local token.
- Network errors, `403`, and `5xx` responses are treated as temporary session-verification unavailability; the token is preserved and the user sees a Retry action.
- Explicit user logout clears local state immediately and makes a best-effort request to the existing `/auth/logout` route.

Runtime verification: the backend was stopped and the frontend refreshed; the session-unavailable panel appeared and the stored token remained. After restarting the backend, selecting Retry restored the session without a page refresh or re-login.

Frontend validation after this change: `npm run lint`, `npm run typecheck`, and `npm run build` passed. The Next.js 16.5.1 / React 18 deprecation warning remains non-failing technical debt.

## 2. Job Discovery: Service-Layer Status Versus HTTP API

### Existing service-layer components

The backend contains the shared connector contract (`BaseConnector`, `RawJobPosting`, and `ConnectorSourceConfig`) and provider adapters for:

- Greenhouse public job-board API, including board-level posting retrieval, targeted individual-posting retrieval, and board metadata retrieval.
- Lever public postings API, including global and EU endpoints, paginated board retrieval, and targeted individual-posting retrieval.
- Ashby public job-board API, including board-level retrieval and exact canonical posting URL lookup. Ashby external job IDs may be `None`.

The URL resolver in `backend/app/services/job_url_resolver.py` accepts allowlisted HTTPS ATS posting URLs for Greenhouse, Lever, and Ashby. It validates hosts, ports, credentials, paths, and identifiers; applies provider-aware canonical query handling; and returns provider/board/region/identity/API-endpoint information. It is a supported-ATS URL resolver, not generic career-page scraping.

`JobNormalizer`, `EntryLevelClassifier`, and `JobIngestionService` (`backend/app/services/job_ingestion_service.py`) implement deterministic transformations and transactional persistence. For board discovery, `JobIngestionService` exposes the reusable posting-persistence path used by the discovery orchestrator.

#### Source registry — Phase 2.5.2

`backend/app/services/source_registry.py` validates and synchronizes a manifest of known ATS board sources. Board-source identity is `(ats_provider, api_region, board_identifier)`, with provider-specific region validation. `backend/app/cli/sync_sources.py` exposes manifest synchronization and dry-run operation. The example manifest at `backend/data/sources/manifest.example.json` is illustrative and must not be treated as a production source list. Registry synchronization is idempotent, rejects duplicate/invalid entries, preserves operational health fields, and does not automatically deactivate omitted sources.

#### In-process board discovery — Phase 2.5.3

`backend/app/services/board_discovery_service.py` selects active registered board sources, snapshots their configuration, closes the database session before network I/O, and fetches postings through the corresponding connector's `fetch_postings()` method. It creates a batch identifier and one `DiscoveryRun` per source, then persists each posting independently through `JobIngestionService`. Per-source telemetry records inserted, updated, skipped, and failed postings, final run status, fetch/finalization timestamps, and sanitized diagnostics. Source finalization rechecks the active flag and full source identity before updating run/health state.

#### Distributed source execution coordination — Phase 2.5.4

`backend/app/services/source_execution_lease_service.py` implements source lease acquisition, database-time renewal, grant validation/fencing, and conditional release using the existing `SourceExecutionLease` table. `backend/app/services/source_lease_heartbeat.py` manages periodic renewal for a discovery invocation. `BoardDiscoveryService` acquires a lease before creating a run/fetching a board, verifies the grant identity against the original source snapshot, and passes the grant to `JobIngestionService` so every discovery persistence attempt/retry is fenced. Manual ATS URL ingestion remains lease-independent.

The lifecycle stops and joins the heartbeat before normal finalization/release. Fenced finalization commits the `DiscoveryRun`, source-health changes, and recurring schedule updates together only when ownership and source identity are valid. Terminal failures and finalization errors use a guarded run-only fallback that does not update source health or schedule state merely because a worker believes it still owns the lease. If a heartbeat thread remains alive after the bounded join, lease release is withheld and cleanup failure is surfaced. Result summaries include skipped-source accounting and a separate cleanup-error field.

The service remains callable in-process and is used by one-shot operator CLIs as well as the Phase 2.5.7.3 Celery worker path. Phase 2.5.8 WP3 adds a recurring scheduler process that invokes the existing dispatch and reconciliation services; none of these components is an HTTP endpoint. Phase 2.5.8 WP2 supplied the durable due-aware schedule state, while Phase 2.5.8 WP3 supplied the recurring runtime. Neither adds a public route, Celery Beat schedule, or new queue. The Jobs API routes remain the three paths last confirmed in live OpenAPI on 10 December 2026. WP4 U0–U2 integration tests use a deterministic fake connector and do not establish broad live-provider certification.

#### Production composition, preview, and discovery CLI — Phase 2.5.5

`backend/app/services/discovery_runtime.py` provides a shared composition helper that wires the same `SourceExecutionLeaseService` instance into `BoardDiscoveryService` and `JobIngestionService`; it does not create an engine at import or add scheduler/worker/API wiring. `BoardDiscoveryService.preview_discovery()` is a read-only SELECT-only eligibility preview: it never acquires, inspects, renews, or releases a lease; creates a run; starts a heartbeat; calls a connector; updates source health; or writes to the database. `eligible=true` means only active source configuration completeness, not lease availability or discovery success. `backend/app/cli/discover.py` is the one-shot operator CLI (`SOURCE_UUID` or `--all`, optional strictly read-only `--dry-run`) and performs argument validation before database/runtime imports. It adds no HTTP route or migration. Usage, exit codes (`0`, `1`, `2`, `3`, `4`, `5`, `130`, `143`), and examples are documented in `README.md`.

#### Operational reliability — Phase 2.5.6 Units 1–4

Unit 1 makes discovery lifecycle cleanup BaseException-safe: cleanup preserves and re-raises the original `BaseException`, closes posting admission, stops and boundedly joins the heartbeat, uses guarded run-only terminalization, releases the exact lease grant only when heartbeat termination is confirmed, and is idempotent per lifecycle. Every propagating `BaseException` is published with machine-readable `DiscoveryCleanupDisposition` states `safe_to_dispose`, `disposal_blocked`, or `unknown` (attached as `discovery_cleanup_disposition` and retained as `last_cleanup_disposition`); callers must not infer safety from exception text. Heartbeat liveness inspection fails closed, and disposition/liveness uncertainty fails closed.

Unit 2 coordinates discovery CLI SIGINT/SIGTERM shutdown. Handlers are installed after validation and only on the main thread, all-or-nothing with restoration on failure; they only record/raise `GracefulShutdown(BaseException)` with the signal number and perform no database work, cleanup, logging, or disposal. First signals are deferred across dependency imports and engine handoff; repeated signals are ignored. The shared engine is disposed at most once and only when cleanup disposition and a fresh `has_live_heartbeats() == False` check confirm safety; live/unknown liveness or an inspection failure skips disposal with a sanitized warning and preserves any primary exception or signal outcome. SIGINT/KeyboardInterrupt maps to `130`, SIGTERM to `143`.

Units 3–4 add manual one-shot stale `DiscoveryRun` reconciliation. Candidate lookup is SELECT-only over `status == "running"` with strict `started_at < stale_before` (timezone-aware UTC cutoff), optional source filter, deterministic `(started_at, id)` ordering, and a bounded page of 1–500 (default 100). Run age selects candidates only and never establishes abandonment. Each candidate gets its own transaction and locks `JobSource` -> `SourceExecutionLease` -> `DiscoveryRun`; PostgreSQL sessions apply local statement and lock timeouts. Matching active leases must not be treated as dead executions and are deferred; active leases are never released. Missing/unknown lease state, invalid run metadata/fencing, or timeouts fail closed/defer; a stale worker cannot overwrite a successor execution; superseded or matching expired/released leases permit a guarded running-to-failed update with sanitized reconciliation metadata; already-terminal/changed rows are skipped. Under WP2, only a matching expired/released generation advances the source retry schedule; reconciliation never releases a lease and never updates unrelated `JobSource` health fields.

`backend/app/cli/reconcile_runs.py` is an operator-triggered state-changing one-shot CLI: exactly one scope (`SOURCE_UUID` or `--all`), mandatory timezone-aware `--stale-before`, optional `--limit` (1–500, default 100), and paired cursor arguments (`--cursor-started-at` with `--cursor-run-id`). It emits per-candidate disposition/reason lines, summary counts, and an optional `next_cursor`, processes one bounded page per invocation, and never automatically paginates; the next page requires a separate manual invocation with the cursor. Exit codes are `0` (no failed/deferred, including empty/skipped-only), `1` (failed candidate/unexpected error/disposal failure), `2` (usage error), `3` (deferred without failures), and `130` (KeyboardInterrupt). Usage and examples are in `README.md`; this CLI is not an HTTP endpoint.

Known limitation: a live heartbeat can keep renewing a lease even when the main execution thread is stuck. That lease remains active, so the recurring scheduler defers the matching run and must not reclaim it. There is no automatic recovery for live-but-stuck executions. Phase 2.5.6 Units 1–5 added no migration or HTTP route. The current repository migration revision is `0009` from Phase 2.5.8 WP2; the user-reported application database `jobsprint_db` remains at `0008` and was not migrated. Migration `0008` belongs to Phase 2.5.7.2, and Phase 2.5.8 WP3 added no migration. The `TransactionalOutbox` table exists, but no producer/dispatcher lifecycle is operational. The dedicated `discovery-worker` and `discovery-scheduler` services are implemented; the historical Phase 2.5.7.3 broker CI run was at revision `0008`, while WP4 U2 later exercised the success path locally against isolated revision `0009`. No Celery Beat schedule, new dispatch queue, automatic live-stuck-process recovery, or automatic posting closure/reopening is implemented. Validation of the latest WP2 broker workflow remains pending.

#### Phase 2.5.8 WP2 — Due-aware source scheduling (complete at `1938b16`; internal service/operator capability)

WP2 adds the durable per-source schedule state and due-aware policy. It adds no public HTTP route, recurring scheduler, Celery Beat schedule, or new dispatch queue; the recurring runtime is the separate Phase 2.5.8 WP3 milestone.

- **Schema / migration `0009`:** adds nullable `JobSource.next_discovery_at` and non-null `JobSource.schedule_failure_count` (default `0`, nonnegative check), plus a due-source index. Existing rows keep `next_discovery_at = NULL` after upgrade so legacy sources are not dispatched immediately; future direct inserts receive a database `now()` default. Downgrade refuses to discard live schedule state.
- **Scheduling policy:** `DiscoverySchedulePolicy` configures a global success interval, optional provider-specific success overrides, global min/max bounds, and capped exponential retry backoff. Success (`completed`/`partial`) resets `schedule_failure_count`; failure increments it and applies retry backoff. Production requires explicit settings; non-production has bounded fallback values.
- **Due-aware dispatch / execution:** `SourceDispatchService` restricts candidate selection to active, eligible, due sources using database time and revalidates due state, claims, leases, and running-run state under lock. Future-scheduled, inactive, ineligible, claimed, leased, or running sources are excluded. Manual execution admission also checks active claims/runs. Schedule updates happen in the fenced finalization transaction and cap deadline arithmetic at the maximum representable timezone-aware UTC datetime, preventing accepted extreme delays from overflowing.
- **Retry-After integration:** the connector layer accepts strict nonnegative integer delta-seconds and valid HTTP-date forms, safely handles past/malformed/unrepresentable headers via normal bounded fallback, and propagates valid guidance after exhausted retries. The schedule uses `max(local_backoff, provider_delay)` and preserves absolute HTTP-date deadlines, so provider guidance is not silently shortened by the local retry cap.
- **Reconciliation:** matching expired/released generations may update the retry schedule with a guarded running-to-failed transition; active matching leases, missing/unknown state, or invalid fencing defer without changing schedule state. Stale workers cannot overwrite current schedules.
- **Legacy bootstrap CLI:** dry-run by default and read-only without `--apply`; bounded to at most 500 rows per invocation (`--limit` defaults to 100); uses PostgreSQL row locking and deterministic SHA-256 rollout offsets, skips inactive sources, preserves existing deadlines, and never auto-paginates. `jobsprint_db` has not been migrated and remains at revision `0008`; validation used isolated test databases only.

**Documentation validation record — 31 December 2026 (user-reported, not executed by the documentation author):** focused WP2 regression 544 passed / 24 skipped; full non-integration backend regression 1,402 passed / 5 skipped / 34 deselected; PostgreSQL-marked regression 34 passed; schedule overflow regression 54 passed; migration `0008` → `0009` successful on an isolated test database; legacy bootstrap dry-run and apply successful; `git diff --check` passed with only line-ending warnings. **Pending:** the newly updated WP2 Linux broker integration workflow has not been validated against its exact latest version, and its new pre-`0009` compatibility check is not claimed to have passed. Historical WP3 integration verification remains recorded at revision `0008`.

#### Phase 2.5.7.3 operator and worker boundary (WP1–WP3 complete)

The following are internal operator/runtime components, not HTTP API resources:

- `python -m app.cli.dispatch_sources [--limit N]` claims and publishes one bounded dispatch batch using `SourceDispatchService.dispatch_batch(...)` and `CeleryDispatchPublisher`. It is a one-shot operator command; it does not schedule subsequent dispatches. Under WP2 it claims only sources that are active, eligible, and due according to database time.
- `python -m app.cli.bootstrap_source_schedules --rollout-start-at <ISO-8601> --spread-window-seconds <N> [--limit N] [--apply]` inspects or initializes one bounded page of active legacy sources whose `next_discovery_at` is `NULL`. It is **dry-run by default** and requires `--apply` to persist changes; `--limit` defaults to 100 and is capped at 500. It computes deterministic per-source rollout offsets, skips inactive rows, and never auto-paginates.
- `python -m app.cli.check_worker_readiness` is a short-lived, read-only PostgreSQL/Alembic gate. It checks PostgreSQL connectivity and confirms the database is at revision `0009` or a compatible descendant whose ancestry includes `0009`; revision `0008` and older are rejected. It does not run migrations.
- `app.worker.celery_app` creates the JSON-serialized Celery app and routes `discovery.execute_claimed_source` to `settings.CELERY_DISCOVERY_QUEUE`. The result backend is disabled, task publishing/retries are not automatically retried, early acknowledgement is configured, and worker concurrency/prefetch are conservatively configured.
- `CeleryDispatchPublisher` sends the source UUID, claim token, and dispatch version as task arguments while supplying redacted `argsrepr` and safe `kwargsrepr`; the token is required for database claim consumption but must not appear in logs, summaries, results, or run metadata.
- The worker task validates the payload and obtains a PID-local process context and `DiscoveryWorkerBoundary`; the boundary invokes the existing `BoardDiscoveryService`/lease/ingestion lifecycle. Production `worker_process_init` remains a lightweight in-memory reset.
- Docker Compose defines a `discovery-worker` service. Its startup command runs `check_worker_readiness` before `exec`-ing the Celery worker. The worker consumes the configured queue; source selection/publication remains a separate dispatch CLI responsibility.
- The mandatory GitHub Actions workflow runs the integration suite on Linux with PostgreSQL 16, Redis 7, the built backend image, and an actual prefork worker container. Worker-container networking uses the runner's host network and the service containers' mapped loopback ports.

**WP3 integration verification (29 December 2026):** the required job **Mandatory discovery worker broker integration** succeeded for PR #1 and the post-merge push to `main`. The integration module contains 11 tests and the workflow rejects any skipped test result. It covers real dispatch/worker execution, duplicate delivery, acknowledgement-loss expiry/reclaim and fencing, reconciliation, child-side deterministic connector injection, built-in Celery log redaction, ambiguous broker failure, readiness refusal, and process/container child termination. The PR was merged as `b665e2b`.

This is not a public API. Recurring dispatch and bounded reconciliation are provided by the separate Phase 2.5.8 WP3 scheduler runtime; this internal capability adds no HTTP route. The transactional-outbox producer/dispatcher lifecycle remains unimplemented.

#### Phase 2.5.8 WP3 — Dedicated recurring scheduler runtime (internal runtime capability; complete at `4eeb9d7`)

`backend/app/cli/run_scheduler.py` starts `DiscoverySchedulerRuntime` from `backend/app/services/discovery_scheduler.py`. It is a long-lived process separate from the Celery worker and is not an HTTP endpoint.

- Startup verifies PostgreSQL connectivity/schema compatibility and broker readiness, then acquires the PostgreSQL session advisory-lock singleton through `SchedulerAdvisoryLock`. The process fails closed if readiness or lock ownership cannot be established.
- The recurring dispatch loop uses the existing due-aware `SourceDispatchService` and dispatch publisher. Provider-level pacing uses monotonic elapsed time, cold start waits a full configured admission interval, and the scheduler permits at most one outstanding work item per provider.
- A separate bounded reconciliation loop invokes `DiscoveryRunReconciliationService` on its configured interval and advances its cursor over scheduler cycles. The `reconcile_runs` CLI remains a one-page operator command; it does not automatically paginate itself.
- Docker Compose defines `discovery-scheduler` separately from `discovery-worker`, with startup readiness and graceful shutdown configuration. Deploy one scheduler instance in normal operation; the advisory lock is the fail-closed singleton safeguard.
- The runtime is not Celery Beat, introduces no queue, and registers no FastAPI route. Production-required polling/admission settings remain explicit configuration, not inferred defaults.

#### Phase 2.5.8 WP4 U0–U2 — Integration verification (test-only; U0/U1 `8528a16`, U2 `66137db`)

U0/U1 provide the isolated PostgreSQL/Redis integration harness and deterministic, network-free fake connector/barrier scenarios. U2 adds real-process tests that start the production scheduler CLI and a real Linux prefork worker against isolated PostgreSQL and Redis. The tests cover the successful persisted discovery path, terminal claim/lease/run state, next schedule persistence and no immediate redispatch, provider pacing/cold-start/no-catch-up behavior, one-outstanding-work-item admission/concurrency, bounded startup, graceful shutdown, and no orphan processes. The broker regression suite also guards against ambient `CELERY_BROKER_URL` redirecting the test publisher away from its isolated effective write broker. U0–U2 add no HTTP route, migration, production application source change, Celery Beat schedule, or outbox implementation. Failure/recovery integration (U3), CI extension (U4), operational configuration and docs closeout (U5), and evidence closeout (U6) remain pending.


### Current Phase 2 numbering

| Milestone | Scope                                                                                                                                     | Status                                                               |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| **2.1**   | ATS connector and discovery foundation: schema, provider adapters, normalization/classification, and geographic reference-data foundation | Complete                                                             |
| **2.2.1** | ATS URL resolver and request/response schemas                                                                                             | Complete                                                             |
| **2.2.2** | Targeted retrieval for Greenhouse, Lever, and Ashby                                                                                       | Complete                                                             |
| **2.2.3** | Job ingestion service and transactional persistence                                                                                       | Complete                                                             |
| **2.2.4** | Authenticated Jobs API                                                                                                                    | Implemented and verified                                             |
| **2.2.5** | End-to-end integration and regression                                                                                                     | Complete                                                             |
| **2.3**   | Initial Frontend Job Discovery Integration                                                                                                | Complete; `494e36e`                                                  |
| **2.3.1** | Frontend architecture and API integration foundation                                                                                      | Complete; `494e36e`                                                  |
| **2.3.2** | Manual ATS URL submission and ingestion feedback                                                                                          | Complete; `494e36e`                                                  |
| **2.3.3** | Persisted job catalogue and pagination                                                                                                    | Re-scoped to and complete in 2.4.1                                   |
| **2.3.4** | Job detail view and source information                                                                                                    | Re-scoped to and complete in 2.4.3                                   |
| **2.3.5** | Search, filters, and UI states                                                                                                            | Filters/states delivered in 2.4.1–2.4.2; free-text search deferred   |
| **2.3.6** | Frontend/backend integration regression                                                                                                   | Expanded regression complete in 2.4.4                                |
| **2.4.1** | Shared catalogue and responsive application shell                                                                                         | Complete; `78030ac`                                                  |
| **2.4.2** | Classification/provider filters and filter-aware pagination                                                                               | Complete; `39bedf8`                                                  |
| **2.4.3** | Frontend job dossier                                                                                                                      | Complete; `d205f6a`                                                  |
| **2.4.4** | Catalogue/dossier integration and regression                                                                                              | Complete; browser-verified                                           |
| **2.5**   | Automated Job Discovery & Ingestion                                                                                                       | In progress; recurring scheduler and successful scheduler-to-worker integration verified; failure recovery/CI/domain policy pending |
| **2.5.1** | ATS board-fetch and ingestion primitives                                                                                                  | Complete                                                                           |
| **2.5.2** | Manifest-driven source registry and synchronization CLI                                                                                   | Complete                                                                           |
| **2.5.3** | In-process board discovery, persistence, and `DiscoveryRun` telemetry                                                                     | Complete; `895c119`                                                                |
| **2.5.4** | Distributed source leases, grant fencing, and heartbeat lifecycle                                                                         | Complete; `34a3a88`                                                                |
| **2.5.5** | Production Composition: shared runtime composition, read-only discovery preview, and one-shot discovery CLI                                | Complete; `01b3ee9`, `f8ec267`, `e01bfdd`                                          |
| **2.5.6** | Operational Reliability: BaseException-safe cleanup, graceful CLI shutdown, stale-run reconciliation service and one-shot CLI               | Units 1–5 complete; `518d263`                                                      |
| **2.5.7.1** | Celery-independent process-local worker execution boundary                                                                                | Complete; `adc8537`                                                               |
| **2.5.7.2** | Durable source selection, dispatch claims, and dispatch-aware execution                                                                    | Complete; `b21d3d1`                                                               |
| **2.5.7.3 WP1** | Celery app, task, publisher, process context, lifecycle signals and settings                                                              | Complete; `5617ef2`                                                               |
| **2.5.7.3 WP2** | Operator dispatch and readiness CLIs                                                                                                         | Complete; `2032c9c`                                                               |
| **2.5.7.3 WP3** | Broker-backed worker integration and PostgreSQL runtime verification                                                                       | Complete; PR #1 merged as `b665e2b`; required Linux CI passed on 29 December 2026 |
| **2.5.8 WP2** | Due-aware source scheduling, migration `0009`, Retry-After integration, and bounded legacy schedule bootstrap CLI                         | Complete (`1938b16`); user-reported tests passed; updated WP2 Linux broker workflow validation remains pending |
| **2.5.8 WP3** | Dedicated scheduler runtime, PostgreSQL advisory-lock singleton, provider pacing and bounded reconciliation                                | Complete (`4eeb9d7`) |
| **2.5.8 WP4 U0/U1** | Isolated integration harness and deterministic fake connector/barrier scenarios                                                   | Complete (`8528a16`) |
| **2.5.8 WP4 U2** | Real scheduler-to-worker lifecycle, provider pacing/concurrency and graceful process-lifecycle integration tests                          | Complete (`66137db`); user-reported Linux Docker tests passed |
| **2.6**   | Candidate-job matching and relevance ranking                                                                                              | Planned                                                              |
| **2.7**   | Job alerts and notifications                                                                                                              | Planned                                                              |

Earlier notes used “2.3” for normalization/classification; the later consolidated roadmap grouped those foundation capabilities under 2.1 and used 2.3 for initial frontend integration. The original 2.3.1–2.3.6 breakdown was proposed and later re-baselined: 2.3.1–2.3.2 shipped in `494e36e`; catalogue/dossier/filter/regression work moved into the more detailed 2.4 plan. The entries above retain traceability without treating moved work as duplicate delivery.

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

Phase 2.2.4 adds `backend/app/api/v1/jobs.py` and mounts `/api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` in `backend/app/api/v1/router.py`. On 10 December 2026, `POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` were confirmed in the running application's `/api/v1/openapi.json`. `POST /api/v1/jobs/discover`, `GET /api/v1/jobs/sources`, and `POST /api/v1/jobs/sources` remain unregistered endpoints. Discovery is implemented as an in-process service and is accessible through the one-shot `app.cli.discover` operator CLI, not an HTTP endpoint.

## 3. Manual ATS URL Ingestion Status

The term **manual ATS URL ingestion** refers to submitting a supported Greenhouse, Lever, or Ashby posting URL. Its implementation is staged:

- **2.2.1 complete:** strict ATS URL resolution and request/response DTO definitions.
- **2.2.2 complete:** targeted provider retrieval for the resolved posting.
- **2.2.3 complete:** orchestration, normalization/classification integration, source/job/posting persistence, idempotency, and atomic rollback behavior (`JobIngestionService`).
- **2.2.4 implemented and verified (10 December 2026: 20 focused API tests, 566-test backend regression, live OpenAPI route inspection):** authenticated HTTP routes (`POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, `GET /api/v1/jobs/{job_id}`) and registration in the versioned router.
- **2.2.5 complete:** deterministic end-to-end integration tests using `httpx.MockTransport`, PostgreSQL concurrency and bounded-retry tests, and the 575-test full backend regression at the 11 December checkpoint. One user-run live manual-ingestion smoke test later succeeded; broad provider certification remains pending. Board-level discovery is implemented as an on-demand in-process service in Phase 2.5.3, with source lease/heartbeat coordination in Phase 2.5.4. Phase 2.5.5 adds shared runtime composition, read-only preview, and the one-shot `discover` CLI; Phase 2.5.6 Units 1–4 add lifecycle cleanup, graceful CLI shutdown, and the one-shot reconciliation service/CLI. WP3 subsequently added broker-backed Celery worker execution and Linux CI verification; the Compose `discovery-worker` service consumes the configured queue. Recurring dispatch scheduling, automatic reconciliation, and the transactional-outbox producer/dispatcher remain unimplemented. The initial frontend integration is Phase 2.3 (`494e36e`); the expanded catalogue, filters, and dossier are complete under Phase 2.4.1–2.4.4.

Generic JSON-LD `JobPosting` extraction, OpenGraph extraction, and arbitrary career-page scraping are not implemented by the supported-ATS resolver.

### Latest WP3 CI verification — 29 December 2026

| Check | Result |
| --- | --- |
| Required GitHub Actions job | **Mandatory discovery worker broker integration — succeeded** for PR #1 and the post-merge push to `main` |
| Mandatory integration module | **11 tests; all passed, no skips** (the workflow fails the job if a skip is reported) |
| Runtime environment | Ubuntu Linux runner; PostgreSQL 16 service, Redis 7 service, built backend image, real Celery prefork worker container |
| Required assertions | Dispatch/consume, duplicate delivery protection, acknowledgement-loss expiry and reclaim, dispatch-version/token fencing, stale-run reconciliation, redaction, ambiguous broker failure, readiness gate, and PID/container lifecycle |
| Merge | PR #1 merged into `main`; merge commit `b665e2b` |

This is CI evidence for the integration path, not a production deployment or a claim of recurring scheduled execution. It uses a deterministic test connector and makes no external ATS requests.

### Latest local backend verification — 28 December 2026

The user reported these runs used the isolated `jobsprint_test` database. The documentation assistant did not execute them.

- WP1 worker tests: **103 passed**.
- Dispatch/worker-boundary regression tests (SourceDispatchService, DiscoveryWorkerBoundary, DiscoveryRuntime): **96 passed, 7 skipped**.
- WP2 focused CLI tests: **44 passed, 2 warnings**.
- WP2 Python compilation passed for all four added files.
- General full backend regression: **1,330 passed, 27 skipped, 28 warnings in 492.63 seconds**. PostgreSQL-gated tests were skipped because this run did not have `JOBSPRINT_TEST_DATABASE_URL` configured.
- PostgreSQL integration subset: **25 passed, 1,332 deselected, 28 warnings in 25.34 seconds** against dedicated `jobsprint_test`.
- Live readiness smoke check returned `READINESS_OK revision=0008` against `jobsprint_test`.
- WP1 is `5617ef2`; WP2 is `2032c9c`; WP3 is merged in PR #1 at `b665e2b`.
- Migration head at that historical checkpoint was `0008`. WP1–WP3 added no public Jobs API routes; the route list remains unchanged.

### Phase 2.5.8 WP2 validation — 31 December 2026 (user-reported)

These results were reported by the user; the documentation author did not execute them. Migration `0008` → `0009` was verified only on isolated test infrastructure. `jobsprint_db` has not been migrated and remains at revision `0008`.

| Check | Result |
| --- | --- |
| Focused WP2 regression | **544 passed, 24 skipped** |
| Full non-integration backend regression | **1,402 passed, 5 skipped, 34 deselected** |
| PostgreSQL-marked regression | **34 passed** |
| Schedule overflow regression | **54 passed** |
| Migration `0008` → `0009` | **Successful on isolated test database** |
| Legacy bootstrap dry-run and apply | **Successful** |
| `git diff --check` | **Passed**, with only line-ending warnings |
| Latest WP2 Linux broker integration workflow | **Pending validation** against its exact latest version; new pre-`0009` compatibility check is not claimed to have passed |

The historical WP3 broker-integration verification above remains at revision `0008` and is not a claim about the updated WP2 workflow version.

### Phase 2.5.8 WP4 U2 integration verification — 2 January 2027 (user-reported)

The user supplied the implementation report and execution results; the documentation author did not execute these commands. The U2 tests ran through a Linux Docker runner on the Windows development host, using isolated PostgreSQL `jobsprint_test` at Alembic revision `0009` and isolated Redis DB 15. They used deterministic fake connector responses and made no external ATS calls.

| Test/check | Result |
| --- | --- |
| Real scheduler lifecycle module (`test_recurring_discovery_lifecycle.py`) | **4 passed, 2 warnings** |
| Existing broker integration suite (`test_worker_broker_integration.py`) with poison ambient broker URL | **12 passed, 2 warnings** |
| U0/U1 fake connector scenarios | **47 passed, 2 warnings** |
| PostgreSQL scheduler/advisory-lock suite | **6 passed, 2 warnings** |
| Selected unit/in-memory regression group | **423 passed, 2 warnings** |
| Isolated publisher broker-target guard | **1 passed, 11 deselected, 2 warnings** |
| Python compilation and `git diff --check` | Both passed; diff check exited `0` without output |

The four real scheduler lifecycle tests verify the successful source-to-worker path and persisted terminal state/schedule, prevention of immediate redispatch before the persisted deadline, provider cold-start pacing and no catch-up burst, one outstanding work item per provider while work is barrier-blocked, and bounded scheduler/worker startup and graceful shutdown without orphan processes. The broker-target guard sets a deliberately unreachable ambient `CELERY_BROKER_URL`, verifies the publisher's effective write connection points to isolated Redis DB 15, and records zero socket attempts to the poison endpoint. It does not establish a separate read-connection validation contract.

U2 made test-harness/integration-test changes only; production application source files were not changed. It did not run the repository-wide backend/frontend suite or add a CI workflow. U3 failure/crash recovery and U4 CI validation remain outstanding. These results do not re-verify the live OpenAPI schema; the last evidenced live schema inspection remains 10 December 2026. No public HTTP route was added by WP4.

### Historical regression evidence — 20 December 2026

The following results are retained as historical Phase 2.5.3–2.5.4 evidence, not as the latest results:

- Full backend suite: **823 passed, 0 failed, 18 warnings** (801.84s; process exit code `0`). The isolated PostgreSQL test database was supplied through `JOBSPRINT_TEST_DATABASE_URL`, so PostgreSQL-gated tests ran.
- Focused Phase 2.5.3–2.5.4 suite: **165 passed, 0 failed, 17 warnings** (373.46s; process exit code `0`), covering leases, ingestion compatibility, discovery service behavior, heartbeat/lifecycle tests, and PostgreSQL integration.
- The expired-lease takeover/stale-owner fencing PostgreSQL test also passed independently (**1 passed**, 1.36s) after correcting a test-session autobegin issue.
- Frontend lint, typecheck, and production build were last recorded as passing on 15 December 2026; they were not rerun as part of the backend-only Phase 2.5.4 commit.
- The Jobs API route list is unchanged. The latest evidenced live OpenAPI confirmation remains 10 December 2026; Phase 2.5.1–2.5.4 did not add or change HTTP routes.
- Commit `34a3a88` (`feat(discovery): add distributed source lease lifecycle`) was pushed to `origin/main` on 20 December 2026.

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
- Do not represent URL resolver DTOs or service-layer connector methods or operator CLIs as public HTTP endpoints.
- Discovery cleanup must preserve the original `BaseException` and fail closed on unknown/inconsistent cleanup or heartbeat liveness. Callers must use the attached `DiscoveryCleanupDisposition`, not exception text. Engine disposal requires both a permitting cleanup disposition and a fresh liveness check confirming no live service-owned heartbeat; otherwise dispose nothing and preserve the primary outcome.
- Stale-run reconciliation selects by run age but never treats age alone as abandonment. A matching active lease—including a lease kept alive by a heartbeat while the main execution thread is stuck—must be deferred, not reclaimed. Uncertain lease/fencing state fails closed; a stale worker must not overwrite a successor execution. Reconciliation never releases leases and never updates source-health fields. For a matching expired/released lease generation, it may atomically update only `JobSource.next_discovery_at` and `schedule_failure_count`.
- Reconciliation is a manual, operator-triggered, state-changing one-shot operation over a bounded page. It does not automatically follow `next_cursor`, schedule future reconciliation invocations, or recover live-but-stuck executions; its only retry-scheduling effect is the guarded schedule update for a matching expired/released lease generation described above. There is no automatic posting closure or reopening.
- Due-aware scheduling uses database time and never substitutes an application wall clock for dispatch eligibility. `next_discovery_at = NULL` on legacy rows means "not yet schedulable until explicitly bootstrapped", not "immediately due"; newly registered or explicitly reactivated sources receive an immediately due database-clock schedule.
- Legacy schedule bootstrap is read-only by default. Do not pass `--apply` until the dry-run page, provider distribution, and rollout spread window have been reviewed. Schedule deadline calculations are capped at the maximum representable timezone-aware UTC datetime; accepted extreme delays must not overflow finalization.
- Worker readiness requires migration `0009` or a compatible descendant. The updated WP2 broker workflow, including the pre-`0009` compatibility check, remains pending validation against its exact latest version.

## 7. Related Documentation

- `README.md` — setup, project progress, milestones, tests, and GeoNames snapshot.
- `docs/ARCHITECTURE.md` — services, data model, identity rules, transaction boundaries, and current implementation limits.
