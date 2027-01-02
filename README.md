# JobSprint — Autonomous AI Job Search & Application Agent

JobSprint is a personal AI job-search and recruitment pipeline platform built around deterministic job normalization, explainable eligibility classification, multi-source job discovery, provenance-aware data, and human approval for consequential application actions.

The repository is developed in dependency-ordered phases. This README distinguishes implemented service-layer capabilities, database foundations, runtime-verified HTTP APIs, and work that is still planned. A schema, DTO, or connector is not described as a working end-to-end feature unless its complete path has been implemented and verified.

## Current Project Status

**Documentation snapshot:** 2 January 2027

**Current `main` / `origin/main` baseline:** `66137db` — `test(discovery): verify recurring scheduler lifecycle`. The commit was pushed to `origin/main` on 2 January 2027; the user-confirmed push output shows local `main` and `origin/main` at the same commit.

**Phase 2.5.7.3 status:** WP1 — Celery Worker Foundation (`5617ef2`), WP2 — Operator Dispatch CLI and Worker Readiness CLI (`2032c9c`), and WP3 — broker-backed worker integration/runtime verification are complete. WP3 was merged through PR #1 as `b665e2b` on 29 December 2026. This remains the historical merge baseline for the 2.5.7.3 workstream; it is not the current repository HEAD.

**Recent backend discovery milestones:** Phase 2.5.6 Units 1–4 are `875e498`, `ddcf865`, `0e1d164`, and `154663c`; Unit 5 is complete at `518d263`; test-infrastructure commit `5a2e1d7` remains separate. Phase 2.5.7.1 is `adc8537` (Celery-independent worker execution boundary), 2.5.7.2 is `b21d3d1` (durable source selection/dispatch), and Phase 2.5.7.3 WP1/WP2/WP3 are `5617ef2`, `2032c9c`, and `b665e2b`. Phase 2.5.8 WP2 adds due-aware schedules (`1938b16`), WP3 adds the dedicated scheduler runtime (`4eeb9d7`), and WP4 U0/U1/U2 integration work is recorded in `8528a16` and `66137db`.

**Recent frontend milestones:** `78030ac` (catalogue), `39bedf8` (filters), `d205f6a` (dossier), and `19fd2a2` (authentication resilience). Earlier backend discovery milestones remain `895c119` (in-process board discovery) and `34a3a88` (distributed source lease lifecycle).

**Latest repository Alembic revision:** `0009` — `0008_add_source_dispatch_claims_and_eligibility.py` adds dispatch eligibility metadata and durable source dispatch claims, and `0009_add_due_aware_source_scheduling.py` adds durable due-aware discovery scheduling fields to `JobSource`. This is the schema revision used by the isolated WP4 integration database. The user-reported application database `jobsprint_db` remained at revision `0008` and was not migrated as part of WP2/WP4 verification.

**Latest user-reported backend verification (28 December 2026):**

- **WP1 worker-focused verification:** 103 new worker tests passed.
- **Dispatch/worker-boundary regression tests (SourceDispatchService, DiscoveryWorkerBoundary, DiscoveryRuntime):** 96 passed and 7 skipped.
- **WP2 focused verification:** 44 passed, 2 warnings, using `docker compose exec backend pytest -q tests/test_cli_dispatch_sources.py tests/test_cli_check_worker_readiness.py`.
- **WP2 Python compilation:** passed for all four WP2 files with `python -W error -m py_compile`.
- **General full backend regression:** 1,330 passed, 27 skipped, 28 warnings in 492.63 seconds. This run did not have `JOBSPRINT_TEST_DATABASE_URL` configured, so PostgreSQL-gated tests were skipped.
- **PostgreSQL integration subset:** 25 passed, 1,332 deselected, 28 warnings in 25.34 seconds with `pytest -q -m pg -rs` against dedicated `jobsprint_test`.
- **Live readiness smoke:** `check_worker_readiness` returned `READINESS_OK revision=0008` against `jobsprint_test`.

**WP3 Linux broker-integration verification (29 December 2026):**

- The required GitHub Actions job **Mandatory discovery worker broker integration** succeeded for the WP3 pull request and the subsequent push-triggered run on `main`.
- The successful job built the backend worker image, migrated isolated PostgreSQL databases (`jobsprint_test` at revision `0008` and a separate pre-`0008` database), started Redis, and ran the mandatory integration module using the real Linux Docker/prefork worker path.
- The integration module contains 11 test cases. The workflow explicitly fails if the module reports skipped tests; the successful run therefore validates the complete module rather than a skipped Linux-only scenario.
- Coverage includes real dispatch/worker execution, duplicate delivery, acknowledgement-loss and claim reclaim/fencing, stale-run reconciliation, test-only child-side fake connector injection, publisher/log redaction, ambiguous broker failure, readiness gating, and process/container child termination.
- PR #1 was merged into `main` as `b665e2b`; the post-merge push-triggered Actions check also displayed a successful result.
- At the 29 December 2026 checkpoint, this verified the broker/worker integration in CI, not a production deployment, recurring scheduler, live-provider certification, or exactly-once broker delivery. The separate recurring scheduler was added later in Phase 2.5.8 WP3 (`4eeb9d7`).

**Current Phase 2.5.8 WP2 due-aware source scheduling validation (31 December 2026, user-reported; documentation author did not execute these runs):**

- **Focused WP2 regression:** 544 passed, 24 skipped.
- **Full non-integration backend regression:** 1,402 passed, 5 skipped, 34 deselected.
- **PostgreSQL-marked regression:** 34 passed against isolated test infrastructure.
- **Schedule overflow regression:** 54 passed.
- **Migration `0008` → `0009`:** successful on an isolated test database.
- **Legacy bootstrap dry-run and apply:** successful.
- **`git diff --check`:** passed, with only line-ending warnings.
- **WP2 Linux broker integration workflow:** the newly updated workflow has not yet been validated against its exact latest version. Its new pre-`0009` compatibility check is **pending verification** and is not claimed to have passed.
- **Database safety:** `jobsprint_db` has not been migrated by WP2. It remains at revision `0008` and must remain untouched; migration `0009` was verified only on isolated test databases.

The WP3 Linux broker-integration verification above remains historical evidence at revision `0008`; it is not verification of the latest WP2 workflow revision.


**Phase 2.5.8 WP3 scheduler runtime and WP4 U0–U2 verification (2 January 2027, user-reported; documentation author did not execute these runs):**

- **Scheduler runtime implementation:** commit `4eeb9d7` (`feat(discovery): add dedicated scheduler runtime`) adds the long-lived `python -m app.cli.run_scheduler` process, PostgreSQL session advisory-lock singleton ownership, recurring provider dispatch admission, and bounded recurring reconciliation. Docker Compose defines the `discovery-scheduler` service separately from `discovery-worker`.
- **WP4 U0/U1:** the isolated integration harness and deterministic fake connector/barrier scenarios were completed and pushed in `8528a16`.
- **WP4 U2:** real scheduler → due-aware dispatch/claim → isolated Redis/Celery → Linux prefork worker → PostgreSQL persistence/finalization was exercised in a Linux Docker runner using isolated `jobsprint_test` at revision `0009` and isolated Redis DB 15. The tests use deterministic fake ATS responses and make no external ATS calls.
- **Recurring lifecycle tests:** **4 passed, 2 warnings**. They cover the successful scheduler-driven discovery path, next-deadline persistence and suppression of immediate redispatch, provider cold-start pacing/no catch-up burst, one outstanding work item per provider under a barrier, and bounded startup/graceful shutdown with no orphan worker/scheduler processes.
- **Broker integration regression:** **12 passed, 2 warnings**. This includes the broker isolation regression. With a deliberately invalid ambient `CELERY_BROKER_URL` poison value, the publisher's effective write connection resolved to the isolated Redis DB 15 target and the socket guard recorded no attempt to connect to the poison endpoint.
- **Other regression evidence:** U0/U1 fake connector scenarios **47 passed, 2 warnings**; PostgreSQL scheduler/advisory-lock suite **6 passed, 2 warnings**; the selected unit/in-memory regression group **423 passed, 2 warnings**. The isolated broker-target regression alone reported **1 passed, 11 deselected, 2 warnings**.
- **Static checks:** Python compilation for the three affected integration-test files passed; `git diff --check` exited `0` with no output.
- **Scope boundary:** U2 changed test harness/integration-test code only; no production application source files changed. The U2 commit is `66137db` and was pushed to `origin/main`. No repository-wide backend/frontend suite or WP4 CI workflow was run as part of this U2 report. U3 failure/crash recovery, U4 CI extension, U5 operational configuration closeout, and U6 final evidence closeout remain pending.
- **Isolation note:** final remediation runs used only isolated PostgreSQL/Redis test resources; the final isolated Redis DB 15 key count was `0`. The preliminary broker-isolation incident and its targeted cleanup are retained in the implementation report, not described as product behavior here.

**Earlier Phase 2.5.6 verification (recorded in the previous documentation snapshot; exact execution date not recorded).**

- **Full backend regression:** **1,100 passed, 0 failed, 0 skipped, 20 non-fatal warnings**.
- **Focused Unit 4 tests (stale-run reconciliation service and CLI):** **60 passed, 0 failed, 0 skipped, 3 non-fatal warnings**.

**Historical verification (20 December 2026, retained):** full backend regression **823 passed, 0 failed, 18 warnings** (801.84s), with PostgreSQL-gated tests enabled against isolated `jobsprint_test`; focused Phase 2.5.3–2.5.4 suite **165 passed, 0 failed, 17 warnings** (373.46s). These figures are historical and are not the latest Phase 2.5.6 results.

**Latest frontend validation (15 December 2026):** `npm run lint`, `npm run typecheck`, and `npm run build` passed after the authentication-resilience changes. The production build compiled the catalogue and dossier routes successfully. The build continues to emit a non-failing Next.js 16.5.1 warning that React 18 support is deprecated and React 19 is required before Next.js 17.

**PostgreSQL concurrency and bounded-retry tests:** passed.

**Authentication outage/recovery verification (15 December 2026):** when the backend was stopped, the frontend displayed the session-unavailable panel, preserved the stored token, and did not redirect the user to login. After the backend restarted, the panel Retry action restored the session without requiring a page refresh or re-login.

**Phase 2.4.4 browser pagination verification (15 December 2026):** tested against an isolated PostgreSQL database containing 25 synthetic jobs; page 1 displayed 20 jobs and page 2 displayed 5. The development database was not used for synthetic seeding.

**Focused URL-resolver and ATS-targeted-retrieval tests:** 133 passed.

**Focused Phase 2.2.4 Jobs API tests (10 December 2026):** 20 passed, 0 failed, 2 warnings.

**Live OpenAPI inspection (10 December 2026):** `POST /api/v1/jobs/manual`, `GET /api/v1/jobs`, and `GET /api/v1/jobs/{job_id}` were confirmed in the running application's `/api/v1/openapi.json`.

**Imported geographic reference rows:** 230,814 (252 countries + 3,865 Admin1 subdivisions + 226,697 populated places).

On 10 December 2026, the backend image was rebuilt and the backend container started successfully. The 566-pass full backend regression at that checkpoint included the Phase 2.2.4 Jobs API tests, whose manual-ingestion endpoint tests use a stub ingestion service.

At the 11 December 2026 Phase 2.2.5 checkpoint, deterministic end-to-end integration testing, PostgreSQL concurrency/bounded-retry testing, and a 575-passed full backend regression were completed. The deterministic E2E tests use `httpx.MockTransport`. A later user-run live manual-ingestion smoke test against one supported ATS posting succeeded, including idempotent duplicate handling; this is not broad provider-wide certification.

### Completed and verified

- **Phase 1 — Platform foundation:** Docker Compose development stack, PostgreSQL schema, authentication, candidate profile, resume ingestion/versioning, structured extraction, and dashboard foundation.
- **Phase 2.1 — ATS discovery and data foundation:** job/source data model and migrations; Greenhouse, Lever, and Ashby connector adapters; provider-independent normalization; deterministic entry-level classification; and GeoNames reference-data foundations/imports.
- **Phase 2.1 geographic reference data:** 252 country rows, 3,865 Admin1 subdivision rows, and 226,697 populated-place rows imported and independently verified (230,814 total).
- **Phase 2.1 Admin2 audit safety:** a read-only Admin2/district audit was completed. Automatic district insertion and automatic city re-parenting remain disabled; the audit is not an Admin2 import.
- **Phase 2.2.1 — URL resolver and request/response schemas:** strict ATS URL resolution for Greenhouse, Lever, and Ashby, plus Pydantic ingestion request/response DTOs. The resolver test module has 59 passing tests.
- **Phase 2.2.2 — Targeted ATS connector retrieval:** direct Greenhouse and Lever posting retrieval and exact canonical-URL lookup through Ashby's public board API. Targeted retrieval tests plus URL-resolver tests total 133 passing tests.
- **Phase 2.2.3 — Job ingestion service and transactional persistence:** `JobIngestionService` implemented and verified (20/20 focused tests; 546/546 backend suite at the Phase 2.2.3 checkpoint).
- **Phase 2.2.4 — Authenticated Jobs API:** implemented and verified through 20/20 focused API tests, the 566-pass backend regression at that checkpoint, and live OpenAPI route inspection on 10 December 2026.
- **Phase 2.2.5 — End-to-end integration and regression:** deterministic end-to-end tests use `httpx.MockTransport`; PostgreSQL concurrency and bounded-retry tests passed. A user-run live manual-ingestion smoke test against one supported ATS posting succeeded, including idempotent duplicate handling. This is a single smoke test, not broad provider-wide certification.
- **Phase 2.3 — Frontend Job Discovery Integration:** the initial frontend architecture/API integration and manual ATS URL submission flow were delivered and pushed in `494e36e`. The original proposed 2.3.3–2.3.6 catalogue, dossier, filters/search, and broader regression scope was subsequently expanded and re-baselined under Phase 2.4; see the sub-phase mapping below.
- **Phase 2.4.1 — Shared job catalogue and responsive application shell:** complete and pushed in `78030ac`; shared catalogue, 20-item backend pagination, reusable job cards, loading/error/empty/out-of-range states, and responsive navigation.
- **Phase 2.4.2 — Catalogue filters:** complete and pushed in `39bedf8`; classification/provider filters, combined filtering, reset behavior, page reset on filter changes, and filter retention while navigating pages.
- **Phase 2.4.3 — Job dossier:** complete and pushed in `d205f6a`; detail view backed by `GET /api/v1/jobs/{job_id}`, safe plain-text description rendering, validated external URLs, source postings, and loading/error/not-found handling.
- **Phase 2.4.4 — Integration and regression:** browser-verified on 15 December 2026. Manual ingestion/duplicate refresh, filters, combined filters, reset/no-match behavior, dossier navigation, invalid/missing IDs, responsive layouts, and real browser pagination against 25 synthetic rows were tested.
- **Authentication resilience:** implemented and pushed in `19fd2a2`; network/server unavailability no longer clears the local token or falsely signs the user out. A dedicated session-unavailable panel and retry path were runtime-verified.
- **Phase 2.5.1 — ATS board-fetch foundation:** complete; Greenhouse, Lever, and Ashby expose board-posting retrieval through `fetch_postings()`, with connector retry/backoff behavior and deterministic normalization/classification primitives.
- **Phase 2.5.2 — Source registry:** complete and pushed before `895c119`; manifest-driven source validation/synchronization and the `sync_sources` CLI are implemented.
- **Phase 2.5.3 — In-process board discovery:** complete and pushed in `895c119`; `BoardDiscoveryService` fetches active registered boards, persists per-source `DiscoveryRun` telemetry, and ingests each posting independently through `JobIngestionService`.
- **Phase 2.5.4 — Distributed source execution coordination:** complete and pushed in `34a3a88`; discovery uses `SourceExecutionLeaseService` for acquisition, renewal, grant validation/fencing, and safe release, with a heartbeat lifecycle and run-only fallback for terminal/cleanup failures.
- **Phase 2.5.5 — Production composition:** complete; `discovery_runtime.py` wires one shared `SourceExecutionLeaseService` into discovery and ingestion, `preview_discovery()` adds a read-only eligibility preview, and `app.cli.discover` provides an explicitly invoked one-shot discovery CLI (`SOURCE_UUID` or `--all`, optional `--dry-run`). No scheduler or dedicated worker was introduced by Phase 2.5.5; the dedicated scheduler and worker arrived in later milestones.
- **Phase 2.5.6 Units 1–5 — Operational reliability:** complete and pushed. Units 1–4 add cleanup/disposition, graceful CLI shutdown, stale-run reconciliation service, and the one-shot reconciliation CLI; Unit 5 documentation and regression recording is complete at `518d263`.
- **Phase 2.5.7.1 — Worker execution boundary:** complete and pushed in `adc8537532fd3f5a6646551cb3bf0bf0c4e6af0e`; it is Celery-independent and provides lazy process-local runtime reuse, non-blocking one-source-at-a-time admission, sanitized summaries, fail-closed cleanup behavior, heartbeat liveness verification, and `may_dispose_engine()` as a safety gate.
- **Phase 2.5.7.2 — Source selection and dispatch:** complete and pushed in `b21d3d1beef2878674fb00c67e8cd98fddbd8e52`; it adds `SourceDispatchService`, durable dispatch claims, fair eligible-source selection, dispatch versioning/fencing, and dispatch-aware execution through `DiscoveryWorkerBoundary`. Migration `0008` belongs to this milestone.
- **Phase 2.5.7.3 WP1 — Celery worker foundation:** complete in `5617ef2`; it introduced the Celery application, dispatch publisher, discovery task, PID-safe process context, lightweight lifecycle signal receivers, and worker configuration. WP1 alone was foundation code; WP3 subsequently connected and verified the real broker-backed execution path in Linux CI.
- **Phase 2.5.7.3 WP2 — Operator dispatch and readiness:** complete in `2032c9c`; `dispatch_sources` is a one-shot dispatch CLI and `check_worker_readiness` is a read-only PostgreSQL/Alembic startup gate. It does not provide scheduling or HTTP endpoints.
- **Phase 2.5.7.3 WP3 — Broker-backed worker integration:** complete and merged in PR #1 (`b665e2b`). The required Linux GitHub Actions job passed with a real Redis broker, PostgreSQL test databases, the built worker image, and an actual prefork worker container. The integration suite verifies claim consumption, duplicate delivery protection, acknowledgement-loss recovery, fencing, reconciliation, readiness gating, and redaction.
- **Phase 2.5.8 WP2 — Due-aware source scheduling:** complete at `1938b16` with migration `0009`; `JobSource.next_discovery_at` and `schedule_failure_count` drive due-aware dispatch, success intervals, capped failure backoff, valid provider `Retry-After` guidance, and reconciliation schedule updates. A bounded legacy bootstrap CLI is dry-run by default and requires `--apply` to persist schedules. Worker readiness requires revision `0009` or a valid descendant. WP2 itself did not add the scheduler process, Celery Beat, a new dispatch queue, or public HTTP routes.
- **Phase 2.5.8 WP3 — Dedicated scheduler runtime:** complete at `4eeb9d7`; `python -m app.cli.run_scheduler` runs recurring due-aware provider dispatch and bounded reconciliation under a PostgreSQL session advisory-lock singleton, with provider-level monotonic pacing and one outstanding work item per provider. Docker Compose defines a separate `discovery-scheduler` service. This is the existing application scheduler, not Celery Beat.
- **Phase 2.5.8 WP4 U0/U1 — Integration safety harness and deterministic scenarios:** complete and pushed in `8528a16`; adds isolated PostgreSQL/Redis test harness support and deterministic, network-free fake connector/barrier scenarios.
- **Phase 2.5.8 WP4 U2 — Real scheduler-to-worker lifecycle integration:** complete and pushed in `66137db`; exercises the actual scheduler process, isolated Redis/Celery publication, Linux prefork worker, fenced persistence/finalization, provider pacing/concurrency, and graceful process lifecycle. Test-only changes; no production application source files were modified. U3–U6 remain outstanding.
- **Documentation/API boundary:** Phases 2.3, 2.4, authentication resilience, and Phase 2.5.1–2.5.6 Units 1–5 did not add backend HTTP routes or database migrations. Migration `0008` was introduced by Phase 2.5.7.2 and migration `0009` by Phase 2.5.8 WP2. The Phase 2.5.8 scheduler runtime and WP4 tests also added no public HTTP routes; the Jobs API remains the three routes last evidenced in live OpenAPI on 10 December 2026.

### Current milestone and remaining work

- **Phase 2.1:** complete — ATS connectors, schema, normalization/classification, and geographic reference-data foundation.
- **Phase 2.2.1–2.2.5:** complete — supported ATS URL resolution, targeted retrieval, ingestion service, authenticated Jobs API, and deterministic/DB integration regression.
- **Phase 2.3:** complete for the initial frontend integration and manual submission scope (`494e36e`). Its original proposed sub-phases 2.3.3–2.3.6 were moved into the more detailed Phase 2.4 delivery plan, not silently dropped; their delivery mapping is documented below.
- **Phase 2.4.1–2.4.4:** complete — catalogue, filters, dossier, and browser-verified integration/regression.
- **Phase 2.5.1–2.5.4:** complete — ATS board-fetch primitives, manifest-driven source registry/CLI, in-process board discovery, and distributed source execution leases with heartbeat/fencing.
- **Phase 2.5.5:** complete — shared runtime composition, read-only discovery preview, and one-shot discovery CLI.
- **Phase 2.5.6 Units 1–5:** complete — BaseException-safe cleanup, graceful CLI shutdown, stale-run reconciliation service/CLI, and documentation/regression record.
- **Current repository baseline:** `66137db` on `main` and `origin/main`; the earlier WP3 merge baseline is `b665e2b`.
- **Phase 2.5.7.3:** WP1, WP2, and WP3 are complete. Docker Compose defines the `discovery-worker` service, and the real Linux prefork broker/worker path passed the required historical GitHub Actions job at revision `0008`.
- **Phase 2.5.8 WP2:** complete — migration `0009`, due-aware source selection, schedule finalization, capped failure backoff, `Retry-After` handling, and bounded legacy schedule bootstrap. The updated WP2 Linux broker workflow revision remains pending verification; the user-reported local checks are recorded above.
- **Phase 2.5.8 WP3:** complete at `4eeb9d7` — the dedicated `discovery-scheduler` runtime repeatedly dispatches due work and runs bounded reconciliation. It uses PostgreSQL advisory-lock singleton ownership, per-provider monotonic pacing, and one outstanding work item per provider. It is not Celery Beat and adds no queue or HTTP route.
- **Phase 2.5.8 WP4:** U0/U1 and U2 are complete and pushed (`8528a16`, `66137db`). U2 verifies the successful real scheduler-to-worker lifecycle and normal process shutdown in isolated Linux integration tests. U3 failure/recovery, U4 CI extension, U5 operational configuration closeout, and U6 evidence closeout remain pending.
- **Phase 2.5 remains in progress.** A recurring scheduler runtime and Compose service now exist, and the successful end-to-end path has been integration-tested. This is not evidence of a production rollout or live-provider certification. Failure/backoff/crash/outage recovery still needs U3 integration coverage; the WP4 CI extension and final evidence pack are not yet complete. The transactional-outbox table exists, but its producer/dispatcher lifecycle is not operational. A live heartbeat can continue renewing a lease while the main execution thread is stuck; reconciliation must defer that active lease rather than claim it is abandoned.
- **Remaining Phase 2.5 domain work:** evidence-based posting availability/closure policy, repeatable live-provider verification, and any separately approved outbox lifecycle.
- **Phase 2.6:** candidate-job matching and relevance ranking — planned.
- **Phase 2.7:** job alerts and notifications — planned.
- **Later:** application preparation/tracking and human-approved application automation — planned; automatic submission is not implemented.
- **Remaining geographic work:** GeoNames alternate-name import, authoritative ISO 3166-2 crosswalk verification, broader location-string resolution/ambiguity handling, and a separately authorized Admin2 policy.
- **External ATS verification:** one user-run live manual-ingestion smoke test succeeded. WP4 U0–U2 uses deterministic fake connector responses; repeatable live-provider reliability/rate-limit checks remain outstanding.

> **Status rule:** schedule fields alone do not cause polling: the long-running `discovery-scheduler` runtime is the component that initiates recurring dispatch and bounded reconciliation. That runtime and the `discovery-worker` service are implemented and the successful path has been tested in an isolated Linux integration environment, but no production rollout or live ATS certification is claimed. There is no Celery Beat schedule, new dispatch queue, or operational transactional-outbox producer/dispatcher. `closed_at IS NULL` is not proof that a job is currently open.

## Phase numbering and roadmap

The canonical sequence below preserves the frontend integration milestone **2.3** and its originally proposed sub-phases. Earlier 7 December working notes temporarily used “2.3” for normalization/classification; the later consolidated roadmap grouped normalization/classification into **2.1** and formally used **2.3** for Frontend Job Discovery Integration. The 2.3 sub-phase breakdown was initially a proposal (the source notes explicitly described its numbers as proposed); when the 2.3 integration was closed at `494e36e`, the remaining catalogue/dossier/filter/regression work was refined into the four implementation sub-phases of **2.4**. The mapping below preserves that history without counting the same delivery twice.

| Milestone | Scope                                                                                                                                         | Status                                                                                                           |
| --------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| **2.1**   | ATS connector and discovery foundation: data model, provider adapters, normalization/classification, and geographic reference-data foundation | Complete                                                                                                         |
| **2.2.1** | ATS URL resolver and ingestion request/response schemas                                                                                       | Complete                                                                                                         |
| **2.2.2** | Targeted retrieval for Greenhouse, Lever, and Ashby                                                                                           | Complete                                                                                                         |
| **2.2.3** | Job ingestion service and transactional persistence                                                                                           | Complete                                                                                                         |
| **2.2.4** | Authenticated Jobs API                                                                                                                        | Implemented and verified                                                                                         |
| **2.2.5** | End-to-end integration and regression testing                                                                                                 | Complete                                                                                                         |
| **2.3**   | Frontend Job Discovery Integration (initial frontend/API integration and manual submission)                                                   | Complete; pushed in `494e36e`                                                                                    |
| **2.3.1** | Frontend architecture and API integration foundation                                                                                          | Complete (`494e36e`)                                                                                             |
| **2.3.2** | Manual ATS URL submission and ingestion feedback                                                                                              | Complete (`494e36e`)                                                                                             |
| **2.3.3** | Persisted job catalogue and pagination                                                                                                        | Delivered in revised Phase 2.4.1 (`78030ac`)                                                                     |
| **2.3.4** | Job detail view and source information                                                                                                        | Delivered in revised Phase 2.4.3 (`d205f6a`)                                                                     |
| **2.3.5** | Search, filters, and loading/empty/error states                                                                                               | Filters/states delivered in Phase 2.4.1–2.4.2; free-text search deferred because the API has no search parameter |
| **2.3.6** | Frontend/backend integration regression                                                                                                       | Expanded regression delivered in Phase 2.4.4; initial 2.3 smoke checks were recorded with `494e36e`              |
| **2.4.1** | Shared frontend catalogue and responsive application shell                                                                                    | Complete (`78030ac`)                                                                                             |
| **2.4.2** | Classification/provider filters and filter-aware pagination                                                                                   | Complete (`39bedf8`)                                                                                             |
| **2.4.3** | Frontend job dossier                                                                                                                          | Complete (`d205f6a`)                                                                                             |
| **2.4.4** | Catalogue/dossier integration and browser regression                                                                                          | Complete; browser-verified 15 December 2026                                                                      |
| **2.5**   | Automated Job Discovery & Ingestion                                                                                                           | **In progress** — scheduler runtime and successful scheduler-to-worker lifecycle verified; recovery/CI/domain policy remain |
| **2.5.1** | ATS board-fetch and ingestion primitives                                                                                                      | Complete                                                                                                         |
| **2.5.2** | Manifest-driven source registry and synchronization CLI                                                                                       | Complete                                                                                                         |
| **2.5.3** | In-process board discovery, per-posting persistence, and `DiscoveryRun` telemetry                                                             | Complete; pushed in `895c119`                                                                                    |
| **2.5.4** | Distributed source execution leases, grant fencing, and heartbeat lifecycle                                                                   | Complete; pushed in `34a3a88`                                                                                    |
| **2.5.5** | Shared runtime composition, read-only discovery preview, and one-shot discovery CLI                                                           | Complete (`01b3ee9`, `f8ec267`, `e01bfdd`)                                                                       |
| **2.5.6** | Operational reliability: BaseException-safe cleanup, graceful CLI shutdown, stale-run reconciliation service and one-shot CLI                 | Complete; Units 1–5, including `518d263`                                                                         |
| **2.5.7.1** | Celery-independent process-local worker execution boundary                                                                              | Complete (`adc8537`)                                                                                             |
| **2.5.7.2** | Durable source selection, dispatch claims, and dispatch-aware execution                                                                  | Complete (`b21d3d1`)                                                                                             |
| **2.5.7.3 WP1** | Celery worker foundation: app, task, publisher, process context, lifecycle signals, and worker settings                                  | Complete (`5617ef2`)                                                                                             |
| **2.5.7.3 WP2** | Operator dispatch CLI and worker readiness CLI                                                                                            | Complete (`2032c9c`)                                                                                             |
| **2.5.7.3 WP3** | Broker-backed worker integration and runtime verification                                                                                | Complete; merged in PR #1 (`b665e2b`), Linux CI passed on 29 December 2026                                       |
| **2.5.8 WP2** | Due-aware source scheduling, migration `0009`, Retry-After integration, and bounded legacy schedule bootstrap CLI                             | Complete (`1938b16`); user-reported checks passed; updated WP2 Linux broker workflow validation remains pending |
| **2.5.8 WP3** | Dedicated recurring scheduler runtime, advisory-lock singleton, provider pacing, and bounded reconciliation                                    | Complete (`4eeb9d7`) |
| **2.5.8 WP4 U0/U1** | Isolated integration harness and deterministic fake connector/barrier scenarios                                                    | Complete (`8528a16`) |
| **2.5.8 WP4 U2** | Real scheduler-to-worker happy-path, pacing/concurrency, and graceful process-lifecycle integration tests                                 | Complete (`66137db`); user-reported Linux Docker tests passed |
| **2.6**   | Candidate-job matching and relevance ranking                                                                                                  | Planned                                                                                                          |
| **2.7**   | Job alerts and notifications                                                                                                                  | Planned                                                                                                          |
| **Later** | Human-approved application automation                                                                                                         | Planned                                                                                                          |

GeoNames dataset and importer details are supporting workstreams within the Phase 2.1 foundation. The old “Phase 2.3 normalization/classification” label is retained only as historical numbering; it is not a second active 2.3 milestone.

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

The current migration head is recorded as `0009`. Migration `0008_add_source_dispatch_claims_and_eligibility.py` belongs to Phase 2.5.7.2 and adds `dispatch_eligible_at` to source records plus the durable `source_dispatch_claims` table for broker-independent dispatch claims. It follows `0007`; Phase 2.5.7.3 WP1–WP3 required no additional migration. Migration `0009_add_due_aware_source_scheduling.py` belongs to Phase 2.5.8 WP2 and adds nullable `JobSource.next_discovery_at` plus non-null `JobSource.schedule_failure_count` (default `0`, constrained nonnegative) and a due-source index. Existing rows remain with `next_discovery_at = NULL` until explicitly bootstrapped; no legacy deadline is backfilled by the migration. The worker runtime is present in Docker Compose and its historical WP3 broker-backed execution path was CI-validated at revision `0008`; validation of the latest WP2 integration workflow is pending. The separate existence of the transactional-outbox table does not mean an outbox producer/dispatcher is operational. Recurring source dispatch and reconciliation are provided by the separate Phase 2.5.8 WP3 scheduler runtime.

#### ATS connector adapters

The provider connector layer uses `BaseConnector`, `RawJobPosting`, and `ConnectorSourceConfig`.

- **Greenhouse:** public job-board discovery, individual posting retrieval, and board metadata retrieval.
- **Lever:** public postings API support for global and EU regions, pagination, compensation parsing, and individual posting retrieval.
- **Ashby:** public job-board retrieval and exact canonical posting URL lookup. Ashby records may have `external_job_id = None`; the model permits this and canonical URL is the alternative posting identity.

The adapters are service-layer components, not HTTP endpoints. The Phase 2.5.3 `BoardDiscoveryService` orchestrates board-level retrieval and persistence in-process and is also invoked through the WP3 Celery worker boundary. There is still no public bulk-discovery HTTP route. Recurring dispatch is handled internally by the Phase 2.5.8 WP3 scheduler runtime. The separate manual-ingestion HTTP flow and frontend catalogue are described in Phases 2.2–2.4. WP3 CI uses a deterministic fake connector; broad live-provider certification remains pending.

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
- Historical full backend regression at the 11 December 2026 checkpoint: 575 passed, 0 failed, 3 warnings. Later backend verification is recorded in the current status and verification sections above; this 11 December figure is historical.

A single user-run live manual-ingestion smoke test against a supported ATS posting succeeded, including idempotent duplicate handling; broad external-provider certification is not claimed. In-process board discovery is implemented in Phase 2.5.3, and WP3 later added the broker-backed worker execution path. Recurring dispatch scheduling and background orchestration remain outstanding. The initial frontend integration is Phase 2.3; the expanded catalogue/dossier delivery is Phase 2.4.

### Phase 2.3 — Frontend Job Discovery Integration (initial milestone; complete)

The initial frontend integration was formally marked complete and pushed in `494e36e` (`feat(frontend): integrate ATS job ingestion and upgrade Next.js`). It established the Next.js frontend integration with the existing authenticated Jobs API client and delivered the manual supported-ATS URL submission experience, including ingestion feedback. The broader catalogue/dossier work originally proposed as 2.3.3–2.3.6 was then re-scoped into Phase 2.4, which provided a more granular delivery and verification plan.

| Original proposed sub-phase | Original deliverable                                 | Final disposition                                                                                                                                    |
| --------------------------- | ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| **2.3.1**                   | Frontend architecture and API integration foundation | Delivered in `494e36e`                                                                                                                               |
| **2.3.2**                   | Manual ATS URL submission and ingestion feedback     | Delivered in `494e36e`; retained in the current `/jobs` flow                                                                                         |
| **2.3.3**                   | Persisted job catalogue and pagination               | Expanded and delivered in Phase 2.4.1 (`78030ac`)                                                                                                    |
| **2.3.4**                   | Job detail view and source information               | Expanded and delivered in Phase 2.4.3 (`d205f6a`)                                                                                                    |
| **2.3.5**                   | Search, filters, and loading/empty/error states      | Filters and UI states delivered in Phase 2.4.1–2.4.2. Free-text search remains deferred because no search query parameter exists in the current API. |
| **2.3.6**                   | Frontend/backend integration regression              | Expanded and browser-verified in Phase 2.4.4.                                                                                                        |

These 2.3.x labels document the original proposed breakdown and its subsequent re-baselining; they are not six additional commits or six separately closed implementation gates.

### Phase 2.4 — Frontend job catalogue and dossier (complete)

#### Phase 2.4.1 — Shared catalogue and responsive application shell

Completed and pushed in `78030ac`.

- The existing `/jobs` manual ATS ingestion workflow remains available, including URL validation, optional fallback company name, created-versus-duplicate result handling, and the original posting link.
- The page loads the shared persisted catalogue through `listJobs()`, requests 20 jobs per page, and uses backend pagination metadata for Previous/Next navigation.
- Reusable `frontend/src/components/jobs/JobCard.tsx` displays job title, company, location when available, entry-level classification, and description preview when available.
- Catalogue states include loading, retryable error, empty catalogue, out-of-range page, and paginated results. Request-sequence protection prevents stale responses from replacing newer selections.
- The authenticated application shell uses a mobile drawer below 768px, a compact tablet rail from 768px through 1023px, and the full desktop sidebar from 1024px upward.

#### Phase 2.4.2 — Catalogue filters

Completed and pushed in `39bedf8`.

- Exposes the existing `entry_level_classification` and `ats_provider` parameters on `GET /api/v1/jobs`.
- Supports classification-only, provider-only, and combined filtering.
- Changing filters resets pagination to page 1; navigating catalogue pages retains selected filters.
- Reset behavior and zero-result/no-match behavior were exercised in the browser.
- No new backend endpoint or migration was required. Free-text search remains deferred until the backend exposes a search contract.

#### Phase 2.4.3 — Job dossier

Completed and pushed in `d205f6a`.

- Implements `/jobs/{id}` using the existing `GET /api/v1/jobs/{job_id}` endpoint.
- Presents the canonical job description and associated source postings, with loading, error, invalid-ID, and not-found handling.
- Renders `description_text` as text rather than injecting third-party `description_html`.
- Validates external URLs before rendering links and uses safe new-tab link attributes.
- Catalogue-to-dossier navigation and browser Back behavior were manually verified.

#### Phase 2.4.4 — Integration and regression

Completed and browser-verified on 15 December 2026.

- Verified manual ingestion, created/duplicate outcomes, and catalogue refresh after ingestion.
- Verified active filters remain applied after duplicate-ingestion refresh; classification/provider filters, combined filters, reset, and no-match behavior.
- Verified dossier navigation and malformed/non-existent job IDs.
- Verified responsive layouts at 390×844 (mobile), 768×1024 (tablet), and 1366×768 (desktop).
- Verified browser pagination against an isolated PostgreSQL database with 25 synthetic jobs: page 1 displayed 20 and page 2 displayed 5. Synthetic records were not seeded into `jobsprint_db`.

### Authentication resilience — complete

Implemented and pushed in `19fd2a2` (`fix(auth): preserve sessions during API outages`). The frontend API client now distinguishes HTTP failures from network failures. During `/auth/me` network failures and non-401 server/authorization errors, the app preserves the stored token, shows a session-unavailable panel, and provides an explicit Retry action. Only a confirmed HTTP 401 from `/auth/me` for the currently stored token clears the local token. A user-initiated logout still clears local state immediately and makes a best-effort server logout request.

Runtime verification on 15 December 2026: stopping the backend and refreshing the frontend showed the unavailable panel while retaining the token. Restarting the backend and selecting Retry restored the session without a browser refresh or re-login. This change adds no backend endpoint or migration.

### Phase 2.5 — Automated Job Discovery & Ingestion (in progress)

#### Phase 2.5.1 — ATS board-fetch foundation (complete)

- Greenhouse, Lever, and Ashby connectors expose board-level `fetch_postings()` retrieval. Greenhouse and Ashby use a board-listing request; Lever supports paginated retrieval with a safety ceiling.
- Shared connector request behavior includes timeout/retry handling and backoff, including provider `Retry-After` handling where supplied.
- `JobNormalizer` and `EntryLevelClassifier` provide deterministic normalization/classification for discovered records. These transformations do not themselves perform persistence.
- This sub-phase established retrieval primitives; it did not by itself provide source selection, run orchestration, or a scheduler.

#### Phase 2.5.2 — Source registry (complete)

- `backend/app/services/source_registry.py` validates and synchronizes a manifest of known ATS board sources.
- Canonical board-source identity is `(ats_provider, api_region, board_identifier)`. Supported providers are Greenhouse, Lever, and Ashby; accepted API regions are provider-specific.
- `backend/app/cli/sync_sources.py` provides the `sync_sources` command, including dry-run support. Example: `docker compose exec backend python -m app.cli.sync_sources --manifest data/sources/manifest.example.json --dry-run`.
- Synchronization is idempotent, rejects duplicate/invalid manifest entries, performs atomic persistence, preserves operational health fields, and does not automatically deactivate sources missing from a manifest.
- `backend/data/sources/manifest.example.json` is an example only. Review and replace its illustrative entries before running a non-dry-run sync.

#### Phase 2.5.3 — In-process board discovery (complete; `895c119`)

`backend/app/services/board_discovery_service.py` orchestrates the currently registered active board sources through the existing connector and ingestion layers:

- Selects active sources with valid board identifiers and required provider/company configuration; URL-only manual-ingestion sources are excluded.
- Copies source configuration and closes the database session before making network requests.
- Creates a batch identifier and a `DiscoveryRun` record per source before fetching the board.
- Calls the provider connector's `fetch_postings()` method, then passes each returned posting through `JobIngestionService` for normalization, classification, and transactional persistence.
- Persists each posting independently, allowing malformed or failed records to be counted without rolling back successful siblings. Inserted, updated, skipped, and failed counts are recorded.
- Finalizes run status (`completed`, `partial`, or `failed`) and source health using fetch outcome separately from per-posting processing outcome. Finalization revalidates source identity/status and avoids reactivating or updating a changed/deactivated source.
- Preserves an existing posting's `closed_at` value during discovery. Missing-posting detection, automatic closure/reopening, and a multi-observation availability policy are not part of this sub-phase.

Verification on 16 December 2026:

- Focused command covering board discovery, ingestion, source registry, and registry CLI tests: **153 passed, 0 failed, 2 warnings**.
- Full backend suite: **720 passed, 2 skipped, 0 failed, 3 warnings**.
- At the Phase 2.5.3 checkpoint, discovery was an in-process service, not a scheduled job or HTTP endpoint. Phase 2.5.4 added lease coordination; Phase 2.5.7.3 WP3 later connected it to the Celery worker runtime and added the Compose `discovery-worker` service. The separate recurring `discovery-scheduler` runtime was added later in Phase 2.5.8 WP3; the transactional-outbox producer/dispatcher lifecycle remains unimplemented.

#### Phase 2.5.4 — Distributed source execution coordination (complete; `34a3a88`)

`backend/app/services/source_execution_lease_service.py` and `backend/app/services/source_lease_heartbeat.py` add lease ownership and fencing to the existing discovery lifecycle. The existing `SourceExecutionLease` table from migration `0005` is reused; this milestone added no ORM model or Alembic migration.

- Acquires one source lease before creating a `DiscoveryRun` and fetching the registered board. Acquisition distinguishes already-leased/inactive/missing sources from acquisition failures and skips without creating a run where appropriate.
- Captures an immutable source-configuration snapshot and verifies the acquired grant's provider, region, board identifier, and company identity against that snapshot before making the ATS request.
- Renews leases through a dedicated heartbeat thread. A synchronized admission/stop gate prevents new renewals or posting admissions after shutdown/terminal failure; database work, network I/O, waits, and thread joins occur outside the gate lock.
- Fences every discovery posting-persistence attempt through `JobIngestionService` grant validation, including bounded retry attempts. Manual ATS URL ingestion remains independent of leases.
- Fences finalization before changing source health. Successful normal finalization updates the `DiscoveryRun` and source health in one transaction. Lease/heartbeat/validation/terminal failures use a separate run-only fallback that does not update source health.
- Stops and joins the heartbeat before normal finalization and release. If the heartbeat thread remains alive after the bounded join, the service reports cleanup failure, does not release the lease, and uses the run-only fallback so a potentially live owner cannot be treated as cleanly released.
- Exposes cleanup errors separately from the primary source failure and includes skipped-source accounting in the batch summary. Lease tokens are not exposed in logs, errors, result objects, or execution metadata.

Historical verification on 20 December 2026:

- Full backend suite: **823 passed, 0 failed, 18 warnings** (801.84s), with PostgreSQL-gated tests enabled through isolated `jobsprint_test`.
- Focused Phase 2.5.3–2.5.4 suite: **165 passed, 0 failed, 17 warnings** (373.46s), including PostgreSQL integration tests.
- Commit `34a3a88` (`feat(discovery): add distributed source lease lifecycle`) was pushed to `origin/main`.
- Subsequent Phase 2.5.5 and 2.5.6 work is documented below. No HTTP route or migration was added through Phase 2.5.6 Units 1–4.

The Phase 2.5.3 discovery service remains callable in-process, and the Phase 2.5.5/2.5.6 operator CLIs remain explicitly invoked. Phase 2.5.7.3 WP3 added the dedicated Celery worker runtime; Phase 2.5.8 WP3 later added the separate recurring scheduler runtime and Compose service. The `dispatch_sources` CLI remains one-shot for manual operator use, while `discovery-scheduler` invokes the dispatch service on its recurring loop. No transactional-outbox producer/dispatcher is operational.

#### Phase 2.5.5 — Production composition (complete; `01b3ee9`, `f8ec267`, `e01bfdd`)

- `backend/app/services/discovery_runtime.py` provides a shared runtime composition helper. `build_discovery_runtime()` constructs one `SourceExecutionLeaseService` and passes that exact instance to both `JobIngestionService` and `BoardDiscoveryService`. Importing the module performs no database I/O or engine creation; when no session factory is injected, `SessionLocal` is resolved lazily inside the builder. The helper itself contains no scheduler, worker, CLI, or API wiring; the recurring scheduler was added separately in Phase 2.5.8 WP3.
- `BoardDiscoveryService.preview_discovery()` performs a read-only eligibility preview. It inspects `JobSource` rows with SELECT queries only and never acquires, renews, validates, inspects, or releases a lease; never creates a run, starts a heartbeat, calls a connector, updates source health, or writes to the database. `eligible=true` means only that the source is currently active with complete board configuration; it does not establish lease availability or guarantee discovery success.
- `backend/app/cli/discover.py` exposes the explicitly invoked one-shot discovery operator CLI. It requires exactly one scope (`SOURCE_UUID` or `--all`) and supports a strictly read-only `--dry-run`. Argument parsing and validation happen before loading database/runtime dependencies, and the shared SQLAlchemy engine is disposed at most once after execution starts.
- Manual ATS URL ingestion and source-registry synchronization remain compatible and unchanged. Phase 2.5.5 added no HTTP route or migration.

#### Phase 2.5.6 — Operational reliability (Units 1–5 complete)

**Unit 1 — BaseException-safe discovery lifecycle cleanup (`875e498`)**

- The cleanup boundary starts before lease acquisition and preserves/re-raises the original `BaseException` unchanged. Cleanup closes posting admission, stops and boundedly joins the heartbeat, terminalizes a still-running `DiscoveryRun` through a guarded run-only update, and releases the exact grant only when heartbeat termination is confirmed. Cleanup is idempotent per lifecycle and never replaces the primary exception.
- Every propagating `BaseException` is published with a machine-readable `DiscoveryCleanupDisposition` (`safe_to_dispose`, `disposal_blocked`, or `unknown`) attached as `discovery_cleanup_disposition` and retained as `last_cleanup_disposition`. Callers must not infer cleanup safety from exception text or notes.
- The service maintains a registry of heartbeat threads it owns. `has_live_heartbeats()` fails closed (`True`) on operational liveness errors and propagates shutdown signals/other BaseExceptions rather than converting them to a liveness result. Lease tokens and secrets are never exposed in results, metadata, diagnostics, or cleanup issues.
- The test-infrastructure commit `5a2e1d7` (`test: isolate SQLite test database`) is recorded separately and is not a functional unit.

**Unit 2 — Graceful CLI shutdown (`ddcf865`)**

- The discovery CLI installs SIGINT/SIGTERM handlers only after argument validation succeeds and only on the main thread. Installation is all-or-nothing with restoration of saved handlers on failure; if installation fails, runtime and database dependencies are not loaded. Handlers only record/raise `GracefulShutdown` (a `BaseException` carrying only the signal number) and perform no database work, cleanup, logging, or engine disposal.
- The first shutdown signal is deferred while dependencies import and the engine reference is handed to the CLI, then raised into normal cleanup. Repeated signals during cleanup, disposal, or restoration are ignored. Exit codes are `130` for SIGINT/KeyboardInterrupt and `143` for SIGTERM.
- The shared engine is disposed at most once and only when the cleanup disposition and a final `has_live_heartbeats()` check both confirm that no service-owned heartbeat may still be running. A live heartbeat, unknown/unconfirmed liveness, or a liveness-check failure skips disposal with a sanitized warning; an in-flight primary exception or signal outcome is preserved rather than masked.

**Unit 3 — Stale DiscoveryRun reconciliation service (`0e1d164`)**

- `DiscoveryRunReconciliationService.reconcile_stale_runs()` selects only `status == "running"` rows with strict `started_at < stale_before` (timezone-aware UTC cutoff), optional source filter, deterministic `(started_at, id)` ordering, and a bounded page size of 1–500 (default 100). Run age is used only to select candidates; it never by itself establishes abandonment.
- Each candidate is processed in its own transaction with lock order `JobSource` -> `SourceExecutionLease` -> `DiscoveryRun`; PostgreSQL sessions apply local statement and lock timeouts. The service defers when lease state is missing, malformed, or unknown; when run fencing metadata is missing/invalid or the run's fencing generation is ahead of the lease generation; when a matching lease is active; or when a database timeout occurs. A run whose fencing generation is behind the current lease generation is superseded and may be reconciled even when a successor holds an active lease; a matching expired/released lease is eligible. A stale worker cannot overwrite a successor execution.
- Eligible candidates receive a guarded update requiring the row still to be `status == "running"` before changing it to `status == "failed"` with sanitized reconciliation metadata. The guarded running-status update and its rechecks prevent already-terminal or changed rows from being reconciled again. Reconciliation never releases a lease and never updates `JobSource` health.

**Unit 4 — One-shot reconciliation CLI (`154663c`)**

- `backend/app/cli/reconcile_runs.py` requires exactly one scope (`SOURCE_UUID` or `--all`) and a timezone-aware ISO-8601 `--stale-before` timestamp normalized to UTC. It accepts optional `--limit` (default 100, range 1–500) and a paired cursor (`--cursor-started-at` with `--cursor-run-id`). Argument validation happens before database/service imports; the engine is disposed at most once.
- The CLI prints one line per candidate, a summary with candidate/reconciled/deferred/skipped/failed counts, and a `next_cursor` line for any non-empty candidate page, even when that page contains fewer records than the requested limit. The next manually requested page may therefore be empty; the operator should follow the emitted cursor when continuing pagination but must not interpret its presence as proof that another non-empty page exists. It processes at most one bounded page per invocation and never loops automatically; fetching the next page requires a manual invocation with the emitted cursor.
- Exit codes are `0` (no failed or deferred candidates, including empty/skipped-only), `1` (failed candidates, unexpected error, or disposal failure), `2` (argument/usage error), `3` (deferred candidates with no failures), and `130` (KeyboardInterrupt).

**Explicit operational limitation:** a live heartbeat can continue renewing a source lease even when the main execution thread is stuck. That lease remains active, so both manual reconciliation and the recurring scheduler defer the matching run; they must not reclaim that lease or claim the execution is dead. There is no automatic recovery mechanism for live-but-stuck executions. The `reconcile_runs` CLI is an operator-triggered, state-changing one-page command; separately, `discovery-scheduler` runs bounded reconciliation cycles with cursor state across cycles.

**Historical verification:** latest user-reported regression results for earlier checkpoints are recorded in the sections above. No HTTP route or migration was added by Phase 2.5.6 Units 1–4; migration `0008` was subsequently added by Phase 2.5.7.2. The 28 December 2026 WP1/WP2 and PostgreSQL evidence is recorded in the current status section above.

#### Phase 2.5.8 WP2 — Due-aware source scheduling (complete; `1938b16`)

Migration `0009_add_due_aware_source_scheduling.py` adds two scheduling fields to `JobSource`:

- `next_discovery_at` — nullable, timezone-aware due deadline. It remains `NULL` for pre-existing rows after migration so legacy sources are not treated as immediately due; new direct inserts receive a database `now()` default. Bootstrap assigns explicit deadlines to legacy rows.
- `schedule_failure_count` — non-null failure streak with default `0` and a nonnegative constraint. Successful or partially successful executions reset it to `0`; failed execution/reconciliation outcomes apply bounded retry backoff and increment it.

The migration is guarded on downgrade: it refuses to drop the scheduling columns and index while any source has schedule state to lose. Existing rows are not backfilled or rewritten by the upgrade.

Scheduling behavior is integrated into the existing discovery/dispatch lifecycle rather than a new worker architecture:

- `SourceDispatchService` selects and claims only active, eligible, due sources using database time (`clock_timestamp()` on PostgreSQL), and revalidates due state, claim, lease, and running-run constraints under lock before consuming or advancing a claim. Future-scheduled, inactive, leased, already-claimed, or currently running sources are not dispatched prematurely.
- `DiscoverySchedulePolicy` supplies the global success interval, optional provider-specific success overrides, min/max bounds, and capped exponential retry backoff. Successful `completed` and `partial` runs use the success interval and reset the schedule failure count; failed runs use retry backoff and increment it. Schedule updates occur in the fenced run/source finalization transaction using database time.
- Valid provider `Retry-After` guidance is honored rather than shortened by the local retry cap: delta-seconds and strict HTTP-date forms are parsed by the connector layer, malformed or unrepresentable values fall back to normal bounded retry behavior, and exhausted rate-limit outcomes propagate valid guidance to finalization. HTTP-date deadlines remain durable absolute deadlines. Schedule deadline arithmetic is capped at the maximum representable timezone-aware UTC datetime, preventing accepted extreme delays from overflowing finalization.
- Stale-run reconciliation updates only a matching expired/released schedule generation; active matching leases, missing/unknown lease state, ambiguous fencing, or invalid metadata defer reconciliation without changing the source schedule. Lease/fencing and stale-worker protections remain intact.
- `SourceRegistryService` initializes an immediately due database-clock schedule for newly registered sources and explicitly reactivated sources; ordinary metadata repair preserves existing schedule state.

Legacy schedule bootstrap is a bounded, operator-triggered CLI:

```bash
docker compose exec backend python -m app.cli.bootstrap_source_schedules \
  --rollout-start-at 2026-12-31T00:00:00Z \
  --spread-window-seconds 86400
```

It is **dry-run by default** and is read-only unless `--apply` is supplied. `--limit` defaults to `100` and must be at most `500`; the service locks a bounded page on PostgreSQL with `FOR UPDATE SKIP LOCKED`, skips inactive legacy rows, and maps each active legacy source deterministically across the rollout window using a SHA-256 offset over `provider:source_id`. Re-running skips rows that already have a deadline. Exit codes are `0` success/dry-run, `1` bootstrap failure, and `2` invalid arguments. To persist a bounded page:

```bash
docker compose exec backend python -m app.cli.bootstrap_source_schedules \
  --rollout-start-at 2026-12-31T00:00:00Z \
  --spread-window-seconds 86400 --limit 100 --apply
```

Repeat explicit `--apply` invocations while the reported `remaining_active` count is nonzero; the CLI never automatically paginates.

Worker readiness `python -m app.cli.check_worker_readiness` now requires Alembic revision `0009` or a compatible descendant whose ancestry includes `0009`; revision `0008` and older are rejected. It remains read-only and does not run migrations.

**Boundary:** WP2 provides due-aware state and policy but does not itself introduce the recurring runtime. Phase 2.5.8 WP3 adds the separate scheduler process. The `dispatch_sources` CLI remains one-shot for explicit operator use, while the scheduler invokes the dispatch service on recurring cycles. The `reconcile_runs` CLI remains a one-page manual command, while the scheduler separately invokes bounded reconciliation cycles. No Celery Beat schedule, new dispatch queue, or public HTTP route is added; the three Jobs API routes remain the only job endpoints.

**Verification record (31 December 2026, user-reported):** focused WP2 regression 544 passed / 24 skipped; full non-integration backend regression 1,402 passed / 5 skipped / 34 deselected; PostgreSQL-marked regression 34 passed; schedule overflow regression 54 passed; migration `0008` → `0009` successful on an isolated test database; legacy bootstrap dry-run and apply successful; `git diff --check` passed with only line-ending warnings. The latest WP2 Linux broker integration workflow version is **not yet validated**, and its new pre-`0009` compatibility check is pending. Historical WP3 broker CI verification at revision `0008` remains historical evidence only. `jobsprint_db` remains at revision `0008` and was not migrated or modified.

#### Operator CLI usage (Phase 2.5.5–2.5.6, and Phase 2.5.8 WP2)

Run these commands from the repository environment; replace UUID/timestamp placeholders and use only approved sources. No credentials or tokens are accepted as arguments. Exit-code summaries follow the examples.

Discovery (`app.cli.discover`) is one-shot. Without `--dry-run`, it may acquire a lease, create a `DiscoveryRun`, fetch the board, and persist postings; `--dry-run` is a strictly read-only eligibility preview.

```bash
# Single source (read/write discovery invocation)
docker compose exec backend python -m app.cli.discover <SOURCE_UUID>

# All eligible active sources
docker compose exec backend python -m app.cli.discover --all

# Read-only eligibility previews (no lease, run, fetch, or database write)
docker compose exec backend python -m app.cli.discover <SOURCE_UUID> --dry-run
docker compose exec backend python -m app.cli.discover --all --dry-run
```

Discovery exit codes: `0` success/empty/dry-run; `1` failed result, cleanup/finalization error, disposal failure, or unexpected runtime error; `2` argument/usage error; `3` partial result without failure/cleanup error; `4` single AlreadyLeased skip or non-empty batch where all sources were skipped; `5` missing/not-discoverable source or single inactive/not-found skip; `130` SIGINT/KeyboardInterrupt; `143` SIGTERM.

Reconciliation (`app.cli.reconcile_runs`) is an **operator-triggered state-changing** operation. It can mark eligible stale running `DiscoveryRun` rows as failed. It never releases leases, never updates source health, and never automatically processes the next page.

```bash
# Single source
docker compose exec backend python -m app.cli.reconcile_runs <SOURCE_UUID> --stale-before 2026-12-21T10:00:00Z

# All sources with an explicit page limit
docker compose exec backend python -m app.cli.reconcile_runs --all --stale-before 2026-12-21T10:00:00Z --limit 100
```

`--stale-before` is mandatory and must include a timezone offset or `Z`; it is normalized to UTC. `--limit` defaults to 100 and accepts 1–500. The CLI emits a `next_cursor started_at=... run_id=...` line for any non-empty candidate page, even when fewer than `--limit` records were returned; the next manually requested page may therefore be empty. To continue pagination, pass that emitted cursor with the same scope/cutoff and the paired cursor arguments, without treating cursor presence as proof that another non-empty page exists:

```bash
docker compose exec backend python -m app.cli.reconcile_runs --all --stale-before 2026-12-21T10:00:00Z --limit 100 --cursor-started-at 2026-12-21T09:59:58.123456+00:00 --cursor-run-id <NEXT_RUN_UUID>
```

Reconciliation exit codes: `0` no failed or deferred candidates (including empty and skipped-only); `1` failed candidate, unexpected error, or disposal failure; `2` argument/usage error; `3` deferred candidate(s) with no failures; `130` KeyboardInterrupt.

Legacy schedule bootstrap (`app.cli.bootstrap_source_schedules`) is dry-run by default and read-only without `--apply`. It requires both `--rollout-start-at` (timezone-aware ISO-8601) and `--spread-window-seconds` (positive integer), accepts `--limit` from 1 to 500 (default 100), and persists changes only when `--apply` is supplied:

```bash
# Inspect the next bounded page without changing source schedules
docker compose exec backend python -m app.cli.bootstrap_source_schedules --rollout-start-at 2026-12-31T00:00:00Z --spread-window-seconds 86400 --limit 100

# Persist that page
docker compose exec backend python -m app.cli.bootstrap_source_schedules --rollout-start-at 2026-12-31T00:00:00Z --spread-window-seconds 86400 --limit 100 --apply
```

Bootstrap exit codes: `0` success; `1` unexpected failure or engine-disposal warning; `2` argument/usage error. The command processes one bounded page and never loops automatically.

#### Phase 2.5.8 WP3 — Dedicated recurring scheduler runtime (complete; `4eeb9d7`)

`backend/app/cli/run_scheduler.py` starts the long-lived `DiscoverySchedulerRuntime` in `backend/app/services/discovery_scheduler.py`. The scheduler is a separate process from the Celery worker and uses the existing durable source-dispatch, claim, publication, lease, fencing, and reconciliation components.

- **Startup gate:** checks PostgreSQL connectivity and schema compatibility, verifies broker readiness, then acquires the PostgreSQL session advisory lock through `SchedulerAdvisoryLock`. It fails closed when startup prerequisites or singleton ownership cannot be established.
- **Recurring dispatch:** runs bounded provider-scoped dispatch cycles through the existing `SourceDispatchService` and publisher. Provider admission is paced using monotonic elapsed time, cold start waits one full configured interval, and the runtime admits at most one outstanding work item per provider.
- **Recurring reconciliation:** runs bounded `DiscoveryRunReconciliationService` pages on the configured interval. Cursor state advances across scheduler cycles; this is separate from the manual `reconcile_runs` CLI, which still processes one bounded page per invocation.
- **Process lifecycle:** scheduler signal handling requests graceful shutdown, the advisory lock is released on clean exit, and unsafe shutdown/liveness/lock-loss states fail closed. Docker Compose defines a dedicated `discovery-scheduler` service in addition to `discovery-worker`.
- **Architecture boundary:** the scheduler is not Celery Beat, does not introduce a new queue, and does not add public HTTP routes. Production requires explicit schedule-policy and per-provider admission configuration; unset production-required settings fail startup rather than silently choosing arbitrary polling intervals.

#### Phase 2.5.8 WP4 — End-to-end integration, operational hardening, and closeout (in progress)

- **U0/U1 — complete (`8528a16`):** isolated PostgreSQL/Redis integration harness and deterministic, network-free fake connector scenarios with Redis barrier synchronization. Isolation guards are retained.
- **U2 — complete (`66137db`):** adds four real-process integration tests and minimal scheduler lifecycle harness support. The test starts the actual `run_scheduler` process and an actual Linux Celery prefork worker against isolated PostgreSQL and Redis; it validates successful discovery persistence, schedule finalization, no immediate redispatch, provider pacing/concurrency, startup/readiness, graceful shutdown, and no orphan processes. A broker regression additionally verifies that a poisoned ambient `CELERY_BROKER_URL` cannot redirect the test publisher away from its isolated write-broker target.
- **U3 — next:** end-to-end failure/backoff/Retry-After, broker ambiguity/outage, worker termination, stale-run/lease reconciliation, and recovery/retry scenarios.
- **U4 — pending:** mandatory GitHub Actions lifecycle job extending CI without weakening the existing historical `broker-integration` job; required tests must fail on skips.
- **U5/U6 — pending:** operational configuration/deployment documentation and final evidence mapping/closeout. The docs here are updated for current implementation status; production env-example/configuration and final WP4 evidence closeout remain separate work.

The U2 scope changed test infrastructure and integration tests only; it did not modify production application source files or add an HTTP route, migration, Celery Beat schedule, outbox lifecycle, or live ATS integration.

#### Recent commit history

| Commit | Description |
| ------ | ----------- |
| `b665e2b` | `Merge pull request #1 from YashXBansal/validation/wp3-broker-integration` — Phase 2.5.7.3 WP3 merged; required Linux CI passed |
| `1938b16` | Phase 2.5.8 WP2 due-aware source scheduling and migration `0009` |
| `4eeb9d7` | `feat(discovery): add dedicated scheduler runtime` — Phase 2.5.8 WP3 |
| `8528a16` | `test(discovery): add WP4 integration scenarios` — WP4 U0/U1 |
| `66137db` | `test(discovery): verify recurring scheduler lifecycle` — WP4 U2; pushed to `origin/main` on 2 January 2027 |
| `5617ef2` | `feat(discovery): add Celery worker foundation` |
| `2032c9c` | `feat(discovery): add dispatch and readiness CLIs` |
| `518d263` | `docs(discovery): document phase 2.5.6 reliability` |
| `adc8537532fd3f5a6646551cb3bf0bf0c4e6af0e` | `feat(discovery): add worker execution boundary` |
| `b21d3d1beef2878674fb00c67e8cd98fddbd8e52` | `feat(discovery): add source selection and dispatch` |

#### Discovery operator/runtime CLIs and scheduler (Phase 2.5.5–2.5.8)

Source registry synchronization (`sync_sources`), legacy schedule bootstrap (`bootstrap_source_schedules`), in-process discovery (`discover`), stale-run reconciliation (`reconcile_runs`), broker dispatch (`dispatch_sources`), and worker startup readiness (`check_worker_readiness`) are separate operator/runtime responsibilities:

- `sync_sources` validates and synchronizes the declarative ATS source manifest; it does not dispatch or execute discovery.
- `bootstrap_source_schedules` initializes one bounded page of legacy active sources whose `next_discovery_at` is `NULL`; it is dry-run by default and requires `--apply` to persist changes.
- `discover` executes the existing in-process discovery lifecycle for an explicit source scope.
- `reconcile_runs` reconciles one bounded page of eligible stale running records; it does not dispatch new work.
- `dispatch_sources` claims and publishes one dispatch batch through the existing `SourceDispatchService` and `CeleryDispatchPublisher`; it claims only due sources under WP2 and remains a one-shot operator command. It does not start the scheduler or worker.
- `check_worker_readiness` is a separate short-lived read-only process that verifies PostgreSQL and Alembic revision compatibility before a worker parent starts; WP2 requires revision `0009` or a compatible descendant.
- `discovery-worker` is the separate Docker Compose service that passes the readiness gate and then runs the Celery worker to consume the configured queue; it is not started by `dispatch_sources`.
- `run_scheduler` is the long-lived recurring scheduler process. It checks PostgreSQL/schema/broker readiness, acquires the advisory-lock singleton, and runs bounded due-aware dispatch and reconciliation cycles. Docker Compose defines it as `discovery-scheduler`.

Dispatch operator usage:

```bash
# Use settings.DISCOVERY_DISPATCH_BATCH_LIMIT
docker compose exec backend python -m app.cli.dispatch_sources

# Override the batch limit explicitly
docker compose exec backend python -m app.cli.dispatch_sources --limit 1
```

`--limit` must be a positive integer and cannot exceed `DISCOVERY_DISPATCH_MAX_LIMIT`. The CLI returns `0` for a normal empty batch or published items with no `already_released` mark, `1` for ambiguous/rejected/failed/guard/non-normal outcomes or `already_released`, `2` for invalid arguments/configuration, and `130` for `KeyboardInterrupt`.

Scheduler service inspection:

```bash
docker compose ps discovery-scheduler
docker compose logs -f discovery-scheduler
```

The scheduler service starts with the Compose stack after its dependencies report healthy and its read-only worker-readiness gate succeeds. Run only one scheduler replica in a deployment; the PostgreSQL advisory lock is a fail-closed singleton guard, not a reason to intentionally scale multiple scheduler replicas.

Worker readiness usage:

```bash
docker compose exec backend python -m app.cli.check_worker_readiness
```

`check_worker_readiness` accepts no command-line arguments. It requires PostgreSQL, executes `SELECT 1`, validates that the Alembic database state is at revision `0009` or a compatible descendant whose ancestry includes `0009`, and returns fixed success/failure output. Revision `0008` and older are rejected. It never runs migrations. Exit codes are `0` success, `1` readiness failure/timeout/incompatible state, `2` unexpected arguments or invalid configuration, and `130` interruption.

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
| Async task execution          | Celery 5.4.0 worker is defined as the Docker Compose `discovery-worker` service; dispatch remains operator-triggered   |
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
│   ├── alembic/versions/       # migrations 0001 through 0009
│   ├── app/
│   │   ├── api/v1/             # auth, profile/resume, and jobs routes
│   │   ├── cli/                # registry, schedule bootstrap, discovery, reconciliation, dispatch, readiness, scheduler CLIs
│   │   ├── worker/             # Celery app, publisher, task, process context, and lifecycle signals
│   │   ├── core/               # settings, security, database session
│   │   ├── models/             # user, profile, resume, job, geographic models
│   │   └── services/
│   │       ├── connectors/     # Greenhouse, Lever, Ashby ATS adapters
│   │       ├── geonames/       # manifest, readers, parsers, importers/audits
│   │       ├── board_discovery_service.py
│   │       ├── discovery_runtime.py
│   │       ├── discovery_worker_boundary.py
│   │       ├── discovery_run_reconciliation_service.py
│   │       ├── discovery_schedule_policy.py
│   │       ├── legacy_schedule_bootstrap.py
│   │       ├── source_dispatch_service.py
│   │       ├── source_eligibility.py
│   │       ├── source_execution_lease_service.py
│   │       ├── source_lease_heartbeat.py
│   │       ├── source_registry.py
│   │       ├── job_ingestion_service.py
│   │       ├── job_normalizer.py
│   │       ├── job_url_resolver.py
│   │       └── entry_level_classifier.py
│   ├── data/sources/           # source registry manifest/example
│   └── tests/
│       └── integration/         # isolated Redis/Celery/PostgreSQL and scheduler lifecycle integration harness
├── .github/workflows/           # mandatory discovery worker broker integration CI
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

Before starting Compose, verify that `.env` points to the intended database and Redis resources. The user-reported local application database `jobsprint_db` is intentionally preserved at Alembic revision `0008`; do not start a Compose migration sequence or run an upgrade against it until an explicit migration is approved. The scheduler/worker readiness gate requires revision `0009` or a compatible descendant, so those services will not become ready against an unupgraded schema. WP4 validation used the isolated `jobsprint_test` database at `0009` and an isolated Redis DB instead.

Start the services only after confirming the configured targets are appropriate for this environment:

```bash
docker compose up --build -d
```

The Compose stack includes both `discovery-worker` and `discovery-scheduler`. Each runs the read-only PostgreSQL/Alembic readiness gate before starting its long-lived process. The scheduler additionally verifies broker readiness and acquires the PostgreSQL advisory-lock singleton before entering its recurring loops.

```bash
docker compose ps discovery-worker discovery-scheduler
docker compose logs -f discovery-scheduler
# In another terminal, inspect the worker:
docker compose logs -f discovery-worker
```

`discovery-scheduler` selects due sources and publishes through the existing dispatch/claim path; `discovery-worker` consumes the configured queue. The one-shot `dispatch_sources` CLI remains available for an explicit operator-triggered batch, but it is no longer the only dispatch entry point:

```bash
docker compose exec backend python -m app.cli.dispatch_sources --limit 1
```

Do not run that command in a tight manual loop alongside the scheduler. Use explicit production schedule-policy and provider-admission settings; the scheduler fails closed when required production settings are missing. The runtime uses no Celery Beat schedule.

Inspect the configured database revision first:

```bash
docker compose exec backend alembic current
```

The repository migration head for this documentation snapshot is `0009`. Run `alembic upgrade head` only after confirming that the configured `DATABASE_URL` points to a new, disposable, or explicitly approved database. For an approved isolated environment, the command is:

```bash
docker compose exec backend alembic upgrade head
docker compose exec backend alembic current
```

Upgrade isolated environments from `0008` to `0009`, then review the schedule-bootstrap dry-run output before applying legacy schedules. Do not migrate the protected `jobsprint_db` as part of local verification; it remains at `0008` until an approved deployment explicitly applies the migration.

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

# Full backend tests (includes PostgreSQL-gated tests against isolated jobsprint_test)
docker compose exec backend sh -c 'JOBSPRINT_TEST_DATABASE_URL="${DATABASE_URL%/*}/jobsprint_test" pytest -q'

# Focused ATS connector and URL resolver tests
docker compose exec backend pytest tests/test_ashby_connector.py tests/test_greenhouse_connector.py tests/test_lever_connector.py tests/test_job_url_resolver.py -v

# Phase 2.5.3–2.5.4 lease / heartbeat / discovery regression (historical selection; PostgreSQL-gated tests enabled)
docker compose exec backend sh -c 'JOBSPRINT_TEST_DATABASE_URL="${DATABASE_URL%/*}/jobsprint_test" pytest -q tests/test_source_execution_lease_service.py tests/test_job_ingestion_service.py tests/test_board_discovery_service.py tests/test_source_lease_heartbeat.py tests/test_board_discovery_lifecycle.py tests/test_board_discovery_pg.py'

# Phase 2.5.6 lifecycle cleanup / graceful CLI shutdown / reconciliation regression (PostgreSQL-gated tests enabled)
docker compose exec backend sh -c 'JOBSPRINT_TEST_DATABASE_URL="${DATABASE_URL%/*}/jobsprint_test" pytest -q tests/test_board_discovery_base_exception_cleanup.py tests/test_board_discovery_cleanup_disposition.py tests/test_cli_discover.py tests/test_discovery_run_reconciliation_service.py tests/test_cli_reconcile_runs.py'

# Source registry manifest validation (dry-run only; review manifest first)
docker compose exec backend python -m app.cli.sync_sources --manifest data/sources/manifest.example.json --dry-run

# GeoNames-specific tests
docker compose exec backend pytest tests/services/geonames/ -q

# Git whitespace checks
git diff --check
git diff --cached --check
```

## Remaining Phase 2.5 Work

Phase 2.5.8 WP2/WP3 and WP4 U0–U2 are complete. The recurring scheduler runtime exists and the successful scheduler-to-worker path is verified in local Linux Docker integration tests. Remaining work is failure recovery, CI enforcement, operational closeout, and domain policy:

- **WP4 U3 — Failure and recovery integration:** cover transient connector failures and schedule backoff, valid/invalid/absent `Retry-After`, broker ambiguity/outage and claim expiry/reclaim, worker termination at safe/unsafe lifecycle points, stale-run reconciliation, and retry only after the persisted next deadline. U2 covers successful execution and graceful shutdown only.
- **WP4 U4 — CI extension:** add and validate the mandatory recurring-lifecycle GitHub Actions job while preserving the existing broker-integration job. Enforce zero skips for mandatory integration coverage and collect sanitized diagnostics.
- **WP4 U5/U6 — Operational closeout:** complete the production configuration matrix and scheduler/worker operating guidance, then map every WP4 acceptance criterion to tests and CI evidence. These documents are updated for current state, but final configuration and evidence closeout are still pending.
- **Transactional outbox lifecycle:** no producer/dispatcher lifecycle is operational. Design it only for a concrete event consumer; do not add a competing delivery state machine to source discovery, which already uses durable dispatch claims.
- **Availability lifecycle:** define evidence-based posting verification and closure rules. A missed posting in one poll or a source outage must not automatically be treated as closed. Distinguish observed, stale/unverified, temporarily unavailable, and confirmed closed states; preserve `closed_at` until an explicit policy authorizes a transition.
- **Live-heartbeat limitation:** `reconcile_runs` remains a one-shot, one-page operator CLI; the scheduler independently runs bounded reconciliation pages across recurring cycles. Neither path releases active leases or updates unrelated source health. A live heartbeat can keep renewing a lease even when the main execution thread is stuck; reconciliation defers that active lease. U3 must prove recovery after actual worker/lease failure without treating a live lease as abandoned.
- **Known-board boundary:** the first automated version polls a curated registry of known company boards. Discovering entirely new companies and locating their ATS boards automatically is a separate later capability.
- **External ATS certification:** extend fake-connector integration coverage to repeatable provider-specific board-fetch and discovery checks under real rate limits, transient failures, empty-board responses, and partial posting failures. U0–U2 use deterministic fake connectors and make no external ATS requests; integration success is not broad live-provider certification.
- **Phase 2.6 — Candidate-job matching and relevance ranking:** use confirmed candidate preferences/profile evidence and job attributes to explain why an opportunity is relevant. Do not merge job identities solely by `dedupe_key`.
- **Phase 2.7 — Job alerts and notifications:** notify candidates about newly discovered and materially changed opportunities, with user-controlled preferences and deduplication.
- **Later — Application workflow:** application preparation, tracking, resume tailoring, and human-approved submission. No autonomous application submission is implemented.
- **Geographic work:** complete GeoNames alternate-name ingestion and authoritative ISO 3166-2 crosswalk verification; retain Admin2 import/re-parenting gates; implement deterministic location resolution with ambiguity/confidence handling and integrate remote-work mode/scope into live ATS ingestion.

The scheduler runtime and U2 integration tests do not establish a production deployment, live-provider certification, automatic outbox dispatch, or exactly-once broker delivery. Celery Beat and a separate dispatch queue are not used.
