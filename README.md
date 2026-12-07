# JobSprint — Autonomous AI Job Search & Application Agent

JobSprint is a personal AI job-hunting and recruitment pipeline platform designed around zero-fabrication guardrails, deterministic job normalization and eligibility classification, multi-source discovery, and human-in-the-loop application approvals.

The repository is being developed in dependency-ordered phases. This README distinguishes implemented capabilities from database foundations and planned integrations so that the project status is not overstated.

## Current Project Status

**Documentation snapshot:** 7 December 2026
**Current Alembic revision:** `0007` (head)
**Latest recorded full backend test run:** 372 tests passed; 3 warnings.
**Latest geographic reference dataset import:** 230,814 records committed to PostgreSQL and independently verified.

### Completed and verified

- **Phase 1 — Platform foundation:** Docker Compose development stack, PostgreSQL schema, authentication, candidate profile, resume ingestion and versioning, structured extraction, and dark-mode dashboard foundation.
- **Phase 2.1 — Discovery schema:** database foundation implemented.
- **Phase 2.2 — ATS connector adapters:** shared connector contract and Greenhouse, Lever, and Ashby backend adapter modules implemented. The current live OpenAPI schema does not expose job-discovery REST routes.
- **Phase 2.3 — Job normalization and entry-level classification:** provider-independent normalization and deterministic, explainable fresher/entry-level classification with unit tests.
- **Phase 2.4A — Discovery/geographic database foundation:** additive schema enhancements through migration `0005`.
- **Geographic identity and metadata schema:** migrations `0006` and `0007` applied.
- **GeoNames reference-data infrastructure:** strict manifest validation, SHA-256 integrity verification, streaming TSV/ZIP readers, country, Admin1, and populated-place parsers, and Unicode-aware geographic-name normalization.
- **Country and Admin1 import:** 252 country records and 3,865 first-level administrative subdivisions imported and independently verified.
- **Populated-place import:** 226,697 eligible cities/localities imported from the pinned GeoNames `cities500.zip` snapshot and independently verified. Parent relationships, population totals, GeoNames IDs, and coordinates were validated.

### In progress / not yet completed

- Import of Admin2/district reference data.
- Import of GeoNames alternate names into `geographic_place_aliases`.
- Verified ISO 3166-2 crosswalk and population of `subdivision_code` for subdivisions.
- Runtime location-string parsing, global place resolution, ambiguity handling, and integration into job-posting normalization.
- Full remote-eligibility classification and persistence integration into live ATS ingestion.
- Job-discovery API integration and runtime orchestration.
- Phase 3+ matching, resume-tailoring, application automation, tracker, notification, and analytics functionality not separately implemented and verified.

> The presence of tables or a design specification does not mean the corresponding runtime workflow is complete. The geographic reference database currently contains countries, first-level subdivisions, and populated places. Districts, aliases, live ATS location resolution, and runtime discovery integration remain incomplete.

## Implemented Capabilities

### Phase 1 — Candidate and resume foundation

- Multi-tenant relational foundation using UUID primary keys and user/profile relationships.
- JWT authentication with an HttpOnly `jobsprint_token` cookie and Bearer-token support for API clients.
- Candidate profile sections for identity, eligibility, education, skills, projects, and certifications.
- PDF resume text extraction with PyMuPDF and DOCX extraction with `python-docx`.
- Versioned Master Resume storage, including original-file metadata, SHA-256 checksums, extracted text, and structured extraction payloads.
- Explicit confirmation/verification handling for sensitive or uncertain fields such as graduation status and work authorization.
- Local storage abstraction and a provider-agnostic LLM abstraction with deterministic fallback behavior.
- Dark-mode Next.js App Router dashboard foundation, onboarding, profile editor, and Resume Lab.

### Phase 2.1 — Job discovery data layer

The job domain introduces the discovery-side entities and persistence foundation, including:

- `JobSource`
- `Job`
- `JobSourcePosting`
- `JobSkill`
- `DiscoveryRun`

The work adds the initial job-discovery migration and subsequent non-negative checks for experience/salary values. Shared cross-dialect `JSONType` is used for JSON columns so the models can be exercised against PostgreSQL and SQLite test databases.

### Phase 2.2 — ATS connector adapters

The source connector layer uses a shared `BaseConnector`, `RawJobPosting`, and `ConnectorSourceConfig` contract. Provider-specific connectors translate ATS payloads into the common raw-posting representation. These are backend service-layer components; their presence does not mean the job-discovery API or end-to-end workflow is currently active.

- **2.2A — Connector foundation and Greenhouse:** shared connector abstractions, bounded HTTP handling, retry/error handling, and Greenhouse public job-board ingestion.
- **2.2B — Lever:** public postings API support for global and EU endpoints, pagination, and compensation parsing.
- **2.2C — Ashby:** public job-board ingestion, public-listing checks, compensation parsing, and support for Ashby postings whose `external_job_id` is absent (`None`).
- **Manual URL ingestion:** not verified as implemented. A source search under `backend/app` for JSON-LD `JobPosting`, OpenGraph metadata, and URL-extraction patterns did not find an extractor implementation.

**Live API verification (7 December 2026):** the running `/api/v1/openapi.json` schema exposes authentication and candidate-profile/resume routes only. It does not currently expose `/jobs`, `/jobs/{id}`, `/jobs/discover`, `/jobs/manual`, or `/jobs/sources`. Earlier Phase 2 notes describe job-feed, dossier, discovery, source-management, and frontend surfaces; these should be treated as historical implementation notes until the current frontend and backend integration is verified. See `docs/API_SPEC.md` for the observed route list.

External connector tests are designed to mock HTTP; normal automated tests should not depend on live ATS availability or rate limits.

### Phase 2.3 — Unified normalization and entry-level classification

`JobNormalizer` is a provider-independent transformation layer that converts `RawJobPosting` objects into normalized job data. Its documented responsibilities include canonical URL handling, title and location normalization, employment/workplace-type mapping, description handling, salary parsing/validation, skill extraction, deterministic deduplication inputs, and input-boundary validation.

`EntryLevelClassifier` is a deterministic and explainable classifier. It distinguishes likely entry-level roles, non-entry-level roles, unknown evidence, and cases requiring review. It evaluates title and description signals, experience ranges, HTML descriptions, and conflicting signals. It avoids treating company history or team tenure as applicant experience requirements.

The normalizer and classifier are designed as pure transformation layers: no database writes, no external network requests, and no dependency on a candidate's profile during classification. A Phase 2.3 verification record reports 119 passing tests and no Alembic schema drift at that checkpoint; the latest overall backend suite is larger and passed 372 tests with 3 warnings.

### Phase 2.4 — Discovery and geographic foundations

#### Migration 0005 — additive discovery and geographic schema

The migration family adds discovery and location-oriented data structures and metadata, including source API region, requisition identifiers, normalized source snapshots, source-execution lease/outbox structures, geographic places, posting locations, remote eligibility, geographic regions/memberships, and candidate location preferences. The migration is additive and follows the earlier job-discovery schema.

The schema supports multiple locations per source posting and separates physical work location from remote-work eligibility. It also provides the database foundation for deterministic deduplication and future orchestration work. Runtime completion of every proposed lease, outbox, worker, and discovery-run behavior must be verified against the current implementation before it is described as production-active.

#### Migration 0006 — geographic identity and resolution metadata

Adds canonical `identity_key` and curation/provenance metadata for geographic places, plus resolution metadata for posting locations. New imported data uses deterministic identities rather than generated UUIDs as external identity.

#### Migration 0007 — population and alias metadata

Adds nullable `population` to `geographic_places` and metadata to `geographic_place_aliases`, including GeoNames alternate-name provenance, source classification, preferred/short/colloquial/historic/curated flags, and language-aware uniqueness rules.

#### GeoNames dataset infrastructure and import

The current geographic-reference implementation was delivered in the following recorded substeps:

- **2.4B.2.1 — Population and alias schema:** migration `0007` and matching ORM updates. The earlier identity/provenance foundation is migration `0006`.
- **2.4B.2.2 — Dataset manifest and streaming infrastructure:** strict manifest schema, SHA-256/size verification, safe paths, streaming TSV/ZIP readers, parser validation, and associated tests.
- **2.4B.2.3 — Country and subdivision importer:** persistence for `countryInfo.txt` and `admin1CodesASCII.txt`, including parent-country linking, canonical identity reconciliation, curated-row protection, and caller-owned atomic transactions.
- **2.4B.2.4 — Populated-place importer:** validated `cities500.zip` parsing, feature-code filtering, parent-country/Admin1 resolution, snapshot-specific fallback policy, curated-row protection, identity reconciliation, batched persistence, and caller-owned atomic transactions.

The GeoNames package is located at `backend/app/services/geonames/` and includes:

- `exceptions.py` — dataset, manifest, parser, and persistence error types.
- `manifest.py` — strict JSON schema validation, safe filename checks, HTTPS source URL checks, SHA-256 calculation, size verification, and source-file preflight checks.
- `readers.py` — strict UTF-8 streaming TSV and ZIP-member readers, archive/member/CRC validation, and resource cleanup.
- `parsers.py` — validated country, Admin1, and populated-place record parsers.
- `normalization.py` — Unicode-aware canonical geographic-name normalization.
- `populated_place_policy.py` — explicit feature-code inclusion and deferral policy.
- `admin1_fallbacks.py` — documented, snapshot-specific country fallback exceptions.
- `importer.py` — country, Admin1, and populated-place persistence importers. Importers flush but do not commit or roll back; the caller owns the enclosing transaction.

**Current imported snapshot:**

| Dataset                | Imported records | Database result                   |
| ---------------------- | ---------------: | --------------------------------- |
| `countryInfo.txt`      |              252 | 252 country rows                  |
| `admin1CodesASCII.txt` |            3,865 | 3,865 subdivision rows            |
| `cities500.zip`        |          226,697 | 226,697 city/locality rows        |
| **Total**              |      **230,814** | **230,814 geographic-place rows** |

The populated-place source contains 237,728 records. Of these, 226,697 are eligible for the current city/locality model and 11,031 are deferred. The import includes supported populated-place feature codes and defers historical, abandoned, destroyed, and populated-place-section records that require separate modelling decisions.

City parent resolution produced:

| Parent type        | City records |
| ------------------ | -----------: |
| Country            |          356 |
| Admin1 subdivision |      226,341 |
| **Total**          |  **226,697** |

The production import and an independent read-only post-import verification both passed. The database contains zero invalid city-parent relationships, zero missing city GeoNames IDs, zero missing coordinates, zero duplicate GeoNames IDs, and zero city records with a populated `subdivision_code`.

The imported city population total is `4,387,922,025`.

No verified ISO 3166-2 crosswalk has been applied. Therefore imported Admin1 records use `identity_key = geoname:<geonames_id>` and `subdivision_code = NULL`; raw GeoNames Admin1 codes are not treated as ISO 3166-2 codes.

### GeoNames implementation checkpoints

The recent commits recorded during this work are:

- `bd5e9cf` — `feat(geonames): persist country reference data`
- `f6592db` — `feat(geonames): import admin1 subdivisions`
- `f6337a3` — `data(geonames): add verified country and admin1 snapshot`
- `1553412` — `feat(geonames): add populated place importer`

The `1553412` commit was confirmed locally after the manifest was staged and committed; this record does not imply that this latest commit was pushed to the remote.

## Technology Stack

| Layer                         | Technology                                                                                        |
| ----------------------------- | ------------------------------------------------------------------------------------------------- |
| Frontend                      | Next.js App Router, React, TypeScript, Tailwind CSS                                               |
| Backend API                   | FastAPI, Pydantic v2                                                                              |
| ORM / Migrations              | SQLAlchemy 2.0, Alembic                                                                           |
| Primary database              | PostgreSQL 16                                                                                     |
| Test database                 | SQLite via the test fixture                                                                       |
| Cache / broker infrastructure | Redis 7                                                                                           |
| HTTP connectors               | `httpx`                                                                                           |
| Resume extraction             | PyMuPDF, `python-docx`                                                                            |
| Async task dependency         | Celery is installed; a dedicated worker service is not shown in the current Compose configuration |
| Container orchestration       | Docker Compose                                                                                    |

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
│   │   ├── api/v1/             # versioned FastAPI routes
│   │   ├── core/               # settings, security, database session
│   │   ├── models/             # user, profile, resume, job, geographic models
│   │   └── services/
│   │       ├── connectors/     # Greenhouse, Lever, Ashby ATS adapters
│   │       └── geonames/       # manifest, readers, parsers, normalization, importers
│   ├── data/geonames/          # local raw datasets + tracked manifest
│   └── tests/
└── frontend/
    └── src/app/                # login, onboarding, dashboard, profile, jobs, etc.
```

## Quick Start (Docker Compose)

1. Create the environment file:

   **PowerShell**

   ```powershell
   Copy-Item .env.example .env
   ```

   **macOS/Linux**

   ```bash
   cp .env.example .env
   ```

2. Start the services:

   ```bash
   docker compose up --build -d
   ```

3. Apply migrations (the backend container also runs migrations on startup):

   ```bash
   docker compose exec backend alembic upgrade head
   docker compose exec backend alembic current
   ```

   Expected current revision for this documentation snapshot: `0007 (head)`.

4. Run the backend test suite:

   ```bash
   docker compose exec backend pytest -v
   ```

5. Access the services:
   - Frontend: `http://localhost:3000`
   - Backend health: `http://localhost:8000/health` (if enabled in the current app)
   - FastAPI OpenAPI: `http://localhost:8000/api/v1/docs`

Do not commit `.env`, credentials, or raw GeoNames data files.

## GeoNames Dataset Snapshot

Raw files are stored locally under `backend/data/geonames/`, which is mounted into the backend container at `/app/data/geonames/` through the existing `./backend:/app` bind mount. No additional Compose volume is required.

The root `.gitignore` ignores all files in `/backend/data/geonames/` except `manifest.json`. This keeps large source files out of Git while versioning the dataset metadata needed to reproduce/verify the import.

The committed snapshot metadata is:

- Snapshot ID: `geonames-reference-2026-12-07`
- Retrieved at: `2026-12-07T14:15:25Z`
- Manifest: `backend/data/geonames/manifest.json`
- Source files: `countryInfo.txt`, `admin1CodesASCII.txt`, `cities500.zip`

| File                   |      Bytes | SHA-256                                                            |
| ---------------------- | ---------: | ------------------------------------------------------------------ |
| `countryInfo.txt`      |     32,112 | `79f8f59ea01cbb40438bf1856dd6c2ff201f03f8fc72d0530b2646aaf603ef04` |
| `admin1CodesASCII.txt` |    151,571 | `2e4867f5397acb056ea26377601b57af37cb4c81399770225018e9e439e91ad3` |
| `cities500.zip`        | 13,952,501 | `16f8d6af2fc976d7a3f0de3deeb0864d2d26c0a3cfe7ab4349d1230c32981965` |

Verify the manifest and all the three source files inside the backend container:

```bash
   docker compose exec backend python -c "from app.services.geonames.manifest import load_manifest, verify_manifest_files; m=load_manifest(); v=verify_manifest_files(m, required_filenames=['countryInfo.txt','admin1CodesASCII.txt', 'cities500.zip']); print(m.snapshot_id, list(v))"
```

The importers do not own the transaction. The caller must import countries first, Admin1 subdivisions second, and populated places third, ensuring parent records exist before dependent records are inserted. Importers flush but do not commit or roll back; the caller owns the enclosing transaction.

### GeoNames attribution

This product includes GeoNames geographical data made available under the Creative Commons Attribution 4.0 License (CC BY 4.0): <https://creativecommons.org/licenses/by/4.0/>. GeoNames data is provided as-is without warranty. Source: <https://www.geonames.org/>.

## Development and Verification Commands

```bash
# Current migration revision
docker compose exec backend alembic current

# Check ORM/migration drift
docker compose exec backend alembic check

# Full backend tests
docker compose exec backend pytest -v

# GeoNames-specific tests
docker compose exec backend pytest tests/services/geonames/ -v

# Importer-focused tests
docker compose exec backend pytest tests/services/geonames/test_importer.py -v

# Git whitespace and staged-diff checks
git diff --check
git diff --cached --check
```

## Roadmap After This Snapshot

1. Select the city reference dataset scope and implement the city parser/importer.
2. Decide and verify an ISO 3166-2 crosswalk before assigning official subdivision codes.
3. Add optional Admin2/district import only where hierarchy quality is verified.
4. Import multilingual GeoNames alternate names and preserve provenance/curated aliases.
5. Implement deterministic ATS location tokenization, place resolution, ambiguity/confidence handling, and posting-location persistence.
6. Integrate remote-work type and geographic eligibility classification into the live discovery flow.
7. Continue downstream matching, resume tailoring, human-approved application automation, tracking, notifications, and analytics phases.

The roadmap is not a statement that these items are already implemented.
