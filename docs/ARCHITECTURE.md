# JobSprint System Architecture

**Architecture snapshot:** 7 December 2026
**Database migration head:** `0007`
**Geographic reference rows imported:** 4,117 (252 country records + 3,865 Admin1 subdivisions)

This document records the implemented architecture and explicitly separates active components from database foundations and planned runtime workflows.

## 1. System Overview

JobSprint is a multi-tenant candidate and job-discovery platform. The architecture prioritizes deterministic processing, provenance, zero-fabrication guardrails, idempotent source ingestion, and explicit human approval for consequential application actions.

```text
Candidate / Browser
        |
        v
Next.js App Router Frontend
        |
        | /api/v1/*  (Bearer JWT and/or HttpOnly cookie)
        v
FastAPI Backend
   |       |        |
   |       |        +--> LLMProvider / deterministic extraction fallback
   |       +----------> StorageService (resume files and versions)
   +------------------> SQLAlchemy services and models
                            |
             +--------------+-----------------+
             |                                |
             v                                v
       PostgreSQL                         Redis
       primary database                   broker/cache infrastructure
             |
             +--> candidate/profile/resume data
             +--> job sources, jobs, source postings, discovery runs
             +--> geographic places, aliases, regions, posting locations,
                  remote eligibility and candidate location preferences
```

Docker Compose currently defines PostgreSQL, Redis, backend, and frontend services. Celery is present as a backend dependency, but the current `docker-compose.yml` inspected for this snapshot does not define a dedicated Celery worker service. Do not assume asynchronous discovery execution is active solely because Redis and the Celery package are present.

## 2. Service Boundaries

### Frontend — `frontend/`

- Next.js App Router, React, TypeScript, and Tailwind CSS.
- Public login/onboarding surfaces are separated from authenticated application routes.
- Authenticated shell includes shared navigation and pages for dashboard, profile, and Resume Lab. Earlier Phase 2 notes also describe job-discovery/dossier surfaces, but their current runtime integration has not been verified in this review.
- API calls use the frontend API helper; exact authentication behavior is governed by the current backend configuration.

### Backend API — `backend/app/`

- FastAPI with Pydantic v2 request/response validation.
- SQLAlchemy 2.0 ORM and Alembic migrations.
- Versioned API routes are mounted under `/api/v1`; the health route is registered at `/health`.
- Database sessions are created through `app.core.database.SessionLocal`; request dependencies close sessions after use.
- **Live route check (7 December 2026):** OpenAPI listed authentication (`/auth/*`) and profile/resume (`/profile*`) routes only. No `/jobs*` or discovery routes were registered in the running schema. See `docs/API_SPEC.md` for the verified path list.

### Storage — `StorageService`

- Local development storage is mounted at `/app/storage` through the `resume_storage` Docker volume.
- Resume files are user-scoped and SHA-256 deduplicated according to the storage service design.
- A storage abstraction is retained so a different backing store can be introduced without changing domain services.

### AI / extraction — `LLMProvider` and `ResumeParser`

- LLM integration is provider-abstracted and configured through environment settings.
- Structured extraction uses schema validation and deterministic fallback behavior.
- Candidate-sensitive values remain unconfirmed until reviewed by the candidate.

### Job connector layer — `backend/app/services/connectors/`

- `BaseConnector` provides shared request behavior, timeout/retry handling, and connector error types.
- `RawJobPosting` is the provider-independent intermediate representation.
- Greenhouse, Lever, and Ashby connectors translate provider payloads into that representation.
- Lever supports global and EU API regions.
- Ashby postings may not provide a stable external job ID; the data model therefore permits `external_job_id = NULL`, with canonical URL used as an alternate identity path.
- These adapters are service-layer components. Their presence does not mean job-discovery HTTP routes, source orchestration, or end-to-end UI integration are active.
- Manual URL extraction is not verified as implemented; the 7 December 2026 backend code search did not find JSON-LD `JobPosting`, OpenGraph, or ATS URL extraction logic.

### Job normalization and eligibility — `job_normalizer.py`, `entry_level_classifier.py`

- `JobNormalizer` converts raw connector records into a provider-independent normalized representation.
- It handles title/URL/location normalization, employment/workplace mapping, description fields, salary validation, skill extraction, and deterministic deduplication inputs.
- `EntryLevelClassifier` independently evaluates entry-level evidence and returns a classification, confidence, reason, and matched signals.
- Both are designed as stateless, deterministic transformations without database writes, external API calls, or candidate profile dependencies.

### GeoNames reference-data subsystem — `backend/app/services/geonames/`

- Manifest parsing and schema validation.
- Chunked SHA-256 and byte-size verification.
- Safe dataset filename/path checks and symlink rejection.
- Strict UTF-8 streaming TSV and ZIP-member reading without extracting archives.
- Country and Admin1 record parsing.
- Unicode-aware canonical geographic-name normalization.
- Country/Admin1 persistence importers with explicit transaction ownership.

## 3. Database and Migration Architecture

PostgreSQL is the application database. SQLite is used by the backend test fixture. JSON-bearing ORM models use the shared cross-dialect `JSONType` abstraction (PostgreSQL JSONB variant, SQLite JSON) where supported by the model definitions.

### Migration history

| Revision | Purpose |
|---|---|
| `0001` | Initial Phase 1 schema: users, candidate profiles, education, skills, projects, certifications, resumes, resume versions, and audit logs. |
| `0002` | Adds project dates and certification details. |
| `0003` | Adds Phase 2 job discovery tables: job sources, jobs, source postings, job skills, and discovery runs. |
| `0004` | Adds non-negative constraints for job experience and salary-related values. |
| `0005` | Adds discovery/location enhancements, including source API region and requisition/snapshot metadata plus geographic, posting-location, remote-eligibility, region, preference, lease, and outbox schema foundations. |
| `0006` | Adds geographic `identity_key`, curation/provenance and resolution metadata, and backfills stable identity values for existing places. |
| `0007` | Adds nullable geographic population and GeoNames alternate-name provenance/flags with language-aware uniqueness rules. |

The currently inspected database reported `0007 (head)`.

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

- `JobSource` — configured provider/company board source and source lifecycle metadata.
- `Job` — canonical job-level aggregate.
- `JobSourcePosting` — source-specific representation of a job from one ATS posting.
- `JobSkill` — extracted skill relationship for a job.
- `DiscoveryRun` — source/batch discovery execution tracking.

Migration `0005` adds schema support for source regions, requisition IDs, normalized source snapshots, source execution leases/outbox, location, and remote eligibility. The exact operational state of each asynchronous worker/orchestration behavior must be verified against current service/task/router code; schema existence alone does not prove worker activation.

### Geographic entities

#### `GeographicPlace` / `geographic_places`

The place model supports country, subdivision, city, and district tiers. Relevant fields include:

- UUID primary key.
- `identity_key` — deterministic natural identity, unique.
- `name` and `normalized_name`.
- `place_type`.
- `country_code` (ISO 3166-1 alpha-2).
- `subdivision_code` (nullable; only set when an ISO 3166-2 mapping is actually verified).
- `parent_place_id` self-reference for hierarchy.
- Latitude/longitude.
- `geonames_id` with uniqueness.
- Nullable `population`.
- `is_curated` protection flag.

#### `GeographicPlaceAlias` / `geographic_place_aliases`

Stores alternate names and their provenance, including language, GeoNames alternate-name ID, source classification, and preferred/short/colloquial/historic/curated flags. Migration `0007` refines uniqueness to account for language and nullable language values. The alias schema is present, but the `alternateNamesV2.zip` dataset has not been imported in this snapshot.

#### Regions and posting-level geography

- `GeographicRegion` and `GeographicRegionMembership` represent named regions/metros and member places.
- `JobSourcePostingLocation` supports multiple office locations per source posting, ordinal ordering, a place reference, raw text, and resolution status.
- `JobSourcePostingRemoteEligibility` stores remote mechanics separately from geographic scope, including allowed countries/regions where applicable.
- `CandidateLocationPreference` stores candidate location preferences independently of a job's physical location or remote eligibility.

## 4. Geographic Identity and Hierarchy Rules

Canonical identity policy:

| Entity | Identity key | Notes |
|---|---|---|
| Country | `country:<ISO_ALPHA2>` | Example: `country:IN`. |
| Admin1 subdivision without a verified ISO crosswalk | `geoname:<geonames_id>` | `subdivision_code` remains `NULL`. |
| Subdivision with a separately verified ISO 3166-2 mapping | `iso3166-2:<FULL_CODE>` | Only use after authoritative crosswalk verification; not populated by the current snapshot. |
| Future GeoNames city/district | `geoname:<geonames_id>` | Planned for later import tiers. |
| Historical backfilled row without an external canonical identity | `legacy:place:<uuid>` | Reserved for legacy rows; not assigned to new source imports. |

Country rows have no parent. An Admin1 subdivision points to the country row UUID. Future cities should link to a subdivision when a valid subdivision parent exists, otherwise to the country. Districts should only be imported where country-specific Admin2 hierarchy semantics are verified.

The raw GeoNames Admin1 code is not itself an ISO 3166-2 code. No automatic FIPS-to-ISO or GeoNames-code-to-ISO substitution is allowed.

## 5. GeoNames Dataset Verification and Import Flow

### Dataset directory and container mapping

```text
backend/data/geonames/                 # host path
    manifest.json                      # tracked in Git
    countryInfo.txt                    # ignored raw source file
    admin1CodesASCII.txt               # ignored raw source file
```

The existing Docker bind mount `./backend:/app` exposes this directory inside the backend container at `/app/data/geonames/`. `docker-compose.yml` did not require a new volume for this dataset.

The root `.gitignore` rule ignores `/backend/data/geonames/*` and explicitly re-includes `manifest.json`. Raw downloads are excluded from Git; the manifest is versioned.

### Manifest contract

The strict manifest schema contains:

- `schema_version`
- `snapshot_id`
- `retrieved_at` (UTC)
- `files`, each with `source_url`, `sha256`, and `size_bytes`
- ZIP entries may additionally declare `expected_members`

The loader validates exact keys, JSON syntax/UTF-8, duplicate JSON keys, timestamp timezone, HTTPS source URL, safe basenames, 64-character SHA-256 syntax, integer byte sizes, and ZIP member declarations. Verification rejects missing files, symlinks, unsafe/out-of-root paths, size mismatches, and checksum mismatches.

### Reader and parser boundaries

- Readers stream TSV rows and ZIP members without loading full large datasets into memory.
- UTF-8 decoding is strict; invalid bytes are not silently replaced.
- ZIP member names are checked against manifest declarations; archives are validated without extracting members to disk.
- Parsers map positional source columns to typed country/Admin1 records, validate required fields and numeric values, reject duplicates, and report line context.
- `ascii_name` from Admin1 parser records is not currently persisted by the Admin1 importer.

### Normalization rules

`normalize_geographic_name` uses Unicode normalization and case folding with script-aware combining-mark treatment. Latin diacritics attached to Latin bases are normalized away for lookup; combining marks in non-Latin scripts are preserved where needed, as are ZWJ/ZWNJ. Punctuation/symbols become separators, whitespace is collapsed, control characters are discarded, and empty/invalid or over-length normalized values are rejected rather than silently truncated.

The implementation sequence recorded for this geographic track is:

- **2.4B.2.1 — Migration 0007 / ORM update:** nullable population on places and GeoNames alternate-name provenance/flags and uniqueness metadata on aliases.
- **2.4B.2.2 — Dataset infrastructure:** exception hierarchy, strict manifest loading and checksum verification, streaming TSV/ZIP readers, parser validation, and the GeoNames infrastructure tests.
- **2.4B.2.3 — Country/Admin1 import:** transaction-owned imports for country and first-level subdivision reference data.

The earlier identity/resolution schema foundation is migration `0006`.

### Import transaction and reconciliation

The importer caller owns the database transaction:

```python
with SessionLocal() as session:
    with session.begin():
        import_countries(session, country_file)
        import_admin1_divisions(session, admin1_file)
```

The importer functions call `flush()` but do not commit or roll back. The first import was performed in one transaction; any exception before the transaction boundary exited would roll back both datasets.

Identity reconciliation queries for either the canonical `identity_key` or incoming `geonames_id`. It inserts on no match, updates a single coherent match, claims an incoming GeoNames ID only where the existing value is `NULL`, and raises a persistence conflict for split-brain/different-identity/different-non-null-ID cases. Structural invariants are checked before curated-row protection. Curated place rows are counted but not overwritten.

Country import updates source-authoritative country name/normalized-name/population values and can clear population when the source snapshot is null. Admin1 import updates name/normalized name and claims a null GeoNames ID; it preserves existing population and coordinates. New Admin1 rows currently have null population and coordinates.

## 6. Current GeoNames Snapshot and Verified Database State

Snapshot ID: `geonames-reference-2026-12-07`
Retrieved at: `2026-12-07T08:55:40Z`

| Dataset file | Bytes | SHA-256 |
|---|---:|---|
| `countryInfo.txt` | 32,112 | `79f8f59ea01cbb40438bf1856dd6c2ff201f03f8fc72d0530b2646aaf603ef04` |
| `admin1CodesASCII.txt` | 151,571 | `2e4867f5397acb056ea26377601b57af37cb4c81399770225018e9e439e91ad3` |

Verified persistence totals:

| Place type | Rows |
|---|---:|
| Country | 252 |
| Subdivision (Admin1) | 3,865 |
| **Total** | **4,117** |

Post-import read-only verification reported:

- Orphaned subdivisions: `0`
- Country-code/parent mismatches: `0`
- Invalid canonical identities: `0`
- Missing GeoNames IDs: `0`
- Countries represented in Admin1 dump: `228`
- India Admin1 records in this snapshot: `36`

## 7. Discovery, Deduplication, and Remote-Eligibility Principles

The Phase 2 design separates source postings from canonical jobs:

- A `Job` is the cross-source canonical aggregate.
- A `JobSourcePosting` preserves each provider's representation and source-specific fields.
- Content hashes should be deterministic and versioned so meaningful changes can be detected without treating fetch timestamps as content changes.
- Deduplication should be conservative. Similar titles alone are not sufficient to merge roles; requisition identifiers, canonical URLs, company/title/employment/workplace agreement, and description evidence are stronger signals.
- Source-specific data should remain attached to the source posting. Canonical job fields are derived/aggregated and must not erase conflicting provider-specific evidence.
- `is_prospect` talent-pool entries should not be silently treated as actionable job openings.

Physical locations and remote eligibility are distinct:

- `JobSourcePostingLocation` records physical office/work locations, including multiple locations and unresolved/ambiguous statuses.
- `JobSourcePostingRemoteEligibility` records remote mode (onsite, hybrid, fully remote, or unknown) separately from geographic scope (none, worldwide, country list, region list, or unknown).
- A generic `Remote` label is not proof of worldwide eligibility.
- A company headquarters address is not automatically a work-location or remote-eligibility restriction.

These are the architectural invariants for the location/discovery pipeline. Do not claim the complete live resolver/classifier pipeline is wired until its service and integration tests are verified.

## 8. Zero-Fabrication and Human-Control Invariants

- Never infer work authorization, sponsorship needs, graduation status, or demographic answers.
- Extracted resume facts remain unverified until candidate confirmation.
- Do not classify personal projects or virtual job simulations as full-time corporate employment.
- Deterministic eligibility evidence must be explainable and distinguish unknown/conflicting cases from positive/negative classification.
- Never submit an application without an explicit persisted human approval record.
- Never infer remote geographic scope from the candidate's preferred locations or from an unqualified `Remote` string.
- Never silently assign official ISO subdivision codes from unverified source codes.

## 9. Testing and Verification Strategy

- Backend model/API/service tests use the configured SQLite test database where possible; PostgreSQL-specific behavior and migrations are verified against the Compose PostgreSQL service.
- Connector tests mock HTTP responses to isolate provider parsing from external availability.
- GeoNames tests use temporary synthetic datasets and do not require external downloads or production database writes.
- Importer tests validate insert/update idempotency, canonical identity reconciliation, parent hierarchy, curated-row protection, and transaction rollback.

Latest recorded verification for this snapshot:

| Test scope | Result |
|---|---:|
| Importer tests | 34 passed |
| GeoNames test package | 150 passed |
| Full backend suite | 314 collected; all passed |
| Alembic current | `0007 (head)` |

## 10. Known Gaps / Next Architectural Steps

1. City dataset selection and import (`cities1000.zip` or another defined population scope).
2. Admin2/district data only where the source hierarchy is trustworthy and explicitly mapped.
3. `alternateNamesV2.zip` ingestion into `GeographicPlaceAlias` with provenance and language flags.
4. Authoritative ISO 3166-2 crosswalk validation before setting `subdivision_code`.
5. Global location tokenization, country/subdivision/city matching, alias lookup, confidence scoring, and ambiguity preservation.
6. Live integration of structured posting locations and remote eligibility into the ATS normalization/persistence flow.
7. Implement and register the job-discovery HTTP API, connect ATS adapters to persistence/orchestration, and verify the end-to-end frontend flow; the live OpenAPI schema currently exposes no job routes.
8. Implement and test manual URL extraction if it remains in scope.
9. Verify discovery orchestration, Celery worker deployment, outbox dispatcher, and any `/discovery/runs` APIs before documenting them as operational.
10. Downstream job matching/scoring, resume tailoring, approval-gated application automation, tracking, notification, and analytics phases.

## 11. GeoNames Attribution

This product includes GeoNames geographical data made available under the Creative Commons Attribution 4.0 License (CC BY 4.0): <https://creativecommons.org/licenses/by/4.0/>. GeoNames data is provided as-is without warranty. Source: <https://www.geonames.org/>.
