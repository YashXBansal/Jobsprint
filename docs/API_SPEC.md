# JobSprint API v1 Specification (Phase 1)

Base URL: `/api/v1`

## Authentication

- `POST /auth/register` — Register candidate account and initialize empty `CandidateProfile`.
- `POST /auth/login` — Authenticate and set `HttpOnly` cookie + return Bearer JWT.
- `POST /auth/logout` — Clear session cookie.
- `GET /auth/me` — Return authenticated user metadata.

## Candidate Profile & Resumes

- `GET /profile` — Retrieve full candidate profile (identity, eligibility, education, skills, projects, certifications).
- `PATCH /profile` — Update and verify candidate profile fields; marks edited sections `is_verified = true`.
- `POST /profile/resume` — Multipart upload (`PDF` or `DOCX`). Extracts text, archives original file as next Master Resume version, and populates unverified extracted profile sections.
- `GET /profile/resumes` — List canonical Master Resume and all historical versions.
- `GET /profile/resumes/versions/{version_id}/download` — Download original uploaded file bytes.
