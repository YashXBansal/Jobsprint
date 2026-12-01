# JobSprint — Autonomous AI Job Search & Application Agent

JobSprint is a personal AI job-hunting and recruitment pipeline platform designed with zero-fabrication guardrails, deterministic scoring, and human-in-the-loop application approvals.

## Current Status: Phase 1 Complete

- Multi-tenant PostgreSQL schema with Alembic migrations (`0001_initial_phase1_schema`).
- JWT + HttpOnly cookie authentication (`/api/v1/auth/*`).
- Resume Ingestion Engine supporting PDF (`PyMuPDF`) and DOCX (`python-docx`) with versioned Master Resume storage.
- Structured extraction with explicit `needs_confirmation` flags for legal, graduation, and work-authorization fields.
- Dark-mode Next.js App Router dashboard, onboarding wizard, verified profile editor, and Resume Lab.

## Quick Start (Docker Compose)

1. **Create your environment file:**
   ```bash
   cp .env.example .env
   ```
