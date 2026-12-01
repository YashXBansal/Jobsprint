#### `docs/ARCHITECTURE.md`
```markdown
# JobSprint System Architecture

## Service Boundaries
1. **Frontend (`frontend/`)**: Next.js 14 App Router, TypeScript, Tailwind CSS. Enforces dark-mode operational UI and consumes `/api/v1/*`.
2. **Backend API (`backend/app/`)**: FastAPI + Pydantic v2 + SQLAlchemy 2.0 + Alembic.
3. **Storage Layer (`StorageService`)**: SHA-256 deduplicated, user-scoped file storage for original resumes and generated PDFs.
4. **AI Abstraction (`LLMProvider`)**: Enforces strict JSON schema outputs at `temperature=0.0` with automatic fallback to deterministic parsers.
5. **Workers (Phases 2–7)**: Celery + Redis queues separated into Discovery, Matching, Resume Generation, Playwright Automation, and Notification workers.

## Zero-Fabrication & Safety Invariants
- Never infer work authorization, graduation status, salary expectations, or demographic answers.
- Never classify personal projects or virtual job simulations as full-time corporate employment.
- Never submit applications without an explicit database approval record.