from typing import List, Optional
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    APP_ENV: str = "development"
    PROJECT_NAME: str = "JobSprint"
    API_V1_PREFIX: str = "/api/v1"

    SECRET_KEY: str = "dev-insecure-secret-key-change-in-production-123456"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 10080
    ALGORITHM: str = "HS256"

    DATABASE_URL: str = "postgresql+psycopg2://jobsprint:jobsprint_dev_password@postgres:5432/jobsprint_db"
    REDIS_URL: str = "redis://redis:6379/0"

    STORAGE_BACKEND: str = "local"
    LOCAL_STORAGE_PATH: str = "/app/storage"

    LLM_PROVIDER: str = "fallback"
    LLM_API_KEY: str = ""
    LLM_MODEL: str = "gpt-4o-mini"

    CORS_ORIGINS: List[str] = ["http://localhost:3000"]

    # Phase 2.5.4 database connection timeouts (no global statement/lock timeout)
    DB_POOL_TIMEOUT_SECONDS: int = 30
    DB_CONNECT_TIMEOUT_SECONDS: int = 10

    # Phase 2.5.7.3 Celery / broker / worker
    CELERY_BROKER_URL: str = ""
    CELERY_DISCOVERY_QUEUE: str = "discovery.dispatch"
    CELERY_WORKER_CONCURRENCY: int = 1

    # Phase 2.5.7.3 source dispatch service configuration
    DISCOVERY_DISPATCH_BATCH_LIMIT: int = 1
    DISCOVERY_DISPATCH_RESERVATION_TTL_SECONDS: float = 300.0
    DISCOVERY_DISPATCH_DELIVERY_TTL_SECONDS: float = 600.0
    DISCOVERY_DISPATCH_PUBLISH_ATTEMPT_BUDGET_SECONDS: float = 30.0
    DISCOVERY_DISPATCH_MAX_LIMIT: int = 10
    DISCOVERY_DISPATCH_STATEMENT_TIMEOUT_MS: int = 5000
    DISCOVERY_DISPATCH_LOCK_TIMEOUT_MS: int = 5000

    # Phase 2.5.8 recurring discovery schedule. Production deployments must
    # explicitly configure the interval and retry values; local development
    # uses bounded fallback values in DiscoverySchedulePolicy.
    DISCOVERY_SUCCESS_POLL_INTERVAL_SECONDS: Optional[int] = None
    DISCOVERY_PROVIDER_SUCCESS_POLL_INTERVAL_SECONDS: dict[str, int] = {}
    DISCOVERY_MIN_POLL_INTERVAL_SECONDS: Optional[int] = None
    DISCOVERY_MAX_POLL_INTERVAL_SECONDS: Optional[int] = None
    DISCOVERY_RETRY_BASE_SECONDS: Optional[int] = None
    DISCOVERY_RETRY_MAX_SECONDS: Optional[int] = None

    # Phase 2.5.7.3 worker startup readiness gate
    WORKER_READINESS_TIMEOUT_SECONDS: float = 60.0
    WORKER_READINESS_RETRY_INTERVAL_SECONDS: float = 2.0

    # Phase 2.5.8 WP3 dedicated discovery scheduler runtime
    DISCOVERY_SCHEDULER_TICK_INTERVAL_SECONDS: float = 5.0
    DISCOVERY_SCHEDULER_RECONCILIATION_INTERVAL_SECONDS: float = 300.0
    DISCOVERY_SCHEDULER_RECONCILIATION_BATCH_LIMIT: int = 100
    DISCOVERY_SCHEDULER_RECONCILIATION_STALE_SECONDS: float = 1800.0
    DISCOVERY_SCHEDULER_LOCK_HEALTH_CHECK_INTERVAL_SECONDS: float = 5.0
    DISCOVERY_SCHEDULER_SHUTDOWN_TIMEOUT_SECONDS: float = 30.0
    DISCOVERY_SCHEDULER_GREENHOUSE_ADMISSION_INTERVAL_SECONDS: Optional[float] = None
    DISCOVERY_SCHEDULER_LEVER_ADMISSION_INTERVAL_SECONDS: Optional[float] = None
    DISCOVERY_SCHEDULER_ASHBY_ADMISSION_INTERVAL_SECONDS: Optional[float] = None

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
