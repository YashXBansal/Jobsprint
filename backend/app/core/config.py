from typing import List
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

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
