from sqlalchemy import JSON
from sqlalchemy.dialects.postgresql import JSONB

# SQLite -> JSON
# PostgreSQL -> JSONB
JSONType = JSON().with_variant(JSONB(), "postgresql")