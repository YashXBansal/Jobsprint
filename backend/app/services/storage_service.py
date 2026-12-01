import hashlib
import os
import uuid
from pathlib import Path
from typing import Tuple
from app.core.config import settings


class StorageService:
    """Abstraction over local filesystem (dev) and S3-compatible object storage (prod)."""

    def __init__(self) -> None:
        self.base_path = Path(settings.LOCAL_STORAGE_PATH)
        self.base_path.mkdir(parents=True, exist_ok=True)

    def save_resume_file(self, user_id: uuid.UUID, filename: str, content: bytes) -> Tuple[str, str]:
        sha256 = hashlib.sha256(content).hexdigest()
        safe_ext = Path(filename).suffix.lower() or ".pdf"
        user_dir = self.base_path / "resumes" / str(user_id)
        user_dir.mkdir(parents=True, exist_ok=True)

        stored_name = f"{uuid.uuid4().hex}{safe_ext}"
        target_path = user_dir / stored_name
        target_path.write_bytes(content)

        relative_path = os.path.join("resumes", str(user_id), stored_name)
        return relative_path, sha256

    def read_file(self, relative_path: str) -> bytes:
        full_path = self.base_path / relative_path
        if not full_path.exists():
            raise FileNotFoundError(f"Stored file not found: {relative_path}")
        return full_path.read_bytes()