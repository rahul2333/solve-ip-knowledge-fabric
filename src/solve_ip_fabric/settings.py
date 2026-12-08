from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    backend: str = "sqlite"
    database_url: str = "data/catalog.sqlite"
    host: str = "0.0.0.0"
    port: int = 8080
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "Settings":
        backend = os.getenv("IP_FABRIC_BACKEND", "sqlite").lower()
        if backend not in {"sqlite", "postgres"}:
            raise ValueError("IP_FABRIC_BACKEND must be sqlite or postgres")
        return cls(
            backend=backend,
            database_url=os.getenv("IP_FABRIC_DATABASE_URL", "data/catalog.sqlite"),
            host=os.getenv("IP_FABRIC_HOST", "0.0.0.0"),
            port=int(os.getenv("IP_FABRIC_PORT", "8080")),
            log_level=os.getenv("IP_FABRIC_LOG_LEVEL", "INFO").upper(),
        )
