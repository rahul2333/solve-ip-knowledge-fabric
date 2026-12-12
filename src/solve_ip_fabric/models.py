from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(slots=True)
class Document:
    external_id: str
    source: str
    record_type: str
    title: str
    body: str
    published_at: str | None = None
    version: str | None = None
    language: str = "en"
    metadata: dict[str, Any] = field(default_factory=dict)
    related_ids: list[str] = field(default_factory=list)

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "Document":
        if not isinstance(payload, dict):
            raise ValueError("record must be a JSON object")
        required = ("external_id", "source", "record_type", "title", "body")
        missing = [name for name in required if not isinstance(payload.get(name), str) or not payload[name].strip()]
        if missing:
            raise ValueError(f"missing or invalid required fields: {', '.join(missing)}")
        related = payload.get("related_ids", [])
        if not isinstance(related, list) or any(not isinstance(item, str) for item in related):
            raise ValueError("related_ids must be a list of strings")
        metadata = payload.get("metadata", {})
        if not isinstance(metadata, dict):
            raise ValueError("metadata must be an object")
        for name in ("published_at", "version", "language"):
            value = payload.get(name)
            if value is not None and not isinstance(value, str):
                raise ValueError(f"{name} must be a string or null")
        return cls(
            external_id=payload["external_id"].strip(),
            source=payload["source"].strip(),
            record_type=payload["record_type"].strip(),
            title=payload["title"].strip(),
            body=payload["body"].strip(),
            published_at=payload.get("published_at"),
            version=payload.get("version"),
            language=payload.get("language", "en"),
            metadata=metadata,
            related_ids=related,
        )
