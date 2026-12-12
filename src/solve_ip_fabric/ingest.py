from __future__ import annotations

import json
import hashlib
from pathlib import Path
from typing import Any

from .models import Document
from .storage import Catalog


def reject_nonfinite(value: str):
    raise ValueError(f"invalid JSON constant: {value}")


def ingest_jsonl(catalog: Catalog, path: str | Path, stream: str | None = None) -> dict[str, Any]:
    path = Path(path)
    stream = stream or str(path.resolve())
    fingerprint = file_fingerprint(path)
    claim = catalog.claim_file(stream, fingerprint)
    if claim is None:
        existing = catalog.register_file(stream, fingerprint)
        return {"inserted_or_updated": 0, "unchanged": 0, "invalid": 0,
                "last_line": catalog.checkpoint(f"{stream}#{fingerprint}"),
                "status": existing["status"], "already_processed": True}
    checkpoint_stream = f"{stream}#{fingerprint}"
    start_line = catalog.checkpoint(checkpoint_stream)
    inserted = updated = skipped = invalid = 0
    try:
        with path.open("rb") as handle:
            for line_number, raw in enumerate(handle, start=1):
                if line_number <= start_line:
                    continue
                raw_bytes = raw.rstrip(b"\r\n")
                if not raw_bytes.strip():
                    catalog.save_checkpoint(checkpoint_stream, line_number)
                    catalog.progress_file(stream, fingerprint, line_number, 0)
                    continue
                try:
                    raw_text = raw_bytes.decode("utf-8")
                    document = Document.from_payload(json.loads(raw_text, parse_constant=reject_nonfinite))
                except (ValueError, json.JSONDecodeError, TypeError, RecursionError) as exc:
                    invalid += 1
                    catalog.record_dead_letter(
                        stream, line_number, raw_bytes.decode("utf-8", errors="backslashreplace"), str(exc), fingerprint
                    )
                else:
                    if catalog.upsert(document):
                        inserted += 1
                    else:
                        skipped += 1
                catalog.save_checkpoint(checkpoint_stream, line_number)
                catalog.progress_file(stream, fingerprint, line_number, 1)
        catalog.complete_file(stream, fingerprint, catalog.checkpoint(checkpoint_stream))
    except Exception as exc:
        catalog.fail_file(stream, fingerprint, str(exc))
        raise
    return {"inserted_or_updated": inserted, "unchanged": skipped, "invalid": invalid,
            "last_line": catalog.checkpoint(checkpoint_stream), "status": "SUCCEEDED",
            "already_processed": False}


def file_fingerprint(path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Return a content identity so replacing a file at the same path starts fresh."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()
