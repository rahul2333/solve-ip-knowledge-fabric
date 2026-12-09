from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any, Iterator

from .models import Document


@dataclass(frozen=True, slots=True)
class S3FileEvent:
    bucket: str
    key: str
    version_id: str | None
    etag: str

    @property
    def stream(self) -> str:
        return f"s3://{self.bucket}/{self.key}"

    @property
    def fingerprint(self) -> str:
        return self.version_id or self.etag.strip('"')

    @classmethod
    def from_s3_notification(cls, message: dict[str, Any]) -> "S3FileEvent":
        record = message["Records"][0]
        bucket = record["s3"]["bucket"]["name"]
        key = record["s3"]["object"]["key"]
        obj = record["s3"]["object"]
        return cls(bucket, key, obj.get("versionId"), obj["eTag"])


def iter_jsonl_bytes(body: Any, start_offset: int = 0, chunk_size: int = 1024 * 1024) -> Iterator[tuple[int, bytes]]:
    """Yield (next_byte_offset, line) from a seekable S3 range response body."""
    buffer = b""
    offset = start_offset
    while True:
        chunk = body.read(chunk_size)
        if not chunk:
            break
        buffer += chunk
        lines = buffer.splitlines(keepends=True)
        buffer = lines.pop() if lines and not lines[-1].endswith((b"\n", b"\r")) else b""
        for raw in lines:
            offset += len(raw)
            yield offset, raw.rstrip(b"\r\n")
    if buffer:
        offset += len(buffer)
        yield offset, buffer


def process_s3_jsonl(catalog: Any, event: S3FileEvent, lease_seconds: int = 900) -> dict[str, Any]:
    """Process one immutable S3 JSONL object with retry-safe progress.

    Requires boto3 only in the production worker environment. The event identity makes
    duplicate S3 notifications harmless, while the byte checkpoint enables range resume.
    """
    try:
        import boto3
    except ImportError as exc:
        raise RuntimeError("Install production dependencies with: pip install -r requirements-prod.txt") from exc
    claim = catalog.claim_file(event.stream, event.fingerprint, lease_seconds)
    if claim is None:
        return {"status": "SKIPPED", "stream": event.stream, "fingerprint": event.fingerprint}
    offset = int(claim["checkpoint_offset"])
    processed = 0
    invalid = 0
    s3 = boto3.client("s3")
    try:
        request: dict[str, Any] = {"Bucket": event.bucket, "Key": event.key}
        if event.version_id:
            request["VersionId"] = event.version_id
        if offset:
            request["Range"] = f"bytes={offset}-"
        response = s3.get_object(**request)
        for next_offset, raw_bytes in iter_jsonl_bytes(response["Body"], offset):
            raw = raw_bytes.decode("utf-8", errors="replace")
            if not raw.strip():
                catalog.progress_file(event.stream, event.fingerprint, next_offset, 0)
                continue
            try:
                catalog.upsert(Document.from_payload(json.loads(raw)))
            except (ValueError, json.JSONDecodeError, TypeError) as exc:
                invalid += 1
                catalog.record_dead_letter(event.stream, processed + 1, raw, str(exc), event.fingerprint)
            processed += 1
            offset = next_offset
            catalog.progress_file(event.stream, event.fingerprint, offset, 1)
        catalog.complete_file(event.stream, event.fingerprint, offset)
        return {"status": "SUCCEEDED", "stream": event.stream, "records": processed, "invalid": invalid,
                "offset": offset}
    except Exception as exc:
        catalog.fail_file(event.stream, event.fingerprint, str(exc))
        raise


def event_fingerprint(event: S3FileEvent) -> str:
    return hashlib.sha256(f"{event.stream}:{event.fingerprint}".encode()).hexdigest()
