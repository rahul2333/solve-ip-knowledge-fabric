from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any, Iterator
from urllib.parse import unquote_plus

from .ingest import reject_nonfinite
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
    def from_s3_record(cls, record: dict[str, Any]) -> "S3FileEvent":
        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])
        obj = record["s3"]["object"]
        return cls(bucket, key, obj.get("versionId"), obj["eTag"])

    @classmethod
    def from_s3_notification(cls, message: dict[str, Any]) -> "S3FileEvent":
        events = cls.from_s3_notifications(message)
        if len(events) != 1:
            raise ValueError("expected exactly one S3 object event")
        return events[0]

    @classmethod
    def from_s3_notifications(cls, message: dict[str, Any]) -> list["S3FileEvent"]:
        if message.get("Event") == "s3:TestEvent":
            return []
        events = []
        for record in message.get("Records", []):
            obj = record["s3"]["object"]
            bucket = record["s3"]["bucket"]["name"]
            version = obj.get("versionId") or None
            etag = obj.get("eTag", "")
            if version in (None, "null") and not etag.strip('"'):
                raise ValueError("S3 event must identify an immutable version or ETag")
            events.append(cls(bucket, unquote_plus(obj["key"]), None if version == "null" else version, etag))
        if not events:
            raise ValueError("S3 notification contains no records")
        return events

    @classmethod
    def from_s3_record(cls, record: dict[str, Any]) -> "S3FileEvent":
        return cls.from_s3_notifications({"Records": [record]})[0]


def iter_jsonl_bytes(body: Any, start_offset: int = 0, chunk_size: int = 1024 * 1024) -> Iterator[tuple[int, bytes]]:
    """Yield (next_byte_offset, line) from a seekable S3 range response body."""
    buffer = b""
    offset = start_offset
    while True:
        chunk = body.read(chunk_size)
        if not chunk:
            break
        buffer += chunk
        while b"\n" in buffer:
            raw, buffer = buffer.split(b"\n", 1)
            raw = raw + b"\n"
            offset += len(raw)
            yield offset, raw.rstrip(b"\r\n")
    if buffer:
        offset += len(buffer)
        yield offset, buffer


def process_s3_jsonl(catalog: Any, event: S3FileEvent, lease_seconds: int = 900,
                     s3_client: Any | None = None) -> dict[str, Any]:
    """Process one immutable S3 JSONL object with retry-safe progress.

    Requires boto3 only in the production worker environment. The event identity makes
    duplicate S3 notifications harmless, while the byte checkpoint enables range resume.
    """
    if s3_client is None:
        try:
            import boto3
        except ImportError as exc:
            raise RuntimeError("Install production dependencies with: pip install -r requirements-prod.txt") from exc
        s3_client = boto3.client("s3")
    if not event.fingerprint:
        raise ValueError("S3 event must identify an immutable version or ETag")
    claim = catalog.claim_file(event.stream, event.fingerprint, lease_seconds)
    if claim is None:
        existing = catalog.register_file(event.stream, event.fingerprint)
        return {"status": "SKIPPED", "stream": event.stream, "fingerprint": event.fingerprint,
                "file_status": existing["status"]}
    offset = int(claim["checkpoint_offset"])
    previous_records = int(claim.get("records_processed", 0))
    processed = invalid = 0
    s3 = s3_client
    try:
        request: dict[str, Any] = {"Bucket": event.bucket, "Key": event.key}
        if event.version_id:
            request["VersionId"] = event.version_id
        else:
            request["IfMatch"] = '"' + event.etag.strip('"') + '"'
        if offset:
            request["Range"] = f"bytes={offset}-"
        try:
            response = s3.get_object(**request)
        except Exception as exc:
            error = getattr(exc, "response", {}).get("Error", {}).get("Code")
            if not offset or error not in ("InvalidRange", "RequestedRangeNotSatisfiable", "416"):
                raise
            head = {key: value for key, value in request.items() if key != "Range"}
            if s3.head_object(**head)["ContentLength"] != offset:
                raise
            catalog.complete_file(event.stream, event.fingerprint, offset)
            return {"status": "SUCCEEDED", "stream": event.stream, "records": 0, "invalid": 0, "offset": offset}
        body = response["Body"]
        for next_offset, raw_bytes in iter_jsonl_bytes(body, offset):
            raw = raw_bytes.decode("utf-8", errors="backslashreplace")
            if not raw.strip():
                catalog.progress_file(event.stream, event.fingerprint, next_offset, 0)
                offset = next_offset
                continue
            try:
                catalog.upsert(Document.from_payload(json.loads(raw_bytes.decode("utf-8"), parse_constant=reject_nonfinite)))
            except (ValueError, json.JSONDecodeError, TypeError, UnicodeDecodeError, RecursionError) as exc:
                invalid += 1
                catalog.record_dead_letter(event.stream, previous_records + processed + 1, raw, str(exc), event.fingerprint)
            processed += 1
            offset = next_offset
            catalog.progress_file(event.stream, event.fingerprint, offset, 1)
        catalog.complete_file(event.stream, event.fingerprint, offset)
        return {"status": "SUCCEEDED", "stream": event.stream, "records": processed, "invalid": invalid,
                "offset": offset}
    except Exception as exc:
        catalog.fail_file(event.stream, event.fingerprint, str(exc))
        raise
    finally:
        if 'body' in locals() and body is not None:
            body.close()


def event_fingerprint(event: S3FileEvent) -> str:
    return hashlib.sha256(f"{event.stream}:{event.fingerprint}".encode()).hexdigest()
