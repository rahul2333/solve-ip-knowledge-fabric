from __future__ import annotations

import json
import logging
import os
import signal
import threading
from typing import Any

from .s3_worker import S3FileEvent, process_s3_jsonl

LOGGER = logging.getLogger(__name__)


def consume_once(catalog: Any, sqs_client: Any, s3_client: Any, queue_url: str,
                 wait_seconds: int = 20) -> dict[str, int]:
    """Acknowledge a message only after every object has finished or already succeeded."""
    response = sqs_client.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=wait_seconds,
    )
    stats = {"received": 0, "acknowledged": 0, "deferred": 0}
    for message in response.get("Messages", []):
        stats["received"] += 1
        try:
            events = S3FileEvent.from_s3_notifications(json.loads(message["Body"]))
            for event in events:
                result = process_s3_jsonl(catalog, event, s3_client=s3_client)
                if result["status"] != "SUCCEEDED" and result.get("file_status") != "SUCCEEDED":
                    raise RuntimeError("object still leased by another worker")
            sqs_client.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
        except Exception as exc:
            LOGGER.warning("SQS message left for retry: %s", type(exc).__name__)
            stats["deferred"] += 1
        else:
            stats["acknowledged"] += 1
    return stats


def main() -> None:
    """Run the long-lived SQS worker using environment configuration."""
    try:
        import boto3
    except ImportError as exc:
        raise RuntimeError("Install production dependencies with: pip install -r requirements-prod.txt") from exc
    from .production import build_catalog
    from .settings import Settings

    queue_url = os.environ["IP_FABRIC_SQS_QUEUE_URL"]
    settings = Settings.from_env()
    if settings.backend != "postgres":
        raise ValueError("SQS worker requires IP_FABRIC_BACKEND=postgres")
    logging.basicConfig(level=settings.log_level)
    stopping = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    signal.signal(signal.SIGINT, lambda *_: stopping.set())
    catalog = build_catalog(settings)
    try:
        sqs, s3 = boto3.client("sqs"), boto3.client("s3")
        while not stopping.is_set():
            try:
                consume_once(catalog, sqs, s3, queue_url)
            except Exception as exc:
                LOGGER.warning("SQS receive failed: %s", type(exc).__name__)
                stopping.wait(5)
    finally:
        catalog.close()


if __name__ == "__main__":
    main()
