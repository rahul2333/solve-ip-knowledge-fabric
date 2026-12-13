import json
import unittest
from unittest.mock import Mock

import os
import test_qa_e2e as qa
from test_qa_e2e import doc, record
from solve_ip_fabric.s3_worker import S3FileEvent, process_s3_jsonl
from solve_ip_fabric.sqs_worker import consume_once


# Use the same disposable PostgreSQL fixture as the acceptance suite without inheriting its tests.
@unittest.skipUnless(os.environ.get("IP_FABRIC_TEST_POSTGRES_URL"),
                     "disposable PostgreSQL URL not provided")
class Followup(unittest.TestCase):
    setUp = qa.PostgresEndToEnd.setUp
    catalog = qa.PostgresEndToEnd.catalog

    def test_sqs_active_lease_does_not_ack(self):
        import boto3
        from moto import mock_aws
        with mock_aws(), self.catalog() as c:
            sqs = boto3.client("sqs", region_name="us-east-1")
            url = sqs.create_queue(QueueName="qa-lease", Attributes={"VisibilityTimeout":"0"})["QueueUrl"]
            bucket, key, etag = "qa-fixture-bucket", "leased.jsonl", "leased-etag"
            event = S3FileEvent(bucket, key, None, etag)
            self.assertIsNotNone(c.claim_file(event.stream, event.fingerprint))
            notification = {"Records":[{"s3":{"bucket":{"name":bucket},"object":{"key":key,"eTag":etag}}}]}
            sqs.send_message(QueueUrl=url, MessageBody=json.dumps(notification))
            never_called_s3 = Mock()
            result = consume_once(c, sqs, never_called_s3, url, wait_seconds=0)
            never_called_s3.get_object.assert_not_called()
            self.assertEqual(result,dict(received=1,acknowledged=0,deferred=1))
            self.assertEqual(len(sqs.receive_message(QueueUrl=url).get("Messages", [])),1)

    def test_s3_final_offset_includes_trailing_blank_lines(self):
        import boto3
        from moto import mock_aws
        with mock_aws(), self.catalog() as c:
            s3 = boto3.client("s3", region_name="us-east-1")
            bucket, key = "qa-fixture-bucket", "trailing.jsonl"
            s3.create_bucket(Bucket=bucket)
            payload = record(doc()) + b"\r\n"
            versions = s3.put_object(Bucket=bucket, Key=key, Body=payload)
            event = S3FileEvent(bucket,key,None,versions["ETag"])
            result = process_s3_jsonl(c,event,s3_client=s3)
            self.assertEqual(result["offset"], len(payload))
            self.assertEqual(c.register_file(event.stream,event.fingerprint)["checkpoint_offset"],len(payload))
