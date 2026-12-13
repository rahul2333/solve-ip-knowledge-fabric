"""End-to-end acceptance tests. The default run never contacts AWS."""
from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

from solve_ip_fabric.ingest import ingest_jsonl
from solve_ip_fabric.models import Document
from solve_ip_fabric.search import hybrid_search
from solve_ip_fabric.storage import Catalog
from solve_ip_fabric.s3_worker import S3FileEvent, iter_jsonl_bytes, process_s3_jsonl


def doc(key="QA-1", title="Velocity index", source="patents", **extras):
    return {"external_id": key, "source": source, "record_type": "patent", "title": title,
            "body": "Evidence document", **extras}


def record(*docs):
    return "".join(json.dumps(d) + "\n" for d in docs).encode()


def run_cli(db, *args):
    run = subprocess.run([sys.executable, "-m", "solve_ip_fabric", "--db", str(db), *map(str, args)],
                         check=True, capture_output=True, text=True, timeout=30)
    return json.loads(run.stdout)


def http(port, path, **query):
    suffix = "?" + urllib.parse.urlencode(query) if query else ""
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}{suffix}", timeout=3) as res:
            return res.status, json.load(res)
    except urllib.error.HTTPError as err:
        return err.code, json.load(err)


@contextlib.contextmanager
def running_api(args, env=None, graceful=False):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    process = subprocess.Popen([sys.executable, *args(port)], env=env,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise AssertionError("API exited: " + process.stdout.read())
            try:
                if http(port, "/healthz")[0] == 200:
                    break
            except (OSError, urllib.error.URLError):
                time.sleep(0.05)
        else:
            raise AssertionError("API did not start")
        yield port
    finally:
        try:
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
                try:
                    process.wait(timeout=3)
                    if graceful:
                        assert process.returncode == 0, process.returncode
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
                    if graceful:
                        raise AssertionError("API did not shut down on SIGTERM")
        finally:
            process.stdout.close()


class LocalEndToEnd(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root / "catalog.db"
        self.src = self.root / "input.jsonl"

    def serve(self):
        return running_api(lambda port: ["-m", "solve_ip_fabric", "--db", str(self.db), "serve", "--port", str(port)])

    def test_cli_ingest_duplicate_stats_and_search_provenance(self):
        self.src.write_bytes(record(doc(version="v1", metadata={"uri":"fixture:QA-1"})) + b"{bad\n")
        self.assertEqual(run_cli(self.db, "ingest", self.src)["invalid"], 1)
        self.assertTrue(run_cli(self.db, "ingest", self.src)["already_processed"])
        self.assertEqual(run_cli(self.db, "stats"), dict(documents=1, relations=0, dead_letters=1, ingestion_files=1))
        result = run_cli(self.db, "search", "velocity")[0]["document"]
        self.assertEqual((result["external_id"], result["source"], result["version"]), ("QA-1", "patents", "v1"))
        self.assertEqual(json.loads(result["metadata_json"])["uri"], "fixture:QA-1")

    def test_http_ingest_to_ready_search_filters_and_404(self):
        self.src.write_bytes(record(doc(), doc(key="QA-2", source="papers")))
        run_cli(self.db, "ingest", self.src)
        with self.serve() as port:
            self.assertEqual(http(port, "/readyz")[1]["stats"]["documents"], 2)
            status, found = http(port, "/search", q="velocity", source="papers", limit="1")
            self.assertEqual(status, 200)
            self.assertEqual([r["document"]["external_id"] for r in found["results"]], ["QA-2"])
            self.assertEqual(http(port, "/missing")[0], 404)

    def test_http_invalid_parameters_return_400(self):
        with self.serve() as port:
            for params in ({}, {"q":" "}, {"q":"velocity","limit":"abc"}, {"q":"velocity","limit":"0"},
                           {"q":"velocity","limit":"101"}, {"q":"velocity","limit":""}):
                with self.subTest(params=params):
                    self.assertEqual(http(port, "/search", **params)[0], 400)

    def test_no_results_for_unrelated_text_or_punctuation(self):
        self.src.write_bytes(record(doc()))
        run_cli(self.db, "ingest", self.src)
        with contextlib.closing(Catalog(self.db)) as catalog:
            self.assertEqual(hybrid_search(catalog, "meteorology"), [])
            self.assertEqual(hybrid_search(catalog, "?!"), [])
            self.assertEqual(hybrid_search(catalog, '"velocity"')[0]["document"]["external_id"], "QA-1")

    def test_change_title_replaces_fts_terms(self):
        with contextlib.closing(Catalog(self.db)) as catalog:
            self.assertTrue(catalog.upsert(Document.from_payload(doc())))
            self.assertTrue(catalog.upsert(Document.from_payload(doc(title="Radiant index"))))
            self.assertEqual(catalog.search_lexical("velocity", 10), [])
            self.assertEqual(catalog.search_lexical("radiant", 10)[0]["external_id"], "QA-1")
            catalog.connection.execute("INSERT INTO documents_fts(documents_fts, rank) VALUES('integrity-check',1)")

    def test_metadata_and_relationship_only_updates_are_not_lost(self):
        with contextlib.closing(Catalog(self.db)) as catalog:
            self.assertTrue(catalog.upsert(Document.from_payload(doc(metadata={"stage": 1}, related_ids=["old"]))))
            self.assertTrue(catalog.upsert(Document.from_payload(doc(metadata={"stage": 2}, related_ids=["new"]))))
            self.assertFalse(catalog.upsert(Document.from_payload(doc(metadata={"stage": 2}, related_ids=["new"]))))
            hit = list(catalog.all_documents())[0]
            self.assertEqual(json.loads(hit["metadata_json"]), {"stage": 2})
            self.assertEqual(catalog.connection.execute("SELECT to_external_id FROM relations").fetchone()[0], "new")

    def test_invalid_json_objects_types_and_encoding_are_quarantined(self):
        self.src.write_bytes(b'[]\nnull\n42\n{"metadata":NaN}\n\xff\n' + record(doc(version=[]), doc(key="OK")))
        summary = run_cli(self.db, "ingest", self.src)
        self.assertEqual((summary["invalid"], summary["inserted_or_updated"], summary["last_line"]), (6, 1, 7))

    def test_legacy_migration_preserves_old_duplicates_and_deduplicates_new(self):
        with sqlite3.connect(self.db) as conn:
            conn.executescript("""
            CREATE TABLE dead_letters(id INTEGER PRIMARY KEY, stream TEXT NOT NULL, line_number INTEGER NOT NULL,
              raw_payload TEXT NOT NULL, error TEXT NOT NULL, created_at TEXT NOT NULL);
            INSERT INTO dead_letters VALUES(1,'stream',3,'old','old','2026-01-01');
            INSERT INTO dead_letters VALUES(2,'stream',3,'old','old','2026-01-01');
            """)
        with contextlib.closing(Catalog(self.db)) as catalog:
            self.assertEqual(catalog.stats()["dead_letters"], 2)
            for _ in range(2):
                catalog.record_dead_letter("stream", 3, "new", "new", "identified-file")
            self.assertEqual(catalog.stats()["dead_letters"], 3)
        with contextlib.closing(Catalog(self.db)) as catalog:
            self.assertEqual(catalog.stats()["dead_letters"], 3)

    def test_real_process_exit_both_write_checkpoint_boundaries(self):
        self.src.write_bytes(record(doc("A")) + b'{bad\n' + record(doc("B")))
        baseline_db = self.root / "reference.db"
        run_cli(baseline_db, "ingest", self.src)
        def snapshot(db):
            with sqlite3.connect(db) as conn:
                return (conn.execute("SELECT external_id,title,body FROM documents ORDER BY 1").fetchall(),
                        conn.execute("SELECT line_number,raw_payload FROM dead_letters ORDER BY 1").fetchall())
        expected = snapshot(baseline_db)
        for line in (1, 2):
            db = self.root / f"fault-{line}.db"
            code = """import os,sys
from solve_ip_fabric.storage import Catalog
from solve_ip_fabric.ingest import ingest_jsonl
class Crash(Catalog):
    def save_checkpoint(self, stream, line):
        if line == int(sys.argv[3]): os._exit(73)
        return super().save_checkpoint(stream,line)
ingest_jsonl(Crash(sys.argv[1]),sys.argv[2])
"""
            crashed = subprocess.run([sys.executable, "-c", code, str(db), str(self.src), str(line)], timeout=10)
            self.assertEqual(crashed.returncode, 73)
            self.assertEqual(run_cli(db, "ingest", self.src)["status"], "PROCESSING")
            with sqlite3.connect(db) as conn:
                conn.execute("UPDATE ingestion_files SET lease_until='2000-01-01T00:00:00+00:00'")
            self.assertEqual(run_cli(db, "ingest", self.src)["status"], "SUCCEEDED")
            self.assertEqual(snapshot(db), expected)

    def test_split_crlf_and_blank_lines_preserve_byte_offsets(self):
        data = b"first\r\n\r\nsecond\r\nthird"
        self.assertEqual(list(iter_jsonl_bytes(io.BytesIO(data), start_offset=50, chunk_size=6)),
                         [(57,b"first"),(59,b""),(67,b"second"),(72,b"third")])


@unittest.skipUnless(os.environ.get("IP_FABRIC_TEST_POSTGRES_URL"), "disposable PostgreSQL URL not provided")
class PostgresEndToEnd(unittest.TestCase):
    """Test data lives in a temporary, isolated schema, not in public."""
    def setUp(self):
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import make_conninfo
        import uuid
        url = os.environ["IP_FABRIC_TEST_POSTGRES_URL"]
        schema = "qa_" + uuid.uuid4().hex
        self.control = psycopg.connect(url, autocommit=True)
        self.control.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        def cleanup():
            try:
                self.control.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
            finally:
                self.control.close()
        self.addCleanup(cleanup)
        self.url = make_conninfo(url, options=f"-csearch_path={schema} -clock_timeout=3000 -cstatement_timeout=10000")
        self.schema = schema

    def catalog(self):
        from solve_ip_fabric.postgres_storage import PostgresCatalog
        return contextlib.closing(PostgresCatalog(self.url))

    def test_postgres_writes_commit_and_large_rejection_is_replay_safe(self):
        with self.catalog() as c:
            c.upsert(Document.from_payload(doc(related_ids=["Q-2"])))
            bad = "".join(f"{i:05x}" for i in range(10000))
            for _ in range(2):
                c.record_dead_letter("s", 1, bad, "bad", "file")
            c.record_dead_letter("s", 1, bad, "bad", "another-file")
            register = c.register_file("s", "fp")
            self.assertEqual(register["status"], "RECEIVED")
            self.assertIsNotNone(c.claim_file("s", "fp"))
            c.progress_file("s", "fp", 100, 1)
            c.complete_file("s", "fp", 100)
        with self.catalog() as again:
            self.assertEqual(again.stats(), dict(documents=1, relations=1, dead_letters=2, ingestion_files=1))
            self.assertEqual(again.register_file("s","fp")["checkpoint_offset"], 100)
            self.assertIsNone(again.claim_file("s", "fp"))

    def test_postgres_legacy_quarantine_rows_survive_migration(self):
        from psycopg import sql
        self.control.execute(sql.SQL("""
            CREATE TABLE {}.dead_letters (id BIGSERIAL PRIMARY KEY, stream TEXT NOT NULL, line_number BIGINT NOT NULL,
                raw_payload TEXT NOT NULL, error TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL)
        """).format(sql.Identifier(self.schema)))
        self.control.execute(sql.SQL("""
            INSERT INTO {}.dead_letters(stream,line_number,raw_payload,error,created_at)
            VALUES ('s',1,'bad','old',now()),('s',1,'bad','old',now())
        """).format(sql.Identifier(self.schema)))
        with self.catalog() as c:
            self.assertEqual(c.stats()["dead_letters"], 2)

    def test_postgres_api_ready_search_graceful_stop(self):
        with self.catalog() as c:
            c.upsert(Document.from_payload(doc(version="v2", metadata={"uri":"fixture:QA-1"})))
        env = dict(os.environ, IP_FABRIC_BACKEND="postgres", IP_FABRIC_DATABASE_URL=self.url,
                   IP_FABRIC_HOST="127.0.0.1")
        def args(port):
            env["IP_FABRIC_PORT"] = str(port)
            return ["-c", "from solve_ip_fabric.production import main; main()"]
        with running_api(args, env, graceful=True) as port:
            self.assertEqual(http(port, "/readyz")[1]["stats"]["documents"], 1)
            status, result = http(port, "/search", q="velocity")
            self.assertEqual(status, 200)
            self.assertEqual(result["results"][0]["document"]["metadata_json"]["uri"], "fixture:QA-1")

    def test_postgres_simultaneous_claims_and_duplicate_unversioned_upsert(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        barrier = Barrier(2)
        def worker():
            with self.catalog() as c:
                barrier.wait(timeout=5)
                claim = c.claim_file("stream", "fingerprint")
                changed = c.upsert(Document.from_payload(doc()))
                return claim is not None, changed
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda _: worker(), range(2)))
        self.assertEqual(sum(x[0] for x in outcomes), 1)
        self.assertEqual(sum(x[1] for x in outcomes), 1)
        with self.catalog() as c:
            self.assertEqual(c.stats()["documents"], 1)

    def test_s3_sqs_multi_object_redelivery_and_search(self):
        import boto3
        from moto import mock_aws
        from solve_ip_fabric.sqs_worker import consume_once
        with mock_aws(), self.catalog() as c:
            s3 = boto3.client("s3", region_name="us-east-1")
            sqs = boto3.client("sqs", region_name="us-east-1")
            bucket, queue = "qa-fixture-bucket", "qa-queue"
            s3.create_bucket(Bucket=bucket)
            url = sqs.create_queue(QueueName=queue)["QueueUrl"]
            data = [("one +.jsonl", record(doc("A")) + b"{bad\n"), ("two.jsonl", record(doc("B")))]
            events = []
            for key, value in data:
                r = s3.put_object(Bucket=bucket, Key=key, Body=value)
                events.append({"s3":{"bucket":{"name":bucket},"object":{
                    "key": urllib.parse.quote_plus(key), "eTag": r["ETag"].strip('"')}}})
            for _ in range(2):
                sqs.send_message(QueueUrl=url, MessageBody=json.dumps({"Records":events}))
                self.assertEqual(consume_once(c,sqs,s3,url,wait_seconds=0)["acknowledged"], 1)
            self.assertEqual(c.stats(), dict(documents=2, relations=0, dead_letters=1, ingestion_files=2))
            self.assertEqual({x["document"]["external_id"] for x in hybrid_search(c,"velocity")}, {"A","B"})

    def test_s3_range_restart_stable_rejection_ordinal_and_final_offset(self):
        import boto3
        from moto import mock_aws
        with mock_aws(), self.catalog() as c:
            s3 = boto3.client("s3", region_name="us-east-1")
            bucket, key = "qa-fixture-bucket", "replay.jsonl"
            s3.create_bucket(Bucket=bucket)
            first = record(doc("A")) + b"\r\n"
            payload = first + b"{bad\n" + record(doc("B")) + b"\n"
            r = s3.put_object(Bucket=bucket, Key=key, Body=payload)
            event = S3FileEvent(bucket,key,None,r["ETag"])
            progress = c.progress_file
            def interrupt(stream, fingerprint, offset, rows):
                if offset == len(first) + len(b"{bad\n"):
                    raise OSError("fixture interruption after rejection write")
                progress(stream,fingerprint,offset,rows)
            c.progress_file = interrupt
            with self.assertRaises(OSError):
                process_s3_jsonl(c,event,s3_client=s3)
            row = c.register_file(event.stream,event.fingerprint)
            self.assertEqual((row["status"], row["checkpoint_offset"]), ("RETRYING",len(first)))
            c.progress_file = progress
            complete = c.complete_file
            def interrupt_completion(*_):
                raise OSError("fixture interruption after final checkpoint")
            c.complete_file = interrupt_completion
            with self.assertRaises(OSError):
                process_s3_jsonl(c,event,s3_client=s3)
            self.assertEqual(c.register_file(event.stream,event.fingerprint)["checkpoint_offset"], len(payload))
            c.complete_file = complete
            self.assertEqual(process_s3_jsonl(c,event,s3_client=s3)["status"],"SUCCEEDED")
            self.assertEqual(c.stats(),dict(documents=2,relations=0,dead_letters=1,ingestion_files=1))

    def test_sqs_does_not_acknowledge_unavailable_object(self):
        import boto3
        from moto import mock_aws
        from solve_ip_fabric.sqs_worker import consume_once
        with mock_aws(), self.catalog() as c:
            s3 = boto3.client("s3", region_name="us-east-1")
            sqs = boto3.client("sqs", region_name="us-east-1")
            bucket = "qa-fixture-bucket"
            s3.create_bucket(Bucket=bucket)
            url = sqs.create_queue(QueueName="qa-queue", Attributes={"VisibilityTimeout":"0"})["QueueUrl"]
            event = {"Records":[{"s3":{"bucket":{"name":bucket},"object":{"key":"missing","eTag":"placeholder"}}}]}
            sqs.send_message(QueueUrl=url, MessageBody=json.dumps(event))
            self.assertEqual(consume_once(c,sqs,s3,url,wait_seconds=0),dict(received=1,acknowledged=0,deferred=1))
            self.assertEqual(consume_once(c,sqs,s3,url,wait_seconds=0)["received"],1)
            self.assertEqual(c.stats()["documents"],0)
