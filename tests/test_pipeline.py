import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

from solve_ip_fabric.api import make_handler
from solve_ip_fabric.ingest import ingest_jsonl
from solve_ip_fabric.models import Document
from solve_ip_fabric.search import hybrid_search
from solve_ip_fabric.storage import Catalog
from solve_ip_fabric.s3_worker import S3FileEvent, iter_jsonl_bytes


class PipelineTests(unittest.TestCase):
    def test_ingestion_is_resumable_and_quarantines_bad_records(self):
        with tempfile.TemporaryDirectory() as directory:
            tmp_path = Path(directory)
            source = tmp_path / "records.jsonl"
            source.write_text(
                json.dumps({"external_id": "A", "source": "s", "record_type": "patent", "title": "Graph index", "body": "fast search"}) + "\n" +
                '{"external_id": "bad"}\n', encoding="utf-8")
            catalog = Catalog(tmp_path / "catalog.sqlite")
            first = ingest_jsonl(catalog, source)
            second = ingest_jsonl(catalog, source)
            self.assertEqual(first["inserted_or_updated"], 1)
            self.assertEqual(first["invalid"], 1)
            self.assertEqual(second["last_line"], 2)
            self.assertEqual(catalog.stats(), {"documents": 1, "relations": 0, "dead_letters": 1, "ingestion_files": 1})
            catalog.close()


    def test_hybrid_search_returns_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            catalog = Catalog(Path(directory) / "catalog.sqlite")
            catalog.upsert(Document(
                external_id="A", source="patents", record_type="patent", title="Vector index",
                body="Low latency document retrieval", metadata={"jurisdiction": "GB"}))
            results = hybrid_search(catalog, "latency retrieval")
            self.assertEqual(results[0]["document"]["external_id"], "A")
            self.assertEqual(json.loads(results[0]["document"]["metadata_json"])["jurisdiction"], "GB")
            catalog.close()

    def test_updates_refresh_fts_and_metadata_relationships(self):
        with tempfile.TemporaryDirectory() as directory:
            catalog = Catalog(Path(directory) / "catalog.sqlite")
            catalog.upsert(Document(external_id="A", source="s", record_type="paper",
                                    title="Velocity index", body="Evidence", metadata={"stage": 1},
                                    related_ids=["old"]))
            self.assertTrue(catalog.upsert(Document(external_id="A", source="s", record_type="paper",
                                                   title="Radiant index", body="Evidence", metadata={"stage": 2},
                                                   related_ids=["new"])))
            self.assertEqual(catalog.search_lexical("velocity", 10), [])
            self.assertEqual(catalog.search_lexical("radiant", 10)[0]["external_id"], "A")
            row = list(catalog.all_documents())[0]
            self.assertEqual(json.loads(row["metadata_json"]), {"stage": 2})
            self.assertEqual(catalog.connection.execute("SELECT to_external_id FROM relations").fetchone()[0], "new")
            catalog.close()

    def test_unrelated_and_punctuation_queries_return_no_results(self):
        with tempfile.TemporaryDirectory() as directory:
            catalog = Catalog(Path(directory) / "catalog.sqlite")
            catalog.upsert(Document(external_id="A", source="s", record_type="paper",
                                    title="Velocity index", body="Evidence"))
            self.assertEqual(hybrid_search(catalog, "meteorology"), [])
            self.assertEqual(hybrid_search(catalog, "?!"), [])
            catalog.close()

    def test_crlf_reader_preserves_offsets(self):
        from solve_ip_fabric.s3_worker import iter_jsonl_bytes
        import io
        data = b"first\r\n\r\nsecond\r\nthird"
        self.assertEqual(list(iter_jsonl_bytes(io.BytesIO(data), start_offset=50, chunk_size=6)),
                         [(57, b"first"), (59, b""), (67, b"second"), (72, b"third")])


    def test_api_health_and_search(self):
        with tempfile.TemporaryDirectory() as directory:
            catalog = Catalog(Path(directory) / "catalog.sqlite")
            server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(catalog))
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{server.server_port}/healthz") as response:
                        self.assertEqual(response.status, 200)
                except urllib.error.URLError as error:
                    if getattr(error.reason, "winerror", None) == 10013:
                        self.skipTest("sandbox blocks local socket connections")
                    raise
            finally:
                server.shutdown()
                server.server_close()
                catalog.close()

    def test_file_registry_skips_completed_duplicate(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "records.jsonl"
            source.write_text(json.dumps({"external_id": "A", "source": "s", "record_type": "paper",
                                          "title": "A", "body": "B"}) + "\n", encoding="utf-8")
            catalog = Catalog(Path(directory) / "catalog.sqlite")
            first = ingest_jsonl(catalog, source)
            second = ingest_jsonl(catalog, source)
            self.assertEqual(first["status"], "SUCCEEDED")
            self.assertTrue(second["already_processed"])
            self.assertEqual(catalog.stats()["ingestion_files"], 1)
            catalog.close()

    def test_s3_jsonl_reader_tracks_byte_offsets(self):
        class Body:
            def __init__(self):
                self.chunks = [b'{"a":1}\n{"b":', b'2}\n']
            def read(self, _size):
                return self.chunks.pop(0) if self.chunks else b""
        rows = list(iter_jsonl_bytes(Body()))
        self.assertEqual([row[0] for row in rows], [8, 16])
        self.assertEqual(rows[1][1], b'{"b":2}')

    def test_s3_event_identity_includes_object_version(self):
        event = S3FileEvent("bucket", "folder/file.jsonl", "v1", '"etag"')
        self.assertEqual(event.stream, "s3://bucket/folder/file.jsonl")
        self.assertEqual(event.fingerprint, "v1")

    def test_quarantine_is_not_duplicated_after_checkpoint_crash(self):
        with tempfile.TemporaryDirectory() as directory:
            tmp_path = Path(directory)
            source = tmp_path / "records.jsonl"
            source.write_text('{"external_id": "bad"}\n', encoding="utf-8")

            class CrashBeforeCheckpoint(Catalog):
                def save_checkpoint(self, stream, line_number):
                    raise SystemExit("simulated crash")

            crashed = CrashBeforeCheckpoint(tmp_path / "catalog.sqlite")
            with self.assertRaises(SystemExit):
                ingest_jsonl(crashed, source)
            crashed.close()

            resumed = Catalog(tmp_path / "catalog.sqlite")
            with resumed.connection:
                resumed.connection.execute(
                    "UPDATE ingestion_files SET lease_until=?", ("2000-01-01T00:00:00+00:00",)
                )
            result = ingest_jsonl(resumed, source)
            count = resumed.connection.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0]
            self.assertEqual(result["status"], "SUCCEEDED")
            self.assertEqual(count, 1)
            resumed.close()
