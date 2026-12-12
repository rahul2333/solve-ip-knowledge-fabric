from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable

from .models import Document, utc_now


POSTGRES_SCHEMA = """
CREATE TABLE IF NOT EXISTS documents (
  id BIGSERIAL PRIMARY KEY, external_id TEXT NOT NULL, source TEXT NOT NULL,
  record_type TEXT NOT NULL, title TEXT NOT NULL, body TEXT NOT NULL,
  published_at TEXT, version TEXT, language TEXT NOT NULL, metadata_json JSONB NOT NULL,
  content_hash TEXT NOT NULL, ingested_at TIMESTAMPTZ NOT NULL,
  search_vector TSVECTOR GENERATED ALWAYS AS
    (to_tsvector('simple', coalesce(title,'') || ' ' || coalesce(body,''))) STORED,
  UNIQUE(source, external_id, version)
);
CREATE INDEX IF NOT EXISTS documents_search_idx ON documents USING GIN(search_vector);
CREATE INDEX IF NOT EXISTS documents_source_date_idx ON documents(source, published_at);
CREATE TABLE IF NOT EXISTS relations (
  from_id BIGINT NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
  to_external_id TEXT NOT NULL, relation_type TEXT NOT NULL DEFAULT 'related',
  PRIMARY KEY(from_id, to_external_id, relation_type)
);
CREATE TABLE IF NOT EXISTS checkpoints (stream TEXT PRIMARY KEY, line_number BIGINT NOT NULL, updated_at TIMESTAMPTZ NOT NULL);
CREATE TABLE IF NOT EXISTS dead_letters (
  id BIGSERIAL PRIMARY KEY, stream TEXT NOT NULL, line_number BIGINT NOT NULL,
  file_fingerprint TEXT NOT NULL DEFAULT '', raw_payload TEXT NOT NULL,
  error TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS ingestion_files (
  id BIGSERIAL PRIMARY KEY, stream TEXT NOT NULL, fingerprint TEXT NOT NULL,
  status TEXT NOT NULL, checkpoint_offset BIGINT NOT NULL DEFAULT 0,
  records_processed BIGINT NOT NULL DEFAULT 0, attempt_count INTEGER NOT NULL DEFAULT 0,
  last_error TEXT, lease_until TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL,
  started_at TIMESTAMPTZ, completed_at TIMESTAMPTZ,
  UNIQUE(stream, fingerprint)
);
"""


class PostgresCatalog:
    """Production catalog using PostgreSQL full-text search and transactional upserts.

    psycopg is imported lazily so local SQLite development remains dependency-free.
    """

    def __init__(self, database_url: str):
        try:
            import psycopg
        except ImportError as exc:
            raise RuntimeError("Install production dependencies with: pip install -r requirements-prod.txt") from exc
        self.connection = psycopg.connect(database_url, autocommit=True)
        try:
            with self.connection.transaction():
                self.connection.execute("SELECT pg_advisory_xact_lock(808060120)")
                self.connection.execute(POSTGRES_SCHEMA)
                self.connection.execute("ALTER TABLE dead_letters ADD COLUMN IF NOT EXISTS file_fingerprint TEXT NOT NULL DEFAULT ''")
                self.connection.execute("DROP INDEX IF EXISTS uq_dead_letters_input")
                self.connection.execute("DROP INDEX IF EXISTS uq_dead_letters_identified")
                self.connection.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS uq_dead_letters_identified "
                    "ON dead_letters(stream, file_fingerprint, line_number, md5(raw_payload)) "
                    "WHERE file_fingerprint <> ''"
                )
        except Exception:
            self.connection.close()
            raise

    def close(self) -> None:
        self.connection.close()

    def upsert(self, document: Document) -> bool:
        from psycopg.types.json import Jsonb
        encoded = json.dumps(document.metadata, sort_keys=True, separators=(",", ":"))
        content_hash = hashlib.sha256(f"{document.title}\n{document.body}".encode()).hexdigest()
        identity = (document.source, document.external_id, document.version)
        attributes = (document.record_type, document.title, document.body, document.published_at,
                      document.language, document.metadata)
        encoded_values = (*attributes[:-1], Jsonb(document.metadata))
        with self.connection.transaction():
            self.connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (json.dumps(identity),),
            )
            row = self.connection.execute(
                """SELECT id,record_type,title,body,published_at,language,metadata_json FROM documents
                WHERE source=%s AND external_id=%s AND version IS NOT DISTINCT FROM %s""", identity,
            ).fetchone()
            existing_relations = set()
            if row:
                existing_relations = {
                    value[0] for value in self.connection.execute(
                        "SELECT to_external_id FROM relations WHERE from_id=%s", (row[0],)
                    ).fetchall()
                }
                if (
                    row[1:] == attributes and existing_relations == set(document.related_ids)
                ):
                    return False
            if row:
                doc_id = row[0]
                self.connection.execute(
                    """UPDATE documents SET record_type=%s,title=%s,body=%s,published_at=%s,language=%s,
                    metadata_json=%s,content_hash=%s,ingested_at=%s WHERE id=%s""",
                    (*encoded_values, content_hash, utc_now(), doc_id),
                )
            else:
                doc_id = self.connection.execute(
                    """INSERT INTO documents(source,external_id,version,record_type,title,body,published_at,
                    language,metadata_json,content_hash,ingested_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    RETURNING id""", (*identity, *encoded_values, content_hash, utc_now()),
                ).fetchone()[0]
            self.connection.execute("DELETE FROM relations WHERE from_id=%s", (doc_id,))
            with self.connection.cursor() as cursor:
                cursor.executemany(
                    "INSERT INTO relations(from_id,to_external_id,relation_type) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",
                    [(doc_id, related, "related") for related in document.related_ids],
                )
        return True

    def record_dead_letter(self, stream: str, line_number: int, raw: str, error: str,
                           file_fingerprint: str = "") -> None:
        with self.connection.transaction():
            self.connection.execute(
                """INSERT INTO dead_letters(stream,line_number,file_fingerprint,raw_payload,error,created_at)
                VALUES(%s,%s,%s,%s,%s,%s)
                ON CONFLICT (stream, file_fingerprint, line_number, md5(raw_payload))
                WHERE file_fingerprint <> '' DO NOTHING""",
                (stream, line_number, file_fingerprint, raw.replace("\x00", "\\u0000")[:1_000_000],
                 error.replace("\x00", "\\u0000")[:2_000], utc_now()),
            )

    def checkpoint(self, stream: str) -> int:
        row = self.connection.execute("SELECT line_number FROM checkpoints WHERE stream=%s", (stream,)).fetchone()
        return int(row[0]) if row else 0

    def save_checkpoint(self, stream: str, line_number: int) -> None:
        with self.connection.transaction():
            self.connection.execute(
                """INSERT INTO checkpoints(stream,line_number,updated_at) VALUES(%s,%s,%s)
                ON CONFLICT(stream) DO UPDATE SET line_number=excluded.line_number,updated_at=excluded.updated_at""",
                (stream, line_number, utc_now()),
            )

    def search_lexical(self, query: str, limit: int, source: str | None = None) -> list[dict[str, Any]]:
        sql = """SELECT *, ts_rank_cd(search_vector, websearch_to_tsquery('simple', %s)) AS score
        FROM documents WHERE search_vector @@ websearch_to_tsquery('simple', %s)"""
        params: list[Any] = [query, query]
        if source:
            sql += " AND source=%s"
            params.append(source)
        sql += " ORDER BY score DESC LIMIT %s"
        params.append(limit)
        with self.connection.cursor() as cursor:
            cursor.execute(sql, params)
            return [dict(zip([item.name for item in cursor.description], row)) for row in cursor.fetchall()]

    def all_documents(self, source: str | None = None) -> Iterable[dict[str, Any]]:
        sql = "SELECT * FROM documents"
        params: list[Any] = []
        if source:
            sql += " WHERE source=%s"
            params.append(source)
        with self.connection.cursor() as cursor:
            cursor.execute(sql, params)
            names = [item.name for item in cursor.description]
            yield from (dict(zip(names, row)) for row in cursor.fetchall())

    def stats(self) -> dict[str, int]:
        with self.connection.cursor() as cursor:
            values = {}
            for table in ("documents", "relations", "dead_letters", "ingestion_files"):
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                values[table] = int(cursor.fetchone()[0])
            return values

    def register_file(self, stream: str, fingerprint: str) -> dict[str, Any]:
        with self.connection.transaction():
            self.connection.execute(
                "INSERT INTO ingestion_files(stream,fingerprint,status,created_at) VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (stream, fingerprint, "RECEIVED", utc_now()),
            )
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT * FROM ingestion_files WHERE stream=%s AND fingerprint=%s", (stream, fingerprint))
            names = [item.name for item in cursor.description]
            return dict(zip(names, cursor.fetchone()))

    def claim_file(self, stream: str, fingerprint: str, lease_seconds: int = 900) -> dict[str, Any] | None:
        from datetime import datetime, timedelta, timezone
        self.register_file(stream, fingerprint)
        now = datetime.now(timezone.utc)
        lease_until = now + timedelta(seconds=lease_seconds)
        with self.connection.transaction():
            row = self.connection.execute(
                "SELECT status, lease_until FROM ingestion_files WHERE stream=%s AND fingerprint=%s FOR UPDATE",
                (stream, fingerprint),
            ).fetchone()
            if row[0] == "SUCCEEDED":
                return None
            if row[0] == "PROCESSING" and row[1] and row[1] > now:
                return None
            self.connection.execute(
                """UPDATE ingestion_files SET status='PROCESSING', attempt_count=attempt_count+1,
                lease_until=%s, started_at=%s, last_error=NULL WHERE stream=%s AND fingerprint=%s""",
                (lease_until, now, stream, fingerprint),
            )
        return self.register_file(stream, fingerprint)

    def progress_file(self, stream: str, fingerprint: str, offset: int, records: int) -> None:
        from datetime import datetime, timedelta, timezone
        with self.connection.transaction():
            self.connection.execute(
                """UPDATE ingestion_files SET checkpoint_offset=%s, records_processed=records_processed+%s,
                lease_until=%s WHERE stream=%s AND fingerprint=%s""",
                (offset, records, datetime.now(timezone.utc) + timedelta(seconds=900), stream, fingerprint),
            )

    def complete_file(self, stream: str, fingerprint: str, offset: int) -> None:
        with self.connection.transaction():
            self.connection.execute(
                """UPDATE ingestion_files SET status='SUCCEEDED', checkpoint_offset=%s,
                lease_until=NULL, completed_at=%s WHERE stream=%s AND fingerprint=%s""",
                (offset, utc_now(), stream, fingerprint),
            )

    def fail_file(self, stream: str, fingerprint: str, error: str) -> None:
        with self.connection.transaction():
            self.connection.execute(
                """UPDATE ingestion_files SET status='RETRYING', last_error=%s, lease_until=NULL
                WHERE stream=%s AND fingerprint=%s""",
                (error[:2_000], stream, fingerprint),
            )
