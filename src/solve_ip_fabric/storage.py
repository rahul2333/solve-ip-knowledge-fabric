from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from pathlib import Path
from typing import Any, Iterable

from .models import Document, utc_now


SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS documents (
  id INTEGER PRIMARY KEY,
  external_id TEXT NOT NULL,
  source TEXT NOT NULL,
  record_type TEXT NOT NULL,
  title TEXT NOT NULL,
  body TEXT NOT NULL,
  published_at TEXT,
  version TEXT,
  language TEXT NOT NULL,
  metadata_json TEXT NOT NULL,
  content_hash TEXT NOT NULL,
  ingested_at TEXT NOT NULL,
  UNIQUE(source, external_id, version)
);
CREATE VIRTUAL TABLE IF NOT EXISTS documents_fts USING fts5(
  title, body, content='documents', content_rowid='id'
);
CREATE TABLE IF NOT EXISTS relations (
  from_id INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
  to_external_id TEXT NOT NULL,
  relation_type TEXT NOT NULL DEFAULT 'related',
  PRIMARY KEY(from_id, to_external_id, relation_type)
);
CREATE TABLE IF NOT EXISTS checkpoints (
  stream TEXT PRIMARY KEY,
  line_number INTEGER NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dead_letters (
  id INTEGER PRIMARY KEY,
  stream TEXT NOT NULL,
  file_fingerprint TEXT NOT NULL DEFAULT '',
  line_number INTEGER NOT NULL,
  raw_payload TEXT NOT NULL,
  error TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ingestion_files (
  id INTEGER PRIMARY KEY,
  stream TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  status TEXT NOT NULL,
  checkpoint_offset INTEGER NOT NULL DEFAULT 0,
  records_processed INTEGER NOT NULL DEFAULT 0,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  lease_until TEXT,
  created_at TEXT NOT NULL,
  started_at TEXT,
  completed_at TEXT,
  UNIQUE(stream, fingerprint)
);
CREATE TABLE IF NOT EXISTS catalog_migrations (name TEXT PRIMARY KEY);
CREATE INDEX IF NOT EXISTS idx_documents_source_date ON documents(source, published_at);
CREATE INDEX IF NOT EXISTS idx_documents_type ON documents(record_type);
CREATE INDEX IF NOT EXISTS idx_relations_target ON relations(to_external_id);
"""


class Catalog:
    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path, check_same_thread=False)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA busy_timeout=5000")
        self.connection.executescript(SCHEMA)
        columns = {row[1] for row in self.connection.execute("PRAGMA table_info(dead_letters)")}
        try:
            with self.connection:
                self.connection.execute("BEGIN IMMEDIATE")
                if "file_fingerprint" not in columns:
                    self.connection.execute("ALTER TABLE dead_letters ADD COLUMN file_fingerprint TEXT NOT NULL DEFAULT ''")
                self.connection.execute("DROP INDEX IF EXISTS uq_dead_letters_input")
                self.connection.execute("DROP INDEX IF EXISTS uq_dead_letters_identified")
                self.connection.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS uq_dead_letters_identified "
                    "ON dead_letters(stream, file_fingerprint, line_number, raw_payload) "
                    "WHERE file_fingerprint <> ''"
                )
                changed = self.connection.execute(
                    "INSERT OR IGNORE INTO catalog_migrations(name) VALUES(?)",
                    ("fts-rebuild-20261212",),
                )
                if changed.rowcount:
                    self.connection.execute("INSERT INTO documents_fts(documents_fts) VALUES('rebuild')")
        except Exception:
            self.connection.close()
            raise

    def close(self) -> None:
        self.connection.close()

    def upsert(self, document: Document) -> bool:
        encoded = json.dumps(document.metadata, sort_keys=True, separators=(",", ":"))
        content_hash = hashlib.sha256(f"{document.title}\n{document.body}".encode()).hexdigest()
        with self.connection:
            self.connection.execute("BEGIN IMMEDIATE")
            current = self.connection.execute(
                "SELECT * FROM documents WHERE source=? AND external_id=? AND version IS ?",
                (document.source, document.external_id, document.version),
            ).fetchone()
            attributes = ("record_type", "title", "body", "published_at", "language", "metadata_json")
            values = (document.record_type, document.title, document.body, document.published_at,
                      document.language, encoded)
            if current:
                existing_relations = {row[0] for row in self.connection.execute(
                    "SELECT to_external_id FROM relations WHERE from_id=? AND relation_type='related'", (current["id"],)
                )}
                if tuple(current[key] for key in attributes) == values and existing_relations == set(document.related_ids):
                    return False
                self.connection.execute(
                    "INSERT INTO documents_fts(documents_fts,rowid,title,body) VALUES('delete',?,?,?)",
                    (current["id"], current["title"], current["body"]),
                )
                self.connection.execute(
                    """UPDATE documents SET record_type=?, title=?, body=?, published_at=?, language=?,
                    metadata_json=?, content_hash=?, ingested_at=? WHERE id=?""",
                    (document.record_type, document.title, document.body, document.published_at,
                     document.language, encoded, content_hash, utc_now(), current["id"]),
                )
                doc_id = current["id"]
            else:
                cursor = self.connection.execute(
                    """INSERT INTO documents(external_id,source,record_type,title,body,published_at,version,
                    language,metadata_json,content_hash,ingested_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                    (document.external_id, document.source, document.record_type, document.title, document.body,
                     document.published_at, document.version, document.language, encoded, content_hash, utc_now()),
                )
                doc_id = cursor.lastrowid
            self.connection.execute("INSERT INTO documents_fts(rowid,title,body) VALUES(?,?,?)",
                                    (doc_id, document.title, document.body))
            self.connection.execute("DELETE FROM relations WHERE from_id=? AND relation_type='related'", (doc_id,))
            self.connection.executemany(
                "INSERT OR IGNORE INTO relations(from_id,to_external_id,relation_type) VALUES(?,?,?)",
                ((doc_id, related_id, "related") for related_id in document.related_ids),
            )
        return True

    def record_dead_letter(self, stream: str, line_number: int, raw: str, error: str,
                           file_fingerprint: str = "") -> None:
        with self.connection:
            self.connection.execute(
                """INSERT INTO dead_letters
                (stream,file_fingerprint,line_number,raw_payload,error,created_at)
                VALUES(?,?,?,?,?,?)
                ON CONFLICT(stream,file_fingerprint,line_number,raw_payload)
                WHERE file_fingerprint <> '' DO NOTHING""",
                (stream, file_fingerprint, line_number, raw[:1_000_000], error[:2_000], utc_now()),
            )

    def checkpoint(self, stream: str) -> int:
        row = self.connection.execute("SELECT line_number FROM checkpoints WHERE stream=?", (stream,)).fetchone()
        return int(row[0]) if row else 0

    def save_checkpoint(self, stream: str, line_number: int) -> None:
        with self.connection:
            self.connection.execute(
                "INSERT INTO checkpoints(stream,line_number,updated_at) VALUES(?,?,?) "
                "ON CONFLICT(stream) DO UPDATE SET line_number=excluded.line_number,updated_at=excluded.updated_at",
                (stream, line_number, utc_now()),
            )

    def search_lexical(self, query: str, limit: int, source: str | None = None) -> list[dict[str, Any]]:
        terms = re.findall(r"[^\W_]+", query)
        if not terms:
            return []
        sql = """SELECT d.*, bm25(documents_fts) AS score FROM documents_fts
        JOIN documents d ON d.id=documents_fts.rowid WHERE documents_fts MATCH ?"""
        params: list[Any] = [" OR ".join(f'"{term}"' for term in terms)]
        if source:
            sql += " AND d.source=?"
            params.append(source)
        sql += " ORDER BY score LIMIT ?"
        params.append(limit)
        return [dict(row) for row in self.connection.execute(sql, params).fetchall()]

    def all_documents(self, source: str | None = None) -> Iterable[dict[str, Any]]:
        sql = "SELECT * FROM documents"
        params: tuple[Any, ...] = ()
        if source:
            sql += " WHERE source=?"
            params = (source,)
        yield from (dict(row) for row in self.connection.execute(sql, params).fetchall())

    def stats(self) -> dict[str, int]:
        def count(table: str) -> int:
            return int(self.connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
        return {"documents": count("documents"), "relations": count("relations"),
                "dead_letters": count("dead_letters"), "ingestion_files": count("ingestion_files")}

    def register_file(self, stream: str, fingerprint: str) -> dict[str, Any]:
        with self.connection:
            self.connection.execute(
                "INSERT OR IGNORE INTO ingestion_files(stream,fingerprint,status,created_at) VALUES(?,?,?,?)",
                (stream, fingerprint, "RECEIVED", utc_now()),
            )
        row = self.connection.execute(
            "SELECT * FROM ingestion_files WHERE stream=? AND fingerprint=?", (stream, fingerprint)
        ).fetchone()
        return dict(row)

    def claim_file(self, stream: str, fingerprint: str, lease_seconds: int = 900) -> dict[str, Any] | None:
        import datetime
        self.register_file(stream, fingerprint)
        now = datetime.datetime.now(datetime.timezone.utc)
        lease_until = now + datetime.timedelta(seconds=lease_seconds)
        with self.connection:
            self.connection.execute("BEGIN IMMEDIATE")
            row = self.connection.execute(
                "SELECT * FROM ingestion_files WHERE stream=? AND fingerprint=?", (stream, fingerprint)
            ).fetchone()
            if row["status"] == "SUCCEEDED":
                return None
            current_lease = row["lease_until"]
            if row["status"] == "PROCESSING" and current_lease:
                try:
                    if datetime.datetime.fromisoformat(current_lease) > now:
                        return None
                except ValueError:
                    pass
            self.connection.execute(
                """UPDATE ingestion_files SET status='PROCESSING', attempt_count=attempt_count+1,
                lease_until=?, started_at=?, last_error=NULL WHERE stream=? AND fingerprint=?""",
                (lease_until.isoformat(), now.isoformat(), stream, fingerprint),
            )
        row = self.connection.execute(
            "SELECT * FROM ingestion_files WHERE stream=? AND fingerprint=?", (stream, fingerprint)
        ).fetchone()
        return dict(row)

    def progress_file(self, stream: str, fingerprint: str, offset: int, records: int) -> None:
        with self.connection:
            self.connection.execute(
                """UPDATE ingestion_files SET checkpoint_offset=?, records_processed=records_processed+?,
                lease_until=? WHERE stream=? AND fingerprint=?""",
                (offset, records, (datetime_now_plus(900)), stream, fingerprint),
            )

    def complete_file(self, stream: str, fingerprint: str, offset: int) -> None:
        with self.connection:
            self.connection.execute(
                """UPDATE ingestion_files SET status='SUCCEEDED', checkpoint_offset=?,
                lease_until=NULL, completed_at=? WHERE stream=? AND fingerprint=?""",
                (offset, utc_now(), stream, fingerprint),
            )

    def fail_file(self, stream: str, fingerprint: str, error: str) -> None:
        with self.connection:
            self.connection.execute(
                """UPDATE ingestion_files SET status='RETRYING', last_error=?, lease_until=NULL
                WHERE stream=? AND fingerprint=?""",
                (error[:2_000], stream, fingerprint),
            )


def datetime_now_plus(seconds: int) -> str:
    import datetime
    return (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=seconds)).isoformat()
