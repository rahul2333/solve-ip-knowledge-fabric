# Solve IP Knowledge Fabric

> A production-oriented data platform for turning fragmented intellectual-property and research sources into searchable, connected, and auditable evidence.

## Executive summary

IP teams lose time searching across patent offices, scientific literature, standards, case law, and web content. These sources arrive in different formats, contain duplicates and malformed records, and often lack a reliable link back to the original evidence.

Solve IP Knowledge Fabric creates a dependable path from source acquisition to user-facing search:

```text
source files/events → resumable ingestion → validation and quarantine
                   → canonical records and provenance → hybrid retrieval
                   → traceable evidence for analysts and AI products
```

The repository contains a runnable local implementation and a production path using PostgreSQL, S3, SQS, and containerized workers.

## Who this is for

| Audience | Value |
|---|---|
| Business users | Faster evidence discovery and more trustworthy AI answers |
| Data architects | Clear boundaries between acquisition, storage, indexing, and serving |
| Data engineers | Checkpoints, leases, retries, quarantine, idempotency, and schema handling |
| AI engineers | Hybrid retrieval with source-aware and version-aware results |
| Platform engineers | Container deployment, health checks, PostgreSQL, S3, and event processing |

## Business outcome

The platform is designed to improve analyst time-to-first-relevant-result, evidence coverage, data freshness, recovery time after failures, citation trust, and operating cost.

Example: an analyst searches for a technical concept and receives relevant patents, papers, and standards together, with source, version, publication date, metadata, and related records preserved.

## Architecture

```mermaid
flowchart LR
    A[Source providers\npatents, papers, standards, case law, web] --> B[Raw landing zone\nS3 + immutable manifests]
    B --> C[ObjectCreated event\nSQS notification]
    C --> D[Ingestion worker]
    D --> E{Validate JSONL record}
    E -->|valid| F[Canonical document model]
    E -->|invalid| G[Quarantine / dead letter]
    F --> H[PostgreSQL\nmetadata, provenance, checkpoints]
    F --> I[Search indexes\nfull text + vector ANN]
    H --> J[Relationships\npatents, papers, standards]
    I --> K[Hybrid search API]
    J --> K
    K --> L[Analyst tools and AI products]
```

### Design principles

1. Data correctness before retrieval.
2. Source context and version history are never discarded.
3. Retries are safe through immutable identity, leases, checkpoints, and idempotent writes.
4. Keyword and semantic retrieval complement each other.
5. Local development stays simple while production components scale independently.

## Capabilities

### Ingestion and data quality

- Streaming JSONL processing
- Required-field validation
- Malformed-record quarantine
- Content hashing and idempotent upserts
- Schema-tolerant metadata preservation
- Cross-source relationship storage

### Resumability and retries

- File registry with explicit lifecycle status
- Local identity based on path and fingerprint
- S3 identity based on bucket, key, version ID, or ETag
- Durable line or byte checkpoints
- Worker leases and expired-lease takeover
- Retry state and last-error tracking
- Duplicate event protection

### Search and serving

- SQLite FTS5 for local keyword search
- PostgreSQL full-text search for production
- Dependency-free similarity proxy locally
- pgvector/OpenSearch k-NN integration point for production
- Reciprocal-rank hybrid fusion
- Health, readiness, and search endpoints

## File lifecycle

Every input file or S3 object is tracked in `ingestion_files`.

```text
RECEIVED → acquire lease → PROCESSING → end of file → SUCCEEDED
                              │
                              ├─ malformed record → quarantine and continue
                              └─ worker failure → RETRYING → resume from checkpoint
```

| Situation | Behavior |
|---|---|
| `SUCCEEDED` file | Skip duplicate event |
| Active lease | Do not start a second worker |
| Expired lease | Allow another worker to take over |
| Infrastructure failure | Mark `RETRYING` and resume later |
| Malformed record | Write to dead letter and continue |
| New S3 version at same key | Process as a new file identity |

Document writes are idempotent using `source`, `external_id`, `version`, and content hashes. If a worker fails after writing a record but before saving its checkpoint, replaying that record is safe.

Dead-letter writes are also replay-safe. Each quarantined input is keyed by its stream, immutable file fingerprint, line number, and raw payload. A crash after quarantine but before checkpointing therefore does not inflate the distinct rejected-record count on retry. Attempt-level audit logging can be added separately if every retry event must be retained.

## S3 and event-driven ingestion

```mermaid
flowchart LR
    A[S3 ObjectCreated] --> B[SQS queue]
    B --> C[Ingestion worker]
    C --> D[Register object identity]
    D --> E[Acquire lease]
    E --> F[Read from byte checkpoint]
    F --> G{Valid record?}
    G -->|yes| H[Transactional upsert]
    G -->|no| I[Dead-letter record]
    H --> J[Save checkpoint]
    I --> J
    J --> K{End of object?}
    K -->|no| F
    K -->|yes| L[Mark SUCCEEDED]
    C -->|temporary failure| M[Mark RETRYING]
    M --> B
```

For uncompressed JSONL, the worker uses an S3 Range request beginning at the saved offset:

```text
Range: bytes=<checkpoint_offset>-
```

Recommended landing-zone layout:

```text
s3://ip-raw-data/
  source=patents/
    ingestion_date=2026-12-08/
      manifest.json
      part-00001.jsonl
      part-00002.jsonl
```

Prefer immutable, independently processable JSONL parts. For compressed files, split inputs into retryable parts or restart the current compressed part using idempotent writes.

## Local quick start

Requires Python 3.11+.

```powershell
cd solve-ip-knowledge-fabric
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e .
python -m unittest discover -s tests -v
python -m solve_ip_fabric --db data/catalog.sqlite ingest data/sample_records.jsonl
python -m solve_ip_fabric --db data/catalog.sqlite stats
python -m solve_ip_fabric --db data/catalog.sqlite search "latency document search"
```

Start the local API:

```powershell
python -m solve_ip_fabric --db data/catalog.sqlite serve --port 8080
```

Available endpoints:

```text
GET /healthz
GET /readyz
GET /search?q=provenance%20source&limit=5
```

## Production deployment

The production profile uses PostgreSQL and runs as a non-root container:

```powershell
docker compose -f docker-compose.production.yml up --build
Invoke-RestMethod "http://127.0.0.1:8080/readyz"
```

Configuration is environment-driven:

```text
IP_FABRIC_BACKEND=postgres
IP_FABRIC_DATABASE_URL=postgresql://...
IP_FABRIC_HOST=0.0.0.0
IP_FABRIC_PORT=8080
IP_FABRIC_LOG_LEVEL=INFO
```

For a managed deployment:

1. Replace Compose PostgreSQL with RDS/Aurora or another managed service.
2. Store the database URL in a secret manager.
3. Put the API behind TLS, authentication, and a load balancer.
4. Configure S3 notifications to SQS and run ingestion workers separately.
5. Configure an SQS dead-letter queue and alerts for repeated failures.

Production dependencies are listed in [requirements-prod.txt](requirements-prod.txt): `psycopg` and `boto3`.

## Local versus production

| Capability | Local mode | Production mode |
|---|---|---|
| Source | Local JSONL | S3 objects and events |
| Checkpoint store | SQLite | PostgreSQL |
| File registry | SQLite | PostgreSQL |
| Keyword search | SQLite FTS5 | PostgreSQL FTS or OpenSearch |
| Semantic retrieval | Deterministic proxy | pgvector/OpenSearch k-NN |
| Runtime | Python CLI/API | Containerized workers and API |
| Orchestration | Manual CLI | SQS, leases, retries, and alerts |

## Performance and scale plan

Before operating at very large scale:

- Batch database writes and checkpoint updates.
- Use PostgreSQL connection pooling.
- Partition large tables by source and publication period.
- Replace full-corpus similarity scans with ANN indexes.
- Bulk-index search updates.
- Separate parsing, embedding, and indexing workers.
- Use manifests and parallel S3 parts for backfills.
- Measure records/second, bytes/second, reject rate, freshness lag, CPU, memory, and p50/p95/p99 query latency.

## Security and governance

- Keep raw source objects immutable and retain checksums.
- Encrypt raw and indexed data at rest.
- Use TLS and service identity for APIs and databases.
- Do not log secrets or sensitive document content.
- Apply licensing, retention, deletion, and customer-access policies.
- Treat all source documents as untrusted input.

## Success measures

- 95% of records searchable within the agreed freshness SLA
- Less than 1% malformed records per stabilized source
- p95 search latency below 500 ms for candidate retrieval
- 100% of AI evidence citations resolvable to a source and version
- Measurable reduction in analyst evidence-discovery time

## Repository map

```text
src/solve_ip_fabric/
  models.py             canonical document contract
  storage.py            SQLite catalog, registry, and checkpoints
  postgres_storage.py   PostgreSQL production catalog
  ingest.py             resumable local JSONL ingestion
  s3_worker.py          S3 range reader and event-driven worker
  search.py             hybrid retrieval and rank fusion
  api.py                health, readiness, and search API
  settings.py           environment-based configuration
  production.py         production launcher and graceful shutdown
  cli.py                local operational CLI

data/sample_records.jsonl
tests/test_pipeline.py
Dockerfile
Dockerfile.production
docker-compose.production.yml
requirements-prod.txt
```

## Validation

The test suite covers resumable ingestion, quarantine behavior, duplicate-file processing, provenance-preserving search, S3 event identity, S3 byte-offset reading, and API construction.

Run it with:

```powershell
python -m unittest discover -s tests -v
```

The local suite requires no PostgreSQL, S3 credentials, or external services. Live infrastructure validation should be performed in a staging AWS account before production rollout.

