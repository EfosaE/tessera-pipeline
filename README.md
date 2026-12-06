# Tessera Pipeline

Tessera takes a JSONL file of text records, checks and cleans each record, and
returns a new JSONL file containing the records that passed. It keeps the
uploaded source unchanged so the processing result can be traced back to its
input.

The current version is a Go API plus one or more Go workers. PostgreSQL stores
the workflow and acts as the work queue. MinIO stores the raw upload and
processed output. **Kafka is not currently used.**

## What the domain terms mean here

These words have specific roles in this application:

| Name | In Tessera |
| --- | --- |
| **Dataset** | One uploaded source file and its storage key. It is the preserved input, not a row-per-document collection or the processed output. |
| **Document** | One JSON object on one JSONL line. Go represents it as `document.Record`; workers parse it while processing. There is no documents table. |
| **Job** | One run of the processing rules against a Dataset, with a saved config, status, and total counts. Uploading the same file again creates another Job. |
| **Batch** | A line range within a Job and the unit of work claimed by a worker. It tracks its lease, outcome counts, and output shard. |
| **Deduplication** | Within one Job, hash normalized text with SHA-256. The first claim for a hash is eligible for output; later matching claims are counted as duplicates and omitted. The original source is not changed. |

Every input line receives exactly one outcome:

```text
input = accepted + duplicate + invalid + filtered
```

See the [Low-Level Developer Guide](docs/LOW_LEVEL_GUIDE.md) for the full
domain relationships, implementation walkthrough, failure behavior, and the
planned Kafka boundary.

## How one upload moves through the system

```text
Client
  │ multipart JSONL
  ▼
API ───────────────► MinIO: untouched source JSONL
  │
  └── PostgreSQL: Dataset + Job + pending Batches
                         │
                    worker polls and leases a Batch
                         │
                         ├── reads source lines from MinIO
                         ├── parses, validates, normalizes, filters
                         ├── claims normalized-text hash in PostgreSQL
                         ├── writes a JSONL shard to MinIO
                         └── commits batch status and Job counts
  │
  ▼
Client reads Job status/report and downloads ordered output shards
```

PostgreSQL is the current queue: each worker polls for a pending or expired
batch lease. The database is also the source of truth for job/batch status,
counts, and dedup claims. MinIO contains the original file and per-batch
outputs.

## Run locally

Requirements: Go 1.24+, Docker Compose, and the `migrate` CLI.

1. Copy `.env.example` to `.env`. Replace the example MinIO access key and
   secret with local development values. The provided database URL matches
   the local Compose PostgreSQL credentials.
2. Start PostgreSQL and MinIO:

   ```sh
   docker compose --profile app up -d postgres minio
   ```

3. Apply the database migrations:

   ```sh
   make migrate-up
   ```

4. Start the API and worker in separate terminals:

   ```sh
   go run ./cmd/api
   ```

   ```sh
   go run ./cmd/worker
   ```

The API listens on `http://localhost:8080`. MinIO's S3 API is
`http://localhost:9000`; its console is on port `9001`. The MinIO adapter
creates the configured bucket if it does not exist. Keep `.env` local and do
not commit credentials.

## Try the sample

Submit the repository's sample JSONL file:

```sh
curl.exe -F "file=@testdata/reviews.jsonl" -F "min_length=10" -F "batch_size=1000" http://localhost:8080/api/v1/datasets
```

The response contains a `job_id`, `QUEUED` status, and input line count. Use
that ID to check progress and, after completion, fetch the report and output:

```sh
$jobId = "paste-job-id-from-submit-response"
curl.exe "http://localhost:8080/api/v1/jobs/$jobId"
curl.exe "http://localhost:8080/api/v1/jobs/$jobId/report"
curl.exe -o cleaned.jsonl "http://localhost:8080/api/v1/jobs/$jobId/output"
```

The commands above use PowerShell syntax; on other shells, set the job ID in
that shell's variable syntax.

The sample has 10 input lines. With its default whitespace normalization and
the `min_length=10` setting above, the completed counts are 4 accepted, 2
duplicates, 3 invalid, and 1 filtered. The report and output endpoints return
HTTP 409 until the Job is complete.

## API

All routes are under `/api/v1`.

| Method and route | Purpose |
| --- | --- |
| `POST /datasets` | Upload and submit a JSONL file in multipart field `file`. Optional fields: `min_length`, `max_length`, `batch_size`. |
| `POST /uploads` | Stage a file without creating a Dataset or Job yet. |
| `POST /uploads/{uploadID}/process` | Create the Dataset, Job, and Batches from a staged upload. |
| `GET /jobs/{jobID}` | Read Job status and counts. |
| `GET /jobs/{jobID}/report` | Read the completed Job's config, counts, and output shard keys. |
| `GET /jobs/{jobID}/output` | Stream the completed output JSONL in batch order. |
| `GET /healthz`, `GET /readyz` | Liveness and readiness checks. |

Uploads are limited by `MAX_UPLOAD_MB`. Set `DATABASE_URL`,
`MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, and `MINIO_BUCKET`
in `.env`.

## Where Kafka would fit

Kafka would be an alternative way to notify workers that a Batch is ready. A
message would identify a `job_id` and `batch_id`; it would not carry the
dataset contents or replace PostgreSQL or MinIO. Workers would still read the
raw object, apply the same processing rules, store output shards, and record
durable completion/counts in PostgreSQL.

Kafka is not needed for the current MVP: PostgreSQL already provides durable
batch rows, atomic concurrent claims, leases, and crash recovery. Consider
Kafka if measured database polling becomes a bottleneck, lower-latency
dispatch is needed, or several independent consumers need batch events. A real
integration also needs to safely coordinate the PostgreSQL batch transaction
with Kafka publication (typically a transactional outbox), plus consumer
redelivery/retry handling. The current broker package and Compose Kafka
configuration are placeholders only; there is no active Kafka producer or
consumer.

## Code map and checks

| Path | Responsibility |
| --- | --- |
| `cmd/api`, `cmd/worker` | API and worker process entry points |
| `domain/` | Core data structures and repository/storage interfaces |
| `service/ingest` | Save original upload; create Dataset, Job, and Batches |
| `service/processing` | Parse, validate, normalize, filter, and hash one record |
| `service/batching` | Split source line counts into batch ranges |
| `internal/worker` | Poll, lease, process, and complete batches |
| `service/job` | Read status, build reports, and stream ordered output |
| `infrastructure/` | PostgreSQL, MinIO, and local filesystem adapters |
| `internal/db/queries`, `internal/db/migrations` | SQL queries and database schema |
| `di/` | Wire concrete implementations into API and worker |

Run the test suite with:

```sh
go test ./...
go vet ./...
```

The ingest-to-worker-to-output integration-style test uses local object
storage and in-memory repositories; it does not start real PostgreSQL or
MinIO. `make test` also enables Go's race detector and requires CGO plus a C
compiler.
