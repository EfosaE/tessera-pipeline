test/fakes, testdata in-memory fakes, the 10-line sample dataset

# Tessera Pipeline

Tessera Pipeline is a Go MVP for preparing canonical JSONL training data. A
client uploads a dataset, the API records a job and line-based batches in
PostgreSQL, and independent workers validate and normalize records, remove
exact text duplicates, filter by length, and write processed JSONL shards to
private object storage. Clients can check progress, read a report, and download
the ordered output.

The current implementation uses PostgreSQL polling. Kafka, alternate input
formats, tokenization, quality scoring, and model-training orchestration are
intentionally out of scope until the MVP workflow is understood and measured.

For the detailed code walkthrough, data lifecycle, failure behavior, and an
interview-ready explanation, see the [Low-Level Developer Guide](docs/LOW_LEVEL_GUIDE.md).

## Architecture

Solid nodes and arrows are implemented in the MVP. Dashed nodes/arrows are
possible later work, not runtime dependencies.

```mermaid
flowchart LR
    client[CLI or HTTP client] --> api[Go API]
    api -->|raw JSONL| objects[(Private object storage)]
    api -->|datasets, jobs, batches| db[(PostgreSQL)]
    db -->|claim pending batch| worker[Go polling worker]
    objects -->|read original lines| worker
    worker -->|dedup claims and batch/job counts| db
    worker -->|deterministic JSONL shards| objects
    client -->|status and report| api
    api -->|ordered output stream| client
    objects -.->|later: training artifacts| consumer[Training consumer]
    broker[Kafka, deferred] -.->|later: wake workers| worker
    adapters[CSV and HTML adapters, deferred] -.-> api
    worker -.->|later stages| later[Quality scoring and tokenization]
    classDef mvp stroke:#247a48,stroke-width:2px;
    classDef planned stroke:#727b86,stroke-width:2px,stroke-dasharray:5 5;
    class api,db,objects,worker mvp;
    class broker,adapters,later,consumer planned;
```

### MVP scope

- Multipart upload with configurable minimum/maximum text length and batch size.
- Optional staged upload followed by an explicit process request.
- PostgreSQL-backed datasets, jobs, line-range batches, leases, and exact-dedup claims.
- Horizontal worker processes that claim work with `FOR UPDATE SKIP LOCKED`.
- Per-batch counts, deterministic output keys, completed-job reports, and ordered JSONL download.
- MinIO for shared object storage; a local filesystem adapter is available for tests and development.

### Main components

| Path                                  | Responsibility                                                      |
| ------------------------------------- | ------------------------------------------------------------------- |
| `cmd/api`, `cmd/worker`               | Separate API and worker process entry points                        |
| `domain/`                             | Core entities, repository contracts, and shared errors              |
| `service/`                            | Ingest, pure document processing, batching, and job/report behavior |
| `internal/handler`, `internal/router` | HTTP endpoints and request/response mapping                         |
| `internal/worker`                     | Poll, lease, process, and complete batches                          |
| `infrastructure/`                     | PostgreSQL, transaction, MinIO, and local-storage adapters          |
| `internal/db/`                        | SQL migrations, sqlc queries, and connection pool                   |
| `di/`                                 | Concrete dependency wiring for each process                         |

## Run Locally

Requirements: Go 1.24.2+, Docker Compose, and `golang-migrate` for applying
migrations. `sqlc` is only needed when changing query definitions.

```bash
cp .env.example .env
make up
docker compose --profile app up -d minio
make migrate-up
go test ./...
make run-api       # terminal 1
make run-worker    # terminal 2
```

For multiple local workers, give each process a distinct `WORKER_ID`. To run
the API and worker in Compose, apply migrations first, then use
`docker compose --profile app up --build`; the Compose app uses the internal
PostgreSQL and MinIO service addresses. Host-run programs use `localhost`.

`make test` enables Go's race detector and therefore needs CGO plus a C compiler.
`go test ./...` is the portable test command when those are unavailable.

## API

All API routes are under `/api/v1`.

| Method and path                    | Purpose                                                                                                          |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `POST /datasets`                   | Upload and submit canonical JSONL in one request; optional form fields: `min_length`, `max_length`, `batch_size` |
| `POST /uploads`                    | Stage a file without creating a job; multipart field is `file`                                                   |
| `POST /uploads/{uploadID}/process` | Create the dataset/job/batches for a staged upload                                                               |
| `GET /jobs/{jobID}`                | Read job status and counts                                                                                       |
| `GET /jobs/{jobID}/report`         | Read the completed-job report                                                                                    |
| `GET /jobs/{jobID}/output`         | Download completed output as JSONL                                                                               |
| `GET /healthz`, `GET /readyz`      | Liveness and readiness checks                                                                                    |

Example direct submit and follow-up:

```bash
curl -F 'file=@testdata/reviews.jsonl' \
     -F 'min_length=10' -F 'batch_size=100' \
     http://localhost:8080/api/v1/datasets

curl http://localhost:8080/api/v1/jobs/<jobID>
curl http://localhost:8080/api/v1/jobs/<jobID>/report
curl -o cleaned.jsonl http://localhost:8080/api/v1/jobs/<jobID>/output
```

The output and report return HTTP 409 until processing is complete. Uploads are
limited by `MAX_UPLOAD_MB`. Configure `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`,
`MINIO_SECRET_KEY`, and `MINIO_BUCKET` in `.env`; MinIO's S3 API is port 9000
(the console on port 9001 is not an endpoint).

## Tests and Design Notes

Run `go test ./...`. Tests cover parsing/processing, batch splitting, upload
handling, storage adapters, job output/report behavior, and an integration-style
ingest-to-worker-to-download flow using local storage and in-memory repositories.

PostgreSQL is the source of truth. Batch completion and job outcome-count
aggregation share one transaction; deterministic shard names make retries
overwrite the same output object. Deduplication hashes normalized text and is
scoped to a job. See the [Low-Level Developer Guide](docs/LOW_LEVEL_GUIDE.md)
for the detailed algorithm, failure boundaries, and known limitations.
