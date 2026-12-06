# Low-Level Developer Guide

This guide describes what the current code does, where each responsibility
lives, and the tradeoffs in the MVP. It is intended as a code-reading map and
as a practical explanation of the project in a technical interview.

## 1. The Short Version

Tessera accepts canonical JSON Lines (JSONL), stores the untouched source in
object storage, and records a job plus line-range batches in PostgreSQL. Worker
processes compete to lease batches, parse and validate each record, normalize
text, filter by configured length, and use a shared PostgreSQL table to detect
exact text duplicates. Each batch writes a deterministic JSONL shard. The API
reports progress and streams the completed shards in batch order.

PostgreSQL is both the durable workflow state and the MVP work queue. There is
no Kafka dependency in the active code path.

## 2. Runtime Shape

```mermaid
flowchart TB
    subgraph API_Process[API process]
        routes[Chi routes] --> handlers[HTTP handlers]
        handlers --> ingest[Ingest service]
        handlers --> jobservice[Job and report service]
    end
    subgraph Worker_Process[Worker process]
        poll[Poll and claim] --> process[Process one batch]
    end
    subgraph Durable_State[Durable state]
        datasets[(datasets)]
        jobs[(jobs)]
        batches[(batches)]
        dedup[(dedup_hashes)]
        objects[(MinIO bucket)]
    end
    ingest --> datasets
    ingest --> jobs
    ingest --> batches
    ingest --> objects
    poll --> batches
    process --> jobs
    process --> datasets
    process --> dedup
    process --> batches
    process --> objects
    jobservice --> jobs
    jobservice --> batches
    jobservice --> objects
```

`di/builders.go` constructs the API and worker independently. Both processes
connect to the same PostgreSQL database and MinIO bucket. Domain interfaces
keep service code independent from pgx and the MinIO SDK; concrete adapters
live under `infrastructure/`.

## 3. Data Model

| Entity/table    | Meaning                                                                       |
| --------------- | ----------------------------------------------------------------------------- |
| Dataset         | One preserved source file and its original object key/document count          |
| Job             | One processing request/configuration and aggregate outcome counts             |
| Batch           | A 0-based work item covering a 1-based inclusive range of source lines        |
| Dedup hash      | The first `(batch, document ID)` to claim a normalized text hash within a job |
| Upload metadata | Optional staging record linking a staged object to the job created from it    |

The job stores the processing configuration as JSONB. Counts satisfy:

```text
input = accepted + duplicate + invalid + filtered
```

`accepted` means a record passed validation/filtering and won the exact-dedup
claim. Only accepted records are written to the output JSONL.

### State transitions

```mermaid
stateDiagram-v2
    [*] --> ACCEPTED: construct job
    ACCEPTED --> QUEUED: submit transaction commits
    QUEUED --> RUNNING: first batch completion is applied
    RUNNING --> COMPLETED: all job batches completed

    [*] --> PENDING: create batch
    PENDING --> LEASED: worker claims
    LEASED --> COMPLETED: output stored and DB completion commits
    LEASED --> LEASED: lease expires, another worker reclaims
```

The batch query uses `FOR UPDATE SKIP LOCKED` so concurrent workers do not
block each other or claim the same available row. An expired lease can be
claimed again. The current MVP does not implement a bounded retry policy or
dead-letter queue.

## 4. Ingestion Paths

### Direct submit: `POST /api/v1/datasets`

1. The handler enforces `MAX_UPLOAD_MB`, parses multipart form data, and accepts
   the `file` part plus optional `min_length`, `max_length`, and `batch_size`.
2. The multipart parser keeps file data above its small memory threshold in a
   temporary file; the handler passes an `io.Reader` to the service.
3. `ingest.Submit` validates the filename, reader, and positive batch size. It
   streams the original bytes into object storage while counting JSONL lines.
4. It generates dataset/job IDs, splits the line count into inclusive ranges,
   and creates the dataset, job, and batches in one PostgreSQL transaction.
5. It changes the initial job status from `ACCEPTED` to `QUEUED` before commit.
   The response contains the job ID, queued status, and input count.

The raw source object is written before the database transaction. If that
transaction fails, the current MVP can leave an unreferenced raw object; there
is no general object garbage collector yet.

### Staged upload: `POST /api/v1/uploads`

Staging stores a non-empty object under an upload-specific key and creates an
`upload_metadata` row. It does not create a dataset or job. The process route
loads that object, submits it through the same ingest logic, links the upload
row to the resulting job, and deletes the temporary staged object. A sequential
repeat after the link is saved returns the existing job. Concurrent process
requests are not protected by an atomic claim and can race before that link is
written.

## 5. Concrete End-to-End Example

Imagine an analyst uploading four customer-review records and asking Tessera to
keep text with at least 8 characters. The example uses direct submit; a staged
upload reaches the same `Submit` path after the process request.

### Input and request

The uploaded file is canonical JSONL: one JSON record per line. This exact
four-line input is also used by
`internal/worker/mvp_integration_test.go`:

```jsonl
{"id":"one","text":"A useful training record"}
{"id":"short","text":"tiny"}
not json
{"id":"duplicate","text":"A  useful training record"}
```

The client sends it as the `file` multipart field to
`POST /api/v1/datasets`, with `min_length=8` and `batch_size=2`. The API's
default config enables whitespace normalization; no maximum length is set.
These settings are persisted with the job, so the worker applies the same
rules later.

### What happens to it

For the concrete outcomes below, assume batch 0 is processed before batch 1,
as in the integration test. If workers process them in the opposite order,
line 4 may win the dedup claim instead; exactly one copy is still emitted.

1. **API receives and preserves the bytes.** The handler streams the multipart
   file to `ingest.Submit`. Ingestion writes the original JSONL to a raw object
   key under `datasets/<datasetID>/raw/` and counts four lines. It does not
   rewrite or clean the source.
2. **Ingestion creates durable work.** One database transaction creates the
   dataset, a job with `input_count=4` and the selected config, and two pending
   batches. Batch 0 covers lines 1–2; batch 1 covers lines 3–4. The job becomes
   `QUEUED` when that transaction commits. The API responds with the job ID,
   `QUEUED`, and `total_documents: 4`.
3. **A worker claims a batch.** The worker polls PostgreSQL and leases a
   pending batch. It loads the job config and dataset's raw object, then scans
   to just the claimed line range. Each line is considered one input record.
4. **The worker applies rules to each line.**

   | Line | Input and processing | Outcome |
   | --- | --- | --- |
   | 1 | Valid JSON with ID `one`. Text remains `A useful training record`; its 24 characters meet the minimum. The worker hashes the normalized text and this job wins the dedup claim. | Accepted; emitted to output |
   | 2 | Valid JSON with ID `short`. `tiny` has 4 characters, below `min_length=8`. | Filtered; not emitted |
   | 3 | `not json` cannot be parsed as a record. | Invalid; not emitted |
   | 4 | Valid JSON with ID `duplicate`. Two spaces normalize to one, so its text becomes `A useful training record`. The hash matches line 1 in the same job. | Duplicate; not emitted |

   Invalid JSON is counted rather than failing the batch. The deduplication
   comparison uses normalized text, not the record ID, and is shared across
   batches through PostgreSQL.
5. **Each batch writes its shard, then records completion.** Batch 0 writes
   line 1's accepted JSON to
   `datasets/<datasetID>/processed/<jobID>/part-000000.jsonl`. Batch 1 writes
   an empty shard to `.../part-000001.jsonl`, because neither of its records
   is accepted. After storing each shard, the worker commits batch completion
   and that batch's counts in a database transaction. Completing all batches
   finalizes the job as `COMPLETED`.
6. **The API reports and returns the result.** The final counts are
   `input=4, accepted=1, duplicate=1, invalid=1, filtered=1`; these balance
   because every input line has exactly one outcome. The report lists both
   batch shard keys. The output endpoint streams the shards in batch order;
   the empty second shard contributes no bytes, so the downloaded JSONL is:

   ```jsonl
   {"id":"one","text":"A useful training record"}
   ```

The worker may process the two batches in either order (or on separate
workers); the job-level dedup claim ensures the repeated text is emitted only
once. Which matching record wins can therefore depend on worker timing. This
small example is an end-to-end walkthrough, not a promise of stable duplicate
selection.

## 6. Worker Algorithm

`internal/worker.Runner.Run` repeatedly asks the batch repository for work. If
none is available, it waits for `WORKER_POLL_INTERVAL`. On a claim it:

1. Loads the job and dataset to obtain the persisted config and original object
   key.
2. Opens the untouched JSONL and scans to the batch's line range. The scanner
   accepts a maximum line size of 64 MiB.
3. Parses each line as `document.Record` (`id`, `text`, optional `source`,
   optional `metadata`). Malformed JSON is counted as invalid and does not fail
   the whole batch.
4. Applies the stateless processor in `service/processing`:
   - require a non-empty ID and text;
   - optionally normalize CRLF/CR to LF and collapse spaces/tabs;
   - filter text shorter/longer than configured rune-count limits;
   - hash the normalized text with SHA-256.
5. For each eligible record, calls `dedup.Repository.ClaimHash`. The unique key
   is `(job_id, content_hash)`, so identical normalized text in different
   batches is detected across worker processes. The hash is case-sensitive and
   ignores ID/source/metadata.
6. Marshals winning records into a per-batch JSONL buffer. Duplicate, invalid,
   and filtered records contribute to counts but are not emitted.
7. Stores the shard at
   `datasets/<datasetID>/processed/<jobID>/part-<index>.jsonl`. The key is
   deterministic so a retry overwrites that batch's prior shard.
8. In one database transaction, marks the batch complete, changes the job to
   `RUNNING` when completion is newly applied, adds outcome counts, and
   conditionally finalizes the job when every batch is complete.

Before committing, the worker verifies that every input line in the range is
accounted for. The idempotent batch status guard is important: if a batch was
already completed, job counts must not be added a second time.

### Why dedup claims are retry-aware

Dedup claims are made before the completion transaction. A worker can therefore
crash after claiming hashes but before saving the batch result. On retry,
`ClaimHash` returns “first” for the same `(batch, document ID)` owner, allowing
that record back into its shard rather than incorrectly counting it as a
duplicate. Another document with the same hash remains a duplicate.

## 7. Status, Report, and Output

- `GET /api/v1/jobs/{id}` returns status and aggregate counts.
- `GET /api/v1/jobs/{id}/report` requires a completed job and balanced counts;
  it returns config, dataset version, counts, and non-empty output keys in
  batch order.
- `GET /api/v1/jobs/{id}/output` has the same readiness requirement. The
  service opens shard objects in repository order and exposes them through an
  `io.MultiReader`, avoiding a full-job in-memory concatenation.
- Both report and output return HTTP 409 while the job is incomplete.

The output shards themselves are buffered in memory while a batch is processed.
The original upload is streamed, but the memory cost of a worker is therefore
related to the accepted output size of its largest batch.

## 8. Persistence and Failure Boundaries

`domain/` defines interfaces; `infrastructure/pg_*_adapter.go` maps those
interfaces to generated sqlc queries. `PgTxManager` stores the active pgx
transaction in the context. Adapters use that transaction when present, which
lets the ingest creation sequence and worker completion sequence share one
atomic commit.

Object storage and PostgreSQL cannot share a transaction. The worker writes a
deterministic shard first, then commits the batch row and counts. If the DB
transaction fails, retrying rewrites the same object key. If the process dies
after a DB commit, the batch is already complete and will not be counted again.
The original-file write during ingest has the separate orphan-object risk
described above.

## 9. Package Map

| Package                                              | What to read first                                              |
| ---------------------------------------------------- | --------------------------------------------------------------- |
| `cmd/api`, `cmd/worker`                              | Process startup and graceful shutdown                           |
| `di`                                                 | Which concrete adapters are assembled for each process          |
| `domain/{dataset,job,batch,dedup,storage,txmanager}` | Persisted concepts and service contracts                        |
| `service/ingest`                                     | Upload staging, source preservation, and job creation           |
| `service/batching`                                   | Conversion of input line count to batch ranges                  |
| `service/processing`                                 | Pure parsing, validation, normalization, filtering, and hashing |
| `internal/worker`                                    | Claim and process lifecycle                                     |
| `service/job`                                        | Status, report, and ordered output composition                  |
| `infrastructure/pg_*`                                | PostgreSQL adapter behavior and row mapping                     |
| `infrastructure/minio_storage_adapter.go`            | S3-compatible object operations                                 |
| `internal/db/queries`, `internal/db/migrations`      | SQL and durable schema                                          |
| `internal/handler`, `internal/router`                | HTTP contract                                                   |

## 10. Tests and Local Development

```bash
go test ./...
go vet ./...
```

The worker integration-style test runs ingest, batch creation, worker
processing, report generation, and output download with the local filesystem
store and in-memory repositories. Adapter tests cover local storage and MinIO
behavior. PostgreSQL end-to-end testing requires a running database with
migrations applied; the current main integration test does not boot a real
Postgres or MinIO server.

`make test` adds `-race` and requires CGO plus a C compiler. `make up` starts
the local PostgreSQL service; `make migrate-up` applies schema migrations.
`make sqlc` regenerates query wrappers after SQL changes.

## 11. Interview Walkthrough

### A concise explanation

> I built a Go data-preparation pipeline with a separate HTTP API and worker
> process. Uploads are preserved in object storage, while PostgreSQL stores the
> dataset, job, batch, lease, and dedup state. The API splits JSONL into line
> ranges; workers claim batches concurrently using `SKIP LOCKED`, normalize and
> validate each record, filter by length, and claim a normalized-text hash for
> exact deduplication. Each worker writes a deterministic JSONL shard, then
> commits batch completion and aggregate counts together. The API exposes job
> status, a report, and an ordered stream of completed shards. I kept Kafka out
> of the MVP because PostgreSQL polling is enough to validate correctness and
> operational needs first.

### Design choices worth explaining

- **Why line-based batches?** They are simple to persist and let independent
  workers share one source without first loading the dataset into memory.
- **Why PostgreSQL as the queue?** It keeps MVP infrastructure small while
  `SKIP LOCKED` provides safe concurrent claims. A broker can be added later if
  measured throughput or fan-out requires one.
- **Why deterministic object keys?** Retrying a batch overwrites its output
  rather than creating duplicate shards.
- **Why store dedup state in Postgres?** Workers need a shared cross-process
  uniqueness boundary; a local map would miss duplicates handled elsewhere.
- **How are counts protected?** The batch completion guard and count update are
  in the same transaction, so replaying a completed batch does not double-add.

### Be candid about current limitations

- Each batch currently scans from the start of the source to reach its line
  range. With many batches this repeats I/O; a future version could persist byte
  offsets or pre-split the source.
- A batch's output is buffered in memory. Large batches may need temporary
  files or streaming multipart object uploads.
- The winning copy of a duplicate depends on worker timing, so output choice
  is not deterministic across runs when duplicates span batches.
- There is no bounded retry/dead-letter policy, object cleanup job, Kafka
  transport, or real database-backed end-to-end test yet.
- The system targets shared object storage and a shared Postgres service; one
  VPS deployment does not protect against loss of that machine.
