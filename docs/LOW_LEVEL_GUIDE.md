# Low-Level Developer Guide

This guide explains the Tessera implementation from the end-to-end flow into
its domain concepts: what each concept means here, how one uploaded line
moves through the system, which packages perform each step, and where Kafka
would fit if the current queue stops meeting operational needs.

## 1. The Short Version

Tessera takes a JSONL file and produces a cleaned JSONL output:

1. The API saves the original file in object storage.
2. PostgreSQL records the file, a processing job, and line-range batches.
3. Workers claim batches from PostgreSQL, process each input line, and write
   one output shard per batch.
4. PostgreSQL records batch completion and job-wide counts.
5. The API reports status and streams the completed shards in order.

In the current MVP, PostgreSQL is both the durable workflow database and the
work queue. Workers poll it; Kafka is not running or required. Deduplication
means comparing SHA-256 hashes of normalized text within a job. A duplicate
is counted and left out of the processed output; the original upload is never
modified.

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

### Where Kafka fits (and why it is not used yet)

**Current implementation:** `ingest.Submit` writes Dataset, Job, and Batch
rows in a PostgreSQL transaction. `worker.Runner.Run` repeatedly calls
`batch.Repository.ClaimNext`; the SQL query atomically leases one available
batch using `FOR UPDATE SKIP LOCKED`. PostgreSQL therefore already acts as the
work queue as well as the source of truth. This is simple and sufficient for
the current MVP.

**Possible Kafka implementation:** Kafka would sit between “batches are ready”
and “workers start processing them.” A message would carry identifiers such
as `job_id` and `batch_id`, not the source file or the document contents. A
worker would receive the message, load the batch/job and raw source from the
existing stores, run the same processing rules, write the same output shard,
and record completion in PostgreSQL. Kafka would distribute/wake work; it
would not replace the Dataset, Job, Batch, dedup, or object-storage roles.

There is an important consistency problem to solve before publishing those
messages: the API cannot atomically commit both a PostgreSQL transaction and a
Kafka publish. If it commits the Batch row but crashes before publishing, the
batch can be stranded; if it publishes first and the database transaction
rolls back, Kafka contains a task for nonexistent work. A production-ready
integration should add a **transactional outbox**: record the task in
PostgreSQL in the same transaction as the Batch, then have a publisher relay
outbox rows to Kafka. Consumers must also tolerate redelivery by using
PostgreSQL batch state and the existing idempotent completion/dedup behavior.

Kafka becomes worth considering when measurements or product requirements
show that database polling/claiming is a bottleneck, workers need lower-latency
dispatch, multiple independent consumer groups need the same work events, or
bursty workloads need broker-based buffering. It also adds deployment and
operational cost, retries/offset handling, monitoring, and outbox work; the
Compose file notes a substantial memory cost for a single-broker local setup.
Do not add Kafka merely because the placeholder package exists.

`domain/broker/broker.go` currently defines only placeholder publisher and
consumer interfaces. There is no Kafka client, producer, consumer, topic
configuration, outbox, or active Kafka code path. `internal/config` and
`docker-compose.yml` contain TODO/commented placeholders only.

## 3. Domain Model: What These Names Mean in Tessera

These are not interchangeable labels. Each one answers a different question:

| Concept | Meaning in this codebase | Where it lives / why it exists |
| --- | --- | --- |
| **Dataset** | The uploaded source file as an immutable input: its ID, original filename, object-storage key, and number of JSONL lines. It is not the cleaned output and does not mean a separate database row for every document. | `domain/dataset`; `datasets` table plus the untouched source object in MinIO. |
| **Document** | One input record, represented in Go as `document.Record` (`id`, `text`, optional `source` and `metadata`) and encoded as one JSONL line. `processing.ParseLine` creates this value while a worker is processing; the MVP does not store a `documents` table. | `domain/document`; parsed from the raw object and, if accepted, serialized into an output shard. |
| **Job** | One attempt to process a Dataset using one saved `ProcessingConfig`. It owns the status and aggregate counts, and it is the scope for duplicate detection. Submitting the same file again creates another Job. | `domain/job`; `jobs` table. |
| **Batch** | One piece of a Job's work: a 0-based batch index and a 1-based inclusive start/end line range in the raw JSONL. It also tracks its lease, attempts, per-batch counts, and output-shard key. It is the unit a worker claims and completes. | `domain/batch`; `batches` table. |
| **Dedup claim** | A record that a particular normalized-text SHA-256 hash has already been claimed in a Job, including the batch and document ID that claimed it first. It is not a second copy of the document and does not delete or rewrite anything. | `domain/dedup`; `dedup_hashes` table, unique on `(job_id, content_hash)`. |
| **Upload metadata** | A temporary staged-upload record. It points at a staged object and, after processing, at the Job created from it. It is not the Dataset created by submission. | `dataset.UploadMetadata`; `upload_metadata` table and `POST /uploads` flow. |

### What “deduplication” actually does

For each record that parses, has a non-empty ID and text, and passes the
configured length limits:

1. `service/processing` normalizes text when enabled: CRLF/CR become LF,
   repeated spaces and tabs collapse to one space, and leading/trailing
   whitespace is trimmed. It does not lowercase text.
2. The processor calculates SHA-256 over that normalized text only. ID,
   source, and metadata do not affect the hash; matching is case-sensitive.
3. The worker asks `dedup.Repository.ClaimHash` to claim
   `(job_id, content_hash)` in PostgreSQL. The unique key means only one
   document in that Job wins. A winner is written to output; a later document
   with the same hash increments the duplicate count and is omitted.
4. Invalid and filtered records never make a dedup claim. A new Job has a
   separate dedup scope, even when it processes the same Dataset.

The original JSONL is preserved either way. Deduplication changes only which
records appear in the processed output and how the Job counts them. A retry of
the same batch/document is recognized as the same owner of its hash, so it
can be emitted again when rebuilding that batch's shard rather than being
misclassified as a duplicate.

### How the concepts relate

```text
Dataset (one untouched source JSONL object)
  └── Job (one run of the processing rules against that Dataset)
        ├── saved config and aggregate outcome counts
        ├── Batch 0 (source lines 1–N)  -> output shard 0
        ├── Batch 1 (source lines N+1–2N) -> output shard 1
        └── Dedup claims (normalized text hashes, scoped to this Job)

Each source line -> a temporary document.Record in worker memory
                  -> one outcome: accepted, duplicate, invalid, or filtered
```

The source object remains available as the untouched input. Only accepted
records are written to output shards. The job-level invariant is:

```text
input = accepted + duplicate + invalid + filtered
```

`input` is the number of source lines. A blank or malformed line still counts
as input and will normally be classified as invalid.

The Job stores the processing configuration as JSONB. Its `input` count is
known at submission time; the other counts accumulate as batches complete.
The same balance rule applies to per-batch and job-level counts.
`accepted` means a record passed validation/filtering and won the exact-dedup
claim. Only accepted records are written to the output JSONL.

Do not confuse the **Job status** `ACCEPTED` with the **record outcome**
`accepted`: the Job's initial status means its request was constructed. The
API normally responds after the Job has transitioned to `QUEUED`; the record
outcome means a particular document survived the processing rules and dedup
check.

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
