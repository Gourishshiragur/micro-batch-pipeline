# Micro-Batch Processing Pipeline

An idempotent, event-triggered batch processing framework built with **PySpark, Delta Lake, Azure Databricks source-format notebooks, and Azure Data Factory templates**.

Each incoming batch carries a `batch_id`. The pipeline is designed so that retries, reruns and replayed batches do not create duplicate rows: a Delta batch tracker short-circuits batches that were already committed, and a natural-key Delta `MERGE` makes a repeated write converge to the same rows.

> **Scope:** this is event-triggered batch processing (one file, one run). It does not use Spark Structured Streaming. For a Structured Streaming project, see `banking-streaming-scd2-pipeline`.
>
> **Validation status:** the Spark and Delta processing code runs and is tested locally (WSL, PySpark, Delta Lake, pytest). The Databricks notebooks and ADF templates are included but have not been executed in a live Azure environment. See [Current status](#current-status) and [Known limitations](#known-limitations).

## Problem statement

A micro-batch can be processed more than once because of transient failures, orchestrator retries, partial pipeline failures, replayed source files or manual reprocessing. A plain append then duplicates data.

This project uses two controls:

1. **Batch-level short-circuit.** A Delta tracker table stores committed `batch_id` values. A batch that is already `COMMITTED` is skipped before any write.
2. **Row-level convergence.** Incoming rows are de-duplicated on the natural key and written with a Delta `MERGE` on that key, so re-applying the same rows does not add rows.

## Target Azure architecture

```
 New batch file (JSON)
        |
        v
 ADLS Gen2 landing zone
        |  blob-created event
        v
 ADF storage-event trigger  ->  ADF pipeline (parameters, retry policy, failure path)
        |
        v
 Databricks orchestrator notebook (06_pipeline_orchestrator.py)
        |
        v
 Bronze  ->  Silver  ->  [batch tracker check]  ->  idempotent write (MERGE)  ->  Gold
                                  |                                                 |
                         already committed                                    reconciliation
                         -> SKIPPED_DUPLICATE                                 + audit log
```

The ADF templates and notebooks describe this target flow. It has not been run end to end in Azure (see status table).

## Local processing flow

```
 Source batch
      |
      v
 DependencyExecutor (dependency-ordered tasks, retry with backoff)
      |
      v
 IdempotentWriter
   1. batch_id already COMMITTED?  -> skip, status SKIPPED_DUPLICATE
   2. de-duplicate source rows on the natural key
   3. first write creates the target; later writes MERGE on the natural key
   4. record batch_id as COMMITTED in the tracker (after the target write)
      |
      v
 reconcile_batch (post-write check) -> JSONL log
```

## Core components

| Module | What it does |
|---|---|
| `src/pipeline/idempotent_writer.py` | Checks the Delta batch tracker, de-duplicates the source on the natural key, creates the target on first write or `MERGE`s on the natural key, then records the batch as `COMMITTED`. Returns a `WriteResult` (`skipped`, `rows_merged`, `reason`). |
| `src/pipeline/dependency_executor.py` | Runs tasks in dependency order. A failed task is retried with exponential backoff (`retry_backoff_seconds ** attempt`, up to `max_task_retries`); downstream tasks start only after their dependencies succeed. Task state is held in memory for the run. |
| `src/pipeline/reconciliation.py` | After a write, compares the de-duplicated source batch with the matching slice of the target (row counts and a key-based fingerprint) and appends a JSON line per batch to the reconciliation log. It returns a result object with `passed`; it does not raise on failure. |
| `src/pipeline/audit_logger.py` | Batch-level audit records. |
| `src/pipeline/logger.py` | Structured logs with batch ID, status and timing. |
| `src/pipeline/bronze_ingestion.py`, `silver_transform.py`, `gold_aggregation.py` | Reusable Bronze, Silver and Gold logic. |
| `src/data_generator/generate_sample_data.py` | Synthetic batches, including duplicate and replay scenarios. |
| `src/jobs/run_micro_batch.py` | Local driver for end-to-end runs, with optional simulated task failures. |

## Idempotency design

### 1. Batch tracker

The tracker is a Delta table with `batch_id`, `status`, `committed_at` and `row_count`.

```
batch_id not COMMITTED  ->  write target  ->  record COMMITTED
batch_id COMMITTED      ->  skip write    ->  status SKIPPED_DUPLICATE
```

The target is written **before** the tracker row. If the job fails between the two steps, the batch is replayed and the `MERGE` converges, so no data is lost. (Recording the batch first would risk marking a batch done whose data never landed.)

### 2. Source de-duplication

Rows in a batch are de-duplicated on the natural key before the write, using `dropDuplicates` on the configured key columns. When duplicate keys carry different values, the row kept is not specified (see limitations).

### 3. Delta MERGE

```
MERGE INTO target
USING deduplicated_source
ON target.device_id = source.device_id
AND target.event_timestamp = source.event_timestamp
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

The first batch creates the target with a plain Delta write (the schema comes from that batch); later batches use the `MERGE`.

## Reconciliation

For each batch, `reconcile_batch`:

- de-duplicates the source on the natural key,
- joins the target to the source keys to get the target slice for this batch,
- compares row counts and a fingerprint built from the key columns,
- appends the result (`passed`, counts, fingerprints, timestamp) to a JSONL log.

What this does and does not check: it detects keys that are missing from the target or duplicated in it. Because the fingerprint covers key columns only, it does not detect a wrong value in a non-key column.

## Databricks notebooks

```
notebooks/
  00_config.py
  01_generate_sample_data.py
  01_micro_batch_ingest.py
  02_bronze_ingestion.py
  03_silver_processing.py
  04_gold_aggregation.py
  05_reconciliation.py
  06_pipeline_orchestrator.py
```

`06_pipeline_orchestrator.py` receives `batch_id` and runs the stages in dependency order: Bronze, Silver, Gold, reconciliation. The notebooks are thin; the processing logic lives in `src/pipeline` so the same code is tested locally with pytest. Notebooks are stored as source-format `.py` files (`# Databricks notebook source`) for clean diffs.

## Azure Data Factory templates

| File | Role |
|---|---|
| `adf/pipeline_micro_batch.json` | Pipeline: Databricks notebook activity, parameters, retry policy, failure path |
| `adf/trigger_storage_event.json` | Storage-event trigger for newly landed batch files |
| `adf/linked_service_databricks.json` | Linked-service template |

These are deployment templates. They have not been deployed or executed. ADF activity retries can run a notebook more than once, which is why the write layer is idempotent.

## Local development and testing

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Generate synthetic batches:

```bash
python src/data_generator/generate_sample_data.py --num-batches 20 --duplicate-rate 0.25
```

Run the tests (the output shows the current test count):

```bash
PYTHONPATH=src python -m pytest -v
```

Run the local driver, optionally with simulated task failures:

```bash
PYTHONPATH=src python src/jobs/run_micro_batch.py
PYTHONPATH=src python src/jobs/run_micro_batch.py --simulate-failures 2
```

Expected replay behavior in the logs:

```
batch <batch_id> already committed, skipping
status = SKIPPED_DUPLICATE
```

## Project structure

```
micro-batch-pipeline/
  adf/
    linked_service_databricks.json
    pipeline_micro_batch.json
    trigger_storage_event.json
  docs/
    architecture.md
  notebooks/
    00_config.py  01_generate_sample_data.py  01_micro_batch_ingest.py
    02_bronze_ingestion.py  03_silver_processing.py  04_gold_aggregation.py
    05_reconciliation.py  06_pipeline_orchestrator.py
  src/
    data_generator/generate_sample_data.py
    jobs/run_micro_batch.py
    pipeline/
      audit_logger.py  bronze_ingestion.py  config.py  dependency_executor.py
      gold_aggregation.py  idempotent_writer.py  logger.py  reconciliation.py
      silver_transform.py  spark_session.py
  tests/
    test_audit_logger.py  test_idempotent_writer.py
    test_medallion_modules.py  test_reconciliation.py
  pytest.ini
  requirements.txt
```

## Design decisions

**Why a batch tracker as well as a MERGE?** The `MERGE` protects row-level correctness, but re-merging a committed batch costs a target scan. The tracker lets a replay skip that work. The `MERGE` remains the correctness backstop.

**Why MERGE instead of append?** A blind append duplicates rows on retry. A natural-key `MERGE` gives deterministic upserts.

**Why keep logic out of notebooks?** Notebooks only orchestrate. Keeping the logic in `src/pipeline` allows local pytest runs and avoids maintaining separate notebook and test implementations.

**Why retry in ADF if the executor also retries?** ADF retries an activity; the executor retries a task inside a run. Either can cause a rerun, so every write path has to be safe to repeat.

**Why WSL?** It gives a Linux environment close to the runtime used by Spark and Databricks. It is a development environment only.

## Current status

| Capability | Status |
|---|---|
| PySpark micro-batch framework | Implemented |
| Delta batch tracker (skip committed batches) | Implemented, locally tested |
| Source de-duplication and natural-key MERGE | Implemented, locally tested |
| Commit order (target first, then tracker) | Implemented |
| Dependency-ordered execution with retry and backoff | Implemented |
| Reconciliation (key presence, row counts) and JSONL audit log | Implemented, locally tested |
| Bronze, Silver, Gold modules | Implemented |
| Databricks source notebooks and orchestrator | Included, not executed on Databricks |
| ADF templates | Included, not executed |
| Live Databricks execution | Not performed |
| Live ADF event-trigger execution | Not performed |
| Production Azure deployment | Not performed |

## Known limitations

These describe the current code. Remove an item when it is fixed and covered by a test.

1. **No staleness guard on the MERGE.** `UPDATE SET *` always overwrites. Replaying an older batch (different `batch_id`) can overwrite newer values for the same key.
2. **De-duplication keeps an unspecified row.** When duplicate keys carry different values, `dropDuplicates` does not define which one wins, and it is evaluated more than once per batch.
3. **Reconciliation checks keys, not values.** Counts and the key fingerprint cannot detect a wrong non-key value. The fingerprint is also truncated, and a failed check is recorded but does not raise.
4. **Same `batch_id`, different content, is skipped.** A corrected resend under the same ID is ignored.
5. **Concurrent runs of the same `batch_id`.** Both can pass the committed check. The `MERGE` keeps the rows correct, but the tracker is an append-only table, so duplicate tracker rows or Delta write conflicts are possible. The first-batch table creation is also not safe against concurrent creation.
6. **Executor state is per process.** Task status is in memory. A new process runs every task again; re-run safety comes from the tasks being idempotent, not from the executor remembering earlier success. All exceptions are retried, including permanent ones.
7. **Reconciliation log is a local file append.** It is not safe for concurrent runs and may not be supported on every Databricks storage path.
8. **Schema comes from the first batch.** A later batch with a new column fails at the `MERGE`.
9. **Not run on Databricks or ADF.**

## Roadmap

- Add an ingestion-timestamp condition to the MERGE and choose the de-duplication winner explicitly.
- Replace the key fingerprint with a value-level, order-independent fingerprint over all business columns, and fail the run when reconciliation fails.
- Write the tracker with a `MERGE` on `batch_id`, store a content hash, and flag a re-used ID with different content.
- Move the reconciliation log to a Delta audit table.
- Run the notebooks on Databricks (Unity Catalog Volume) and record measured results.

## Technology stack

Python, PySpark, Delta Lake, Azure Databricks source-format notebooks, Azure Data Factory templates, ADLS Gen2 design, pytest, Git, WSL.

## Related project

`banking-streaming-scd2-pipeline`: Spark Structured Streaming with SCD Type 2 history in Delta Lake.
