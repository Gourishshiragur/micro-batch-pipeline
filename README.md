# Micro-Batch Processing Pipeline

Idempotent micro-batch ingestion framework built on **PySpark + Delta Lake**, designed to guarantee
**zero duplicate writes** across retries, re-runs, and out-of-order replays — the operational problem
that shows up constantly in production batch pipelines when a job fails mid-write or gets re-triggered.

This project models the failure-recovery patterns of a real ingestion platform: batch tracking,
dependency-ordered execution, retry handling, and post-write reconciliation.

## Why this exists

Batch pipelines fail. Networks blip, clusters get pre-empted, orchestrators retry jobs automatically.
The naive response — "just re-run it" — silently produces duplicate rows unless the pipeline is
explicitly designed to be idempotent. This project implements that design pattern end-to-end and
validates it under simulated failure conditions.

## Architecture

```
                 ┌─────────────────────┐
                 │   Source Landing     │
                 │  (raw batch files)   │
                 └──────────┬───────────┘
                            │
                            ▼
                 ┌─────────────────────┐
                 │  Dependency Executor │  ← DAG-ordered task runner
                 │  (retry + backoff)   │
                 └──────────┬───────────┘
                            │
                            ▼
                 ┌─────────────────────┐
                 │  Batch Tracker Table │  ← has this batch_id already
                 │  (Delta, idempotency │     been committed? skip if so
                 │   ledger)            │
                 └──────────┬───────────┘
                            │  (new batch only)
                            ▼
                 ┌─────────────────────┐
                 │  Idempotent Writer   │  ← Delta MERGE on natural key,
                 │  (MERGE upsert)      │     not blind append
                 └──────────┬───────────┘
                            │
                            ▼
                 ┌─────────────────────┐
                 │   Reconciliation     │  ← source vs. target row counts,
                 │   (audit + alert)    │     checksum validation
                 └─────────────────────┘
```

## Core components

| Module | Responsibility |
|---|---|
| `pipeline/idempotent_writer.py` | Delta `MERGE`-based upsert keyed on natural key + batch tracking ledger so a re-run of the same `batch_id` is a guaranteed no-op |
| `pipeline/dependency_executor.py` | Lightweight DAG task runner — tasks declare dependencies, executor retries failed tasks with exponential backoff without re-running already-succeeded upstream tasks |
| `pipeline/reconciliation.py` | Post-write row-count and checksum reconciliation between source batch and committed target partition |
| `pipeline/logger.py` | Structured JSON logging (batch_id, task_id, duration, status) for operational traceability |
| `data_generator/generate_sample_data.py` | Produces synthetic batch files, including deliberately duplicated/replayed batches, to exercise idempotency under test |

## Results (simulated test harness)

- **0 duplicate writes** across 100+ simulated replay/retry scenarios (`tests/test_idempotent_writer.py`)
- Dependency executor correctly skips already-succeeded tasks on partial-DAG retry
- Reconciliation catches induced row-count mismatches in all seeded failure cases

## Deployment architecture: Databricks + ADF

Production deployment is **Azure Databricks (via Repos) orchestrated by Azure Data Factory** —
not a standalone Python job:

```
ADF Storage Event Trigger (new file lands)
        |
        v
ADF Pipeline "pl_micro_batch_ingest"  (adf/pipeline_micro_batch.json)
        |  Notebook Activity, retry: 3x @ 60s intervals (ADF-native, not custom Python retry)
        v
Databricks Notebook  (notebooks/01_micro_batch_ingest.py)
        |  imports src/pipeline/* via Databricks Repos -- same code pytest covers
        v
IdempotentWriter -> Delta MERGE + batch tracker ledger  (ADLS mount / Unity Catalog)
        |
        v
Reconciliation check -- raises on mismatch, which fails the ADF activity
        |
        v
On failure: WebActivity -> alert webhook
```

| File | Role |
|---|---|
| `notebooks/01_micro_batch_ingest.py` | Databricks notebook (source-format `.py`, importable into Databricks directly) — thin orchestration layer that calls the tested `src/pipeline/*` modules |
| `adf/pipeline_micro_batch.json` | ADF pipeline definition: Notebook Activity with retry policy, plus a failure-path alert activity |
| `adf/linked_service_databricks.json` | ADF→Databricks linked service (cluster + Key Vault-backed PAT token) |
| `adf/trigger_storage_event.json` | Blob-created event trigger — fires the pipeline per landed file, passing `batch_id` as a parameter |

**Why the core logic still lives in tested `.py` modules instead of directly in the notebook**:
Databricks Repos puts the repo root on `sys.path`, so the notebook imports `pipeline.idempotent_writer`
the same way `tests/test_idempotent_writer.py` does — there's exactly one implementation, and CI
runs the pytest suite against it before anything is promoted to the Databricks Repos production
branch. The notebook itself has no business logic to test; it's parameter wiring.

**Why retries are ADF-native, not custom Python**: ADF's activity `policy.retry` /
`retryIntervalInSeconds` (see `pipeline_micro_batch.json`) already does exponential-ish retry
at the orchestration layer, and it's what actually re-triggers the notebook in production — a
Python-level retry loop inside the notebook would just be redundant with what the orchestrator
already guarantees. This is also *why* idempotency at the write layer matters so much here:
ADF will happily re-run the whole notebook on failure, so the write path has to tolerate that.

## Local development & testing

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# generate synthetic batch data (includes intentional duplicate batches)
python src/data_generator/generate_sample_data.py --num-batches 20 --duplicate-rate 0.25

# run the idempotency + reconciliation test suite (same modules the notebook imports)
pytest tests/ -v

# optional: run the standalone local driver (useful for fast local iteration
# without a Databricks cluster; not used in production — see adf/ instead)
python src/jobs/run_micro_batch.py --simulate-failures 2
```

## Design notes

- **Idempotency key**: every incoming batch carries a `batch_id`. The tracker table is checked
  *before* any write; a previously committed `batch_id` short-circuits the job as a no-op rather
  than relying on the MERGE alone to prevent duplicates — this avoids re-scanning large target
  tables just to find out nothing needs to happen.
- **MERGE, not append**: the writer always upserts on the record's natural key
  (`device_id + event_timestamp`), so even if the ledger check were bypassed, a re-write of the
  same rows would still converge to the same state rather than duplicating.
- **Retry isolation**: the dependency executor retries only the failed task and its downstream
  dependents — not the whole DAG — which mirrors how orchestrators like Airflow/ADF handle
  partial-pipeline failure in production.

## Stack

Python · PySpark · Delta Lake (`delta-spark`) · pytest

---
*Companion project to [`mining-telemetry-pipeline`](https://github.com/Gourishshiragur/mining-telemetry-pipeline) — extends the same Bronze/Silver/Gold batch model with explicit retry-safety guarantees.*

## Databricks Medallion notebook flow

The original idempotent ingestion notebook remains unchanged. The repository also includes a complete, recruiter-friendly thin-notebook flow backed by reusable modules in `src/pipeline`:

`01_generate_sample_data` → `02_bronze_ingestion` → `03_silver_processing` → `04_gold_aggregation` → `05_reconciliation`

`06_pipeline_orchestrator` runs the processing stages in dependency order. The notebooks demonstrate Databricks orchestration, while correctness-critical transformations remain importable and testable as normal Python modules.

> The `/mnt/...` paths are deployment examples for a mount-based workspace. For Unity Catalog, replace them with `/Volumes/<catalog>/<schema>/<volume>/...`. ADF assets are deployment templates and do not require a paid Azure subscription to review the code.
