# Micro-Batch Processing Pipeline

An idempotent micro-batch data processing framework built with **PySpark, Delta Lake, Azure Databricks notebook patterns, and Azure Data Factory deployment artifacts**.

The project is designed to prevent duplicate writes across retries, reruns, and replayed batches while providing dependency-ordered execution, Delta Lake upserts, batch tracking, reconciliation, audit logging, and a Bronze–Silver–Gold medallion processing flow.

The core Spark and Delta Lake processing framework has been validated locally using **WSL, PySpark, Delta Lake, and pytest**. The repository also includes **Databricks source-format notebooks** and **ADF deployment templates** representing the target Azure orchestration architecture.

---

## Problem Statement

Micro-batch pipelines may be retriggered because of:

- transient network failures
- compute interruptions
- orchestrator retries
- partial pipeline failures
- delayed or replayed source batches
- manual reprocessing

A naive append-based implementation can create duplicate records when the same batch is processed again.

This project addresses that problem using two complementary idempotency controls:

1. **Batch-level idempotency**  
   A Delta batch-tracker table records successfully committed `batch_id` values. A previously committed batch is skipped before another write is attempted.

2. **Row-level idempotency**  
   Incoming rows are deduplicated and written through a Delta Lake `MERGE` using the configured natural key. This provides a correctness safeguard if equivalent records are received again.

---

## Target Azure Architecture

```text
┌──────────────────────────────┐
│      Micro-Batch Source      │
│  JSON telemetry/event files  │
└──────────────┬───────────────┘
               │
               │ New batch file
               ▼
┌──────────────────────────────┐
│       ADLS Gen2 Landing      │
│       Raw landing zone       │
└──────────────┬───────────────┘
               │
               │ Blob-created event
               ▼
┌──────────────────────────────┐
│   ADF Storage Event Trigger  │
│ Detects a newly landed file  │
│ and starts the ADF pipeline  │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│      Azure Data Factory      │
│  Micro-Batch Orchestration   │
│ Parameters • Retry policy    │
│ Failure-path handling        │
└──────────────┬───────────────┘
               │
               │ Invokes Databricks
               │ and passes batch context
               ▼
┌──────────────────────────────┐
│    Databricks Orchestrator   │
│ 06_pipeline_orchestrator.py  │
│ Executes processing stages   │
│     in dependency order      │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│         Bronze Layer         │
│      Raw Delta ingestion     │
│ batch_id • source metadata   │
│ ingestion timestamp          │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│         Silver Layer         │
│ Validation • Cleaning        │
│ Schema handling              │
│ Natural-key deduplication    │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│      Batch Tracker Table     │
│   Delta idempotency ledger   │
│ Checks whether the batch_id  │
│ was previously committed     │
└──────────┬───────────┬───────┘
           │           │
           │           │ New batch
           │           ▼
           │  ┌──────────────────────┐
           │  │  Idempotent Writer   │
           │  │ Source deduplication │
           │  │ Delta MERGE using    │
           │  │ the natural key      │
           │  └──────────┬───────────┘
           │             │
Previously committed     │
           │             ▼
           │  ┌──────────────────────┐
           │  │      Gold Layer      │
           │  │ Business metrics and │
           │  │ KPI aggregations     │
           │  └──────────┬───────────┘
           │             │
           ▼             ▼
┌──────────────────┐  ┌──────────────────────┐
│ Skip Reprocessing│  │    Reconciliation    │
│ Status:          │  │ Source/target checks │
│ SKIPPED_DUPLICATE│  │ Audit status         │
└────────┬─────────┘  │ Processing metrics   │
         │            └──────────┬───────────┘
         │                       │
         └───────────┬───────────┘
                     │
          ┌──────────┴──────────┐
          │                     │
          ▼                     ▼
┌─────────────────┐   ┌────────────────────┐
│     SUCCESS     │   │       FAILED       │
│ Batch committed│   │ ADF retry/failure  │
│ Audit completed│   │ handling path      │
└─────────────────┘   └────────────────────┘
```

---

## Architecture Overview

The target deployment follows an event-driven micro-batch architecture.

A new JSON batch file lands in the **ADLS Gen2 landing zone**. An **Azure Data Factory storage-event trigger** starts the micro-batch orchestration pipeline. ADF invokes the parameterized **Azure Databricks orchestrator notebook** and passes the required batch context.

The Databricks orchestrator executes the processing notebooks in dependency order:

```text
02_bronze_ingestion
        ↓
03_silver_processing
        ↓
04_gold_aggregation
        ↓
05_reconciliation
```

The processing design includes:

- raw Bronze ingestion
- validation and transformation
- source-level deduplication
- Delta Lake `MERGE`-based upserts
- batch-level replay protection
- Gold KPI aggregation
- reconciliation and audit tracking

A Delta batch-tracker table provides batch-level idempotency. Previously committed batch IDs are skipped with the status:

```text
SKIPPED_DUPLICATE
```

This prevents duplicate processing during retries, reruns, or replay scenarios.

---

## Local Processing and Validation Architecture

The locally executable Spark framework uses a dependency-aware processing flow:

```text
┌──────────────────────────────┐
│        Source Landing        │
│       Raw batch files        │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│     Dependency Executor      │
│ DAG-ordered task execution   │
│ Retry handling and backoff   │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│      Batch Tracker Table     │
│    Delta idempotency ledger  │
│ Has batch_id already been    │
│ committed?                   │
└──────────┬───────────┬───────┘
           │           │
           │           │ New batch
           │           ▼
           │  ┌──────────────────────┐
           │  │  Idempotent Writer   │
           │  │ Source deduplication │
           │  │ Delta MERGE upsert   │
           │  └──────────┬───────────┘
           │             │
           ▼             ▼
┌──────────────────┐  ┌──────────────────────┐
│ Skip Duplicate   │  │    Reconciliation    │
│ No duplicate     │  │ Source/target checks │
│ write performed  │  │ Audit logging        │
└──────────────────┘  └──────────────────────┘
```

The local execution framework validates the correctness-critical processing logic independently of paid cloud infrastructure.

---

## Core Components

| Module | Responsibility |
|---|---|
| `src/pipeline/idempotent_writer.py` | Applies source deduplication, checks the Delta batch ledger, performs natural-key Delta `MERGE` upserts, and records committed batches |
| `src/pipeline/dependency_executor.py` | Executes dependency-ordered tasks and retries failed tasks without unnecessarily rerunning successful upstream tasks |
| `src/pipeline/reconciliation.py` | Performs post-write reconciliation and records validation results |
| `src/pipeline/audit_logger.py` | Records batch-level audit information |
| `src/pipeline/logger.py` | Produces structured operational logs containing batch IDs, status values, and execution context |
| `src/pipeline/bronze_ingestion.py` | Contains reusable Bronze ingestion logic |
| `src/pipeline/silver_transform.py` | Contains reusable Silver transformation logic |
| `src/pipeline/gold_aggregation.py` | Contains reusable Gold aggregation logic |
| `src/data_generator/generate_sample_data.py` | Generates synthetic micro-batch data, including replay scenarios |
| `src/jobs/run_micro_batch.py` | Provides a standalone local Spark driver for end-to-end processing validation |

---

## Databricks Medallion Notebook Flow

The repository includes Databricks source-format notebooks:

```text
notebooks/
├── 00_config.py
├── 01_generate_sample_data.py
├── 01_micro_batch_ingest.py
├── 02_bronze_ingestion.py
├── 03_silver_processing.py
├── 04_gold_aggregation.py
├── 05_reconciliation.py
└── 06_pipeline_orchestrator.py
```

The notebook flow is:

```text
01_generate_sample_data
          ↓
02_bronze_ingestion
          ↓
03_silver_processing
          ↓
04_gold_aggregation
          ↓
05_reconciliation
```

`06_pipeline_orchestrator.py` receives the `batch_id` parameter and executes the processing stages in dependency order.

The notebooks are stored as `.py` files because Databricks supports **source-format notebooks**. Each notebook begins with:

```python
# Databricks notebook source
```

This format provides cleaner Git diffs and easier source control than notebook JSON while remaining importable into Databricks.

The correctness-critical processing logic remains in reusable modules under `src/pipeline`, allowing the same logic to be tested locally with pytest rather than maintaining separate notebook and test implementations.

---

## Azure Data Factory Deployment Artifacts

The repository includes the following ADF deployment templates:

| File | Role |
|---|---|
| `adf/pipeline_micro_batch.json` | Defines the ADF micro-batch pipeline, Databricks notebook invocation, retry policy, parameters, and failure path |
| `adf/trigger_storage_event.json` | Defines the storage-event trigger for newly landed batch files |
| `adf/linked_service_databricks.json` | Defines the ADF-to-Databricks linked-service template |

The intended deployment flow is:

```text
New file in ADLS
        ↓
ADF Storage Event Trigger
        ↓
ADF Micro-Batch Pipeline
        ↓
Databricks Pipeline Orchestrator
        ↓
Bronze → Silver → Gold
        ↓
Reconciliation and Audit
```

The ADF and Databricks files are deployment-ready implementation artifacts. The final ADF-to-Databricks workflow has not been executed in a live Azure environment as part of the local validation described below.

---

## Idempotency Design

### 1. Batch-Level Replay Protection

Every incoming batch contains a unique `batch_id`.

Before processing a write, the pipeline checks the Delta batch-tracker table:

```text
batch_id not committed
        ↓
Process and commit batch
        ↓
Record status = COMMITTED
```

If the same batch is received again:

```text
batch_id already committed
        ↓
Skip write
        ↓
Status = SKIPPED_DUPLICATE
```

This avoids unnecessary target-table scans and prevents duplicate writes during replay.

### 2. Source Deduplication

Rows within the incoming source batch are deduplicated using the configured natural-key columns before the Delta write.

This prevents multiple source rows with the same merge key from creating ambiguous or duplicate processing behavior.

### 3. Delta MERGE Upsert

The writer performs a Delta Lake `MERGE` using the configured natural key:

```text
device_id + event_timestamp
```

Conceptually:

```sql
MERGE INTO target
USING deduplicated_source
ON target.device_id = source.device_id
AND target.event_timestamp = source.event_timestamp

WHEN MATCHED THEN
  UPDATE SET *

WHEN NOT MATCHED THEN
  INSERT *
```

The batch tracker provides the fast batch-level short circuit, while the natural-key `MERGE` provides a row-level correctness safeguard.

---

## Validation Results

The core PySpark and Delta Lake processing framework was validated locally using Spark on WSL.

Validated behavior includes:

- automated unit and integration tests completed successfully
- idempotent batch writes
- replayed batch IDs safely skipped
- `SKIPPED_DUPLICATE` status verified through execution logs
- source deduplication before Delta `MERGE`
- natural-key upsert behavior
- Delta batch-tracker persistence across pipeline reruns
- dependency-ordered task execution
- retry behavior
- reconciliation and audit logging

Example replay result:

```text
batch <batch_id> already committed, skipping
status = SKIPPED_DUPLICATE
```

The local test suite completed successfully:

```text
8 passed
```

---

## Local Development and Testing

WSL provides a Linux-based development environment that is closer to the runtime environment commonly used by Spark and Databricks workloads.

WSL is used only for local development and validation. It is not part of the Azure deployment architecture.

### Create and activate the environment

```bash
python -m venv .venv
source .venv/bin/activate
```

### Install dependencies

```bash
pip install -r requirements.txt
```

### Generate synthetic batch data

```bash
python src/data_generator/generate_sample_data.py \
  --num-batches 20 \
  --duplicate-rate 0.25
```

### Run the automated test suite

```bash
PYTHONPATH=src python -m pytest -v
```

### Run the standalone local micro-batch driver

```bash
PYTHONPATH=src python src/jobs/run_micro_batch.py
```

### Simulate transient task failures

```bash
PYTHONPATH=src python src/jobs/run_micro_batch.py \
  --simulate-failures 2
```

The local driver is intended for fast Spark and Delta Lake validation without requiring a running Databricks cluster.

---

## Project Structure

```text
micro-batch-pipeline/
├── adf/
│   ├── linked_service_databricks.json
│   ├── pipeline_micro_batch.json
│   └── trigger_storage_event.json
│
├── docs/
│   └── architecture.md
│
├── notebooks/
│   ├── 00_config.py
│   ├── 01_generate_sample_data.py
│   ├── 01_micro_batch_ingest.py
│   ├── 02_bronze_ingestion.py
│   ├── 03_silver_processing.py
│   ├── 04_gold_aggregation.py
│   ├── 05_reconciliation.py
│   └── 06_pipeline_orchestrator.py
│
├── src/
│   ├── data_generator/
│   │   └── generate_sample_data.py
│   │
│   ├── jobs/
│   │   └── run_micro_batch.py
│   │
│   └── pipeline/
│       ├── audit_logger.py
│       ├── bronze_ingestion.py
│       ├── config.py
│       ├── dependency_executor.py
│       ├── gold_aggregation.py
│       ├── idempotent_writer.py
│       ├── logger.py
│       ├── reconciliation.py
│       ├── silver_transform.py
│       └── spark_session.py
│
├── tests/
│   ├── test_audit_logger.py
│   ├── test_idempotent_writer.py
│   ├── test_medallion_modules.py
│   └── test_reconciliation.py
│
├── .gitignore
├── pytest.ini
├── requirements.txt
└── README.md
```

---

## Design Decisions

### Why use a batch tracker in addition to Delta MERGE?

A Delta `MERGE` protects row-level correctness, but repeatedly scanning and merging an already committed batch can consume unnecessary compute.

The batch tracker provides a fast batch-level check:

```text
Previously committed batch
        ↓
Skip before MERGE
        ↓
No unnecessary write operation
```

The `MERGE` remains the row-level correctness safeguard.

### Why use MERGE instead of append?

Blind append processing can create duplicate records during retries and replays.

Delta `MERGE` provides deterministic upsert behavior based on the record's natural key.

### Why keep business logic outside notebooks?

The notebooks remain thin orchestration layers, while reusable processing logic lives under `src/pipeline`.

This enables:

- local pytest validation
- reusable transformation modules
- cleaner notebook orchestration
- reduced duplication between local and Databricks implementations
- easier CI/CD integration

### Why use ADF-level retry handling?

ADF provides activity-level retry policies. If a Databricks notebook activity fails, ADF can retry the activity according to the configured policy.

Because a retry may execute the notebook again, the write layer must remain idempotent. The batch tracker and Delta `MERGE` ensure that reruns do not create duplicate writes.

### Why use WSL for local testing?

WSL provides a Linux environment for:

- PySpark execution
- Delta Lake dependency handling
- shell-based automation
- pytest execution
- Git workflows

It also provides an environment closer to the Linux-based runtime commonly used by Databricks compute.

WSL is a development and testing environment only. The target cloud execution environment remains Azure Databricks.

---

## Technology Stack

- Python
- PySpark
- Apache Spark
- Delta Lake
- Azure Databricks source-format notebooks
- Azure Data Factory deployment templates
- ADLS Gen2 architecture
- pytest
- Git and GitHub
- WSL/Linux local development environment

---

## Current Implementation Status

| Capability | Status |
|---|---:|
| PySpark micro-batch framework | ✅ Implemented |
| Delta Lake batch tracker | ✅ Implemented and locally validated |
| Idempotent batch processing | ✅ Implemented and locally validated |
| Source deduplication | ✅ Implemented and tested |
| Natural-key Delta MERGE | ✅ Implemented and tested |
| Replay protection | ✅ Verified |
| Duplicate-batch skipping | ✅ Verified |
| Dependency-ordered execution | ✅ Implemented |
| Retry handling | ✅ Implemented |
| Reconciliation and audit | ✅ Implemented and tested |
| Automated test suite | ✅ 8 tests passed |
| Bronze–Silver–Gold modules | ✅ Implemented |
| Databricks source notebooks | ✅ Implemented |
| Databricks orchestrator notebook | ✅ Implemented |
| ADF deployment artifacts | ✅ Included |
| Live Databricks execution | Not performed |
| Live ADF event-trigger execution | Not performed |
| Production Azure deployment | Not performed |

---

## Related Project

Companion project:

**Mining Telemetry Snapshot Lakehouse Pipeline**

The companion project focuses on enterprise telemetry snapshot ingestion and medallion processing. This project extends similar lakehouse concepts with explicit retry safety, replay protection, idempotent Delta processing, reconciliation, and automated validation.

---

## Summary

This project demonstrates the implementation of a retry-safe and replay-safe micro-batch processing framework using PySpark and Delta Lake.

The core processing behavior has been validated locally, including:

- batch-level idempotency
- source deduplication
- natural-key Delta `MERGE`
- repeated-batch skipping
- dependency-aware execution
- reconciliation
- audit logging
- automated testing

The repository also provides Azure Data Factory deployment templates and Databricks source-format notebooks for the target Azure medallion architecture.
