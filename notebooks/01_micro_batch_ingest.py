# Databricks notebook source
# MAGIC %md
# MAGIC # Micro-Batch Ingestion — Bronze Landing → Idempotent Delta Merge
# MAGIC
# MAGIC Triggered by **Azure Data Factory** (see `adf/pipeline_micro_batch.json`) via a Notebook
# MAGIC Activity, one run per landing-zone batch drop. Safe to re-run: ADF's built-in activity
# MAGIC retry (configured in the pipeline JSON) can re-trigger this notebook for the same batch
# MAGIC without producing duplicate rows — the batch tracker ledger check in `idempotent_writer`
# MAGIC short-circuits any batch_id already committed.
# MAGIC
# MAGIC This notebook is intentionally thin: all correctness-critical logic lives in
# MAGIC `src/pipeline/*.py`, imported here via **Databricks Repos**, so the exact same code is
# MAGIC covered by the pytest suite in `tests/` (run in CI before merge) and executed here in
# MAGIC production. No logic is duplicated between "the tested version" and "the deployed version."

# COMMAND ----------

# MAGIC %pip install delta-spark==3.2.0

# COMMAND ----------

dbutils.widgets.text("batch_id", "", "Batch ID")
dbutils.widgets.text(
    "landing_path",
    "/Volumes/main/default/my_volume/landing",
    "Landing Path"
)

dbutils.widgets.text(
    "target_table_path",
    "/Volumes/main/default/my_volume/silver",
    "Silver Path"
)

dbutils.widgets.text(
    "tracker_table_path",
    "/Volumes/main/default/my_volume/control",
    "Tracker Path"
)

batch_id = dbutils.widgets.get("batch_id")
landing_path = dbutils.widgets.get("landing_path")
target_table_path = dbutils.widgets.get("target_table_path")
tracker_table_path = dbutils.widgets.get("tracker_table_path")

assert batch_id, "batch_id widget is required — ADF passes this as a pipeline parameter per run"

# COMMAND ----------

# MAGIC %md
# MAGIC Import the tested pipeline modules. In Databricks Repos, the repo root is on `sys.path`
# MAGIC automatically, so this matches exactly how `tests/test_idempotent_writer.py` imports them.

# COMMAND ----------

import sys
sys.path.append("../src")  # no-op when run via Databricks Repos (already on path); kept for portability

from pipeline.config import PipelineConfig
from pipeline.idempotent_writer import IdempotentWriter
from pipeline.reconciliation import reconcile_batch

# COMMAND ----------

# MAGIC %md ## Configure paths for this environment (ADLS mount points / Unity Catalog volumes)

# COMMAND ----------

from pathlib import Path

config = PipelineConfig(base_path=Path("/dbfs" + landing_path).parent)
config.landing_path = Path("/dbfs" + landing_path)
config.target_table_path = Path("/dbfs" + target_table_path)
config.batch_tracker_path = Path("/dbfs" + tracker_table_path)

# COMMAND ----------

# MAGIC %md ## Read this batch's files from the landing zone

# COMMAND ----------

source1 = f"{landing_path}/{batch_id}"
source2 = f"{landing_path}/batch_{batch_id}"

try:
    batch_df = spark.read.json(source1)
except Exception:
    batch_df = spark.read.json(source2)
row_count = batch_df.count()
print(f"batch_id={batch_id} landed_rows={row_count}")

if row_count == 0:
    dbutils.notebook.exit(f"SKIPPED: no rows found for batch_id={batch_id}")

# COMMAND ----------

# MAGIC %md ## Idempotent write (ledger check + Delta MERGE)

# COMMAND ----------

writer = IdempotentWriter(spark, config)
result = writer.write_batch(batch_df, batch_id)
print(result)

# COMMAND ----------

# MAGIC %md ## Reconciliation — fails the notebook (and therefore the ADF activity) on mismatch,
# MAGIC which is what allows ADF's failure path / alerting to trigger correctly.

# COMMAND ----------

if not result.skipped:
    recon = reconcile_batch(spark, config, batch_df, batch_id)
    if not recon.passed:
        raise RuntimeError(f"Reconciliation FAILED for batch {batch_id}: {recon}")
    print(f"Reconciliation passed: {recon}")

# COMMAND ----------

dbutils.notebook.exit(
    f"SUCCESS: batch_id={batch_id} skipped={result.skipped} rows_merged={result.rows_merged}"
)
