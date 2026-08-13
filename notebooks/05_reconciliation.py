# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Reconciliation and Data Quality
# MAGIC Post-write reconciliation using the shared pipeline framework.
# COMMAND ----------

# MAGIC %run ./00_config
# COMMAND ----------

import sys

sys.path.append("../src")

from pipeline.reconciliation import reconcile_batch


# Read the current batch from Bronze.
source_df = (
    spark.read
    .format("delta")
    .load(bronze_path)
    .filter(f"_batch_id = '{batch_id}'")
)

# Run the same reconciliation implementation used by
# the local end-to-end pipeline.
result = reconcile_batch(
    spark,
    config,
    source_df,
    batch_id,
)

if not result.passed:
    raise RuntimeError(
        f"Reconciliation failed for batch {batch_id}: "
        f"source_rows={result.source_row_count}, "
        f"target_rows={result.target_row_count}, "
        f"row_count_match={result.row_count_match}, "
        f"checksum_match={result.checksum_match}"
    )

print(
    {
        "batch_id": result.batch_id,
        "source_rows": result.source_row_count,
        "target_rows": result.target_row_count,
        "row_count_match": result.row_count_match,
        "checksum_match": result.checksum_match,
        "status": "PASSED",
    }
)