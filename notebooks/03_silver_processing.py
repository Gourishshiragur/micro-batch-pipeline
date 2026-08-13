# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Bronze → Silver Delta
# MAGIC Validation, standardization, deduplication and idempotent persistence.
# COMMAND ----------

# MAGIC %run ./00_config
# COMMAND ----------

import sys

sys.path.append("../src")

from pipeline.silver_transform import transform_silver
from pipeline.silver_ingestion import write_silver


# Read only the current micro-batch from persisted Bronze.
bronze = (
    spark.read
    .format("delta")
    .load(bronze_path)
    .filter(f"_batch_id = '{batch_id}'")
)

# Reusable transformation logic.
silver = transform_silver(bronze)

# Reusable replay-safe Silver persistence.
write_silver(
    silver,
    silver_path,
)

print(
    f"SILVER SUCCESS batch={batch_id} rows={silver.count()}"
)