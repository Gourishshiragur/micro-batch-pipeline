# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Silver → Gold Metrics
# MAGIC Build cumulative business metrics from the persisted Silver state.
# COMMAND ----------

# MAGIC %run ./00_config
# COMMAND ----------

import sys

sys.path.append("../src")

from pipeline.gold_ingestion import write_gold


# Gold is derived from the authoritative persisted Silver state.
silver = (
    spark.read
    .format("delta")
    .load(silver_path)
)

gold = write_gold(
    silver,
    gold_path,
)

print(
    f"GOLD SUCCESS devices={gold.count()}"
)