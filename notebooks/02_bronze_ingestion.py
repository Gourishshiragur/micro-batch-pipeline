# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Landing → Bronze Delta
# MAGIC Raw append with batch, source and ingestion lineage.
# COMMAND ----------
# MAGIC %run ./00_config
# COMMAND ----------
import sys
sys.path.append("../src")
from pipeline.bronze_ingestion import prepare_bronze, write_bronze
source=f"{landing_path}/batch_{batch_id}*.json"
raw=spark.read.json(source)
bronze=prepare_bronze(raw,batch_id,source)
write_bronze(bronze,bronze_path)
print(f"BRONZE SUCCESS batch={batch_id} rows={bronze.count()}")
