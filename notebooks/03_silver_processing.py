# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Bronze → Silver Delta
# MAGIC Validation, standardization, deduplication and idempotent MERGE.
# COMMAND ----------
# MAGIC %run ./00_config
# COMMAND ----------
import sys
sys.path.append("../src")
from delta.tables import DeltaTable
from pipeline.silver_transform import transform_silver
bronze=spark.read.format("delta").load(bronze_path).filter(f"_batch_id = '{batch_id}'")
silver=transform_silver(bronze)
if DeltaTable.isDeltaTable(spark,silver_path):
    t=DeltaTable.forPath(spark,silver_path)
    (t.alias("t").merge(silver.alias("s"),"t.event_id=s.event_id")
      .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
else:
    silver.write.format("delta").mode("overwrite").save(silver_path)
print(f"SILVER SUCCESS batch={batch_id} rows={silver.count()}")
