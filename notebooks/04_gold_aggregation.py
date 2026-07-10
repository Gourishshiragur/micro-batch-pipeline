# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Silver → Gold Metrics
# COMMAND ----------
# MAGIC %run ./00_config
# COMMAND ----------
import sys
sys.path.append("../src")
from pipeline.gold_aggregation import build_device_metrics
silver=spark.read.format("delta").load(silver_path)
gold=build_device_metrics(silver)
gold.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(gold_path)
print(f"GOLD SUCCESS devices={gold.count()}")
