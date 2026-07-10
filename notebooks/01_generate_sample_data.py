# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Generate a small demonstration micro-batch
# COMMAND ----------
import json, random
from datetime import datetime, timezone
dbutils.widgets.text("batch_id","demo_001")
batch_id=dbutils.widgets.get("batch_id")
rows=[{"event_id":f"{batch_id}_{i}","device_id":f"device_{i%10}",
       "event_timestamp":datetime.now(timezone.utc).isoformat(),
       "temperature":round(random.uniform(20,90),2)} for i in range(1000)]
path=f"/dbfs/mnt/landing/telemetry/batch_{batch_id}.json"
with open(path,"w") as f:
    for r in rows: f.write(json.dumps(r)+"\n")
print(f"Wrote {len(rows)} rows to {path}")
