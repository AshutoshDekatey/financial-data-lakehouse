# Databricks notebook source
# MAGIC %md
# MAGIC # M2 job task 3 — independent financial acceptance gate
# MAGIC A failed assertion fails this Job task. Use simulate_failure=true for the repair exercise.

# COMMAND ----------
import json
import sys
from pathlib import Path

for candidate in (Path.cwd(), *Path.cwd().parents):
    if (candidate / "src/lakehouse/milestone2.py").exists():
        sys.path.insert(0, str(candidate / "src"))
        break
else:
    raise RuntimeError("Open from the project Git folder.")

from lakehouse.milestone2 import identifier, target_schema, verify

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("landing_volume", "/Volumes/workspace/default/fi_landing")
dbutils.widgets.text("run_id", "demo02")
dbutils.widgets.text("stage", "initial")
dbutils.widgets.text("simulate_failure", "false")

# COMMAND ----------
catalog = identifier(dbutils.widgets.get("catalog"))
schema = target_schema(dbutils.widgets.get("run_id"))
stage = dbutils.widgets.get("stage")
simulate_failure = dbutils.widgets.get("simulate_failure").lower()
assert simulate_failure in ("true", "false")
def table(name):
    return spark.table(f"{catalog}.{schema}.{name}")

result = verify(table, stage)
display(table("gold_settlement").orderBy("settlement_date", "currency"))
display(table("quarantine").select("source_file", "raw_json", "reasons"))
# Simulated operator gate error, not a fabricated real financial discrepancy.
if simulate_failure == "true":
    print("M2_INTENTIONAL_FAILURE: data checks passed; deliberately failing the downstream gate.")
    raise RuntimeError("Intentional M2 repair exercise. Repair verify_settlement with simulate_failure=false.")
print("M2_ACCEPTANCE=" + json.dumps(result, sort_keys=True))
