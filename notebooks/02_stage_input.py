# Databricks notebook source
# MAGIC %md
# MAGIC # M2 job task 1 — stage immutable input
# MAGIC The job passes stage: initial, backfill, replay. Safe to retry.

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

from lakehouse.milestone2 import landing_path, payloads, planned_files

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("landing_volume", "/Volumes/workspace/default/fi_landing")
dbutils.widgets.text("run_id", "demo02")
dbutils.widgets.text("stage", "initial")
dbutils.widgets.text("simulate_failure", "false")

# COMMAND ----------
stage = dbutils.widgets.get("stage")
landing = landing_path(dbutils.widgets.get("landing_volume"), dbutils.widgets.get("run_id"))
dbutils.fs.mkdirs(landing)
existing = {item.name for item in dbutils.fs.ls(landing)}
data = payloads()
new = planned_files(stage, existing)
for name in existing:
    assert dbutils.fs.head(f"{landing}/{name}", 65536) == data[name], f"Immutable file changed: {name}"
for name in new:
    assert dbutils.fs.put(f"{landing}/{name}", data[name], False), f"Cannot write {name}"
print("M2_STAGED=" + json.dumps({"stage": stage, "new_files": new, "total_files": len(existing) + len(new)}))
