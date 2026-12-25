# Databricks notebook source
# MAGIC %md
# MAGIC # M1 — Governed ingestion and reconciliation
# MAGIC Run each stage separately: batch1, batch2, batch3, replay.
# MAGIC Use a new run_id for a fresh test. Do not delete or overwrite input files.

# COMMAND ----------
import json
import sys
from pathlib import Path

# Databricks Git folder: resolve repository relative to notebook or working directory.
for candidate in (Path.cwd(), *Path.cwd().parents):
    if (candidate / "src" / "lakehouse" / "governed.py").exists():
        sys.path.insert(0, str(candidate / "src"))
        break
else:
    raise RuntimeError("Open this notebook from the project Git folder (not an isolated import).")

from lakehouse.governed import GovernedPipeline, locations
from lakehouse.milestone1 import FILE_NAMES, stage_files, stage_payloads, verify

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "default")
dbutils.widgets.text("landing_volume", "/Volumes/workspace/default/fi_landing")
dbutils.widgets.text("checkpoint_volume", "/Volumes/workspace/default/fi_checkpoint")
dbutils.widgets.text("run_id", "demo01")
dbutils.widgets.dropdown("stage", "batch1", ["batch1", "batch2", "batch3", "replay"])

# COMMAND ----------
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
landing_volume = dbutils.widgets.get("landing_volume")
checkpoint_volume = dbutils.widgets.get("checkpoint_volume")
run_id = dbutils.widgets.get("run_id")
stage = dbutils.widgets.get("stage")
landing, checkpoint = locations(landing_volume, checkpoint_volume, run_id)
p = GovernedPipeline(spark, catalog, schema, run_id)

# Inspect storage backing before claiming S3 integration.
for volume in dict.fromkeys((landing_volume.rstrip("/"), checkpoint_volume.rstrip("/"))):
    c, s, v = volume.split("/")[2:]
    print(f"Volume metadata: {volume}")
    display(spark.sql(f"DESCRIBE VOLUME {c}.{s}.{v}"))

# COMMAND ----------
dbutils.fs.mkdirs(landing)
dbutils.fs.mkdirs(checkpoint)
existing = {item.name for item in dbutils.fs.ls(landing)}
wanted = set(stage_files(stage))
payloads = stage_payloads()
assert existing <= wanted, f"Unexpected or future input files: {existing - wanted}; use a fresh run_id"
prior = wanted if stage == "replay" else set(stage_files(stage)[:-1])
assert prior <= existing, f"Run prior stages first; missing {prior - existing}"
for filename in existing:
    assert dbutils.fs.head(f"{landing}/{filename}", 65536) == payloads[filename], (
        f"Immutable input changed: {filename}; use a fresh run_id")
# Explicitly reject checkpoint/table mismatch instead of potentially duplicating ingestion.
has_bronze = spark.catalog.tableExists(p.name("bronze"))
has_checkpoint = bool(dbutils.fs.ls(checkpoint))
assert has_bronze == has_checkpoint, (
    "Checkpoint and Bronze must exist together. Do not reset either independently; use a fresh run_id.")
for filename in FILE_NAMES:
    if filename in wanted - existing:
        assert dbutils.fs.put(f"{landing}/{filename}", payloads[filename], False)

# COMMAND ----------
p.ingest_files(landing, checkpoint)
result = verify(p, stage)
print("M1_ACCEPTANCE=" + json.dumps(result, sort_keys=True))
display(p.table("gold_settlement").orderBy("settlement_date", "currency", "account_id"))
display(p.table("quarantine").select("source_file", "raw_json", "reasons"))
