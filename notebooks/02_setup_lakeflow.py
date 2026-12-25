# Databricks notebook source
# MAGIC %md
# MAGIC # M2 — Create the triggered Lakeflow pipeline and Job
# MAGIC Uses your existing Free Edition workspace and M1 landing volume. No credentials
# MAGIC in code. Creates new, isolated objects, with a **paused schedule**. No run starts.
# MAGIC Set confirmation to CREATE_M2 only after reviewing the printed target.

# COMMAND ----------
import json
import sys
from pathlib import Path

for candidate in (Path.cwd(), *Path.cwd().parents):
    if (candidate / "src/lakehouse/m2_deployment.py").exists():
        repo = candidate
        sys.path.insert(0, str(repo / "src"))
        break
else:
    raise RuntimeError("Open from the Git folder on financial-intelligence-v0.2.")

from lakehouse.milestone2 import identifier, target_schema, landing_path
from lakehouse.m2_deployment import names, pipeline_spec, job_spec

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("landing_volume", "/Volumes/workspace/default/fi_landing")
dbutils.widgets.text("run_id", "demo02")
dbutils.widgets.text("confirmation", "PREVIEW")

# COMMAND ----------
catalog = identifier(dbutils.widgets.get("catalog"))
volume = dbutils.widgets.get("landing_volume")
run_id = identifier(dbutils.widgets.get("run_id"))
schema = target_schema(run_id)
landing = landing_path(volume, run_id)
pipeline_name, job_name = names(run_id)
root = str(repo)
assert root.startswith("/Workspace/"), f"Expected a workspace Git folder, got {root}"
spec = pipeline_spec(root, catalog, volume, run_id)
print(json.dumps(spec, indent=2))
print(f"Job: {job_name}; schedule PAUSED; target schema: {catalog}.{schema}")
assert dbutils.widgets.get("confirmation") == "CREATE_M2", "Preview only. Set confirmation=CREATE_M2 and rerun to create."

# COMMAND ----------
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
w = WorkspaceClient()

def notebook_path(filename):
    # Workspace API paths for source notebooks can omit their .py extension.
    stem = str(repo / "notebooks" / filename)
    candidates = [stem.removeprefix("/Workspace"), stem]
    for candidate in candidates:
        for path in (candidate.removesuffix(".py"), candidate):
            try:
                info = w.workspace.get_status(path)
                if getattr(info.object_type, "value", "") == "NOTEBOOK":
                    return info.path or path
            except NotFound:
                continue
    raise RuntimeError(f"Cannot resolve source notebook {filename}. Check the Git folder.")

seed = notebook_path("02_stage_input.py")
verify = notebook_path("02_verify_lakeflow.py")
# No automatic overwrite of existing resources. A partially completed setup may
# reuse its own matching pipeline, but never adopt a differently configured one.
matching = [p for p in w.pipelines.list_pipelines() if p.name == pipeline_name]
jobs = [j for j in w.jobs.list(name=job_name) if j.settings and j.settings.name == job_name]
assert len(matching) <= 1 and len(jobs) <= 1, "Ambiguous resource names; use a fresh run_id."
assert not jobs or matching, "Job exists without matching pipeline; use a fresh run_id."
if matching:
    pipeline_id = matching[0].pipeline_id
    current = w.pipelines.get(pipeline_id).spec.as_dict()
    for key in ("catalog", "schema", "serverless", "continuous", "libraries"):
        assert current.get(key) == spec[key], f"Existing pipeline differs: {key}; use a fresh run_id."
    for key, val in spec["configuration"].items():
        assert current.get("configuration", {}).get(key) == val, f"Existing pipeline differs: {key}"
else:
    # Fail if someone already has unrelated tables in this target schema.
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    assert not spark.sql(f"SHOW TABLES IN {catalog}.{schema}").filter("NOT isTemporary").take(1), "Target schema is not empty."
    dbutils.fs.mkdirs(landing)
    assert not dbutils.fs.ls(landing), "Landing path is not empty; choose a fresh run_id."
    response = w.api_client.do("POST", "/api/2.0/pipelines", body=spec)
    pipeline_id = response["pipeline_id"]
    print("Created pipeline:", pipeline_id)

# COMMAND ----------
desired_job = job_spec(pipeline_id, seed, verify, catalog, volume, run_id)
if jobs:
    # Do not reset an existing job or its schedule; operator reviews settings in UI.
    job_id = jobs[0].job_id
    actual = w.jobs.get(job_id).settings.as_dict()
    tasks = {task["task_key"]: task for task in actual["tasks"]}
    assert set(tasks) == {"stage_input", "refresh_lakeflow", "verify_settlement"}
    for task in desired_job["tasks"]:
        key = task["task_key"]
        for field in ("notebook_task", "pipeline_task", "depends_on"):
            if field in task:
                # API may include additional default fields.
                for k, v in (task[field].items() if isinstance(task[field], dict) else []):
                    assert tasks[key][field][k] == v, f"Existing job differs: {key}.{field}.{k}"
                if field == "depends_on":
                    assert tasks[key][field] == task[field]
    assert actual.get("schedule", {}).get("pause_status") == "PAUSED", "Pause existing schedule first."
    print("Reusing matching job; review settings:", job_id)
else:
    job_id = w.api_client.do("POST", "/api/2.2/jobs/create", body=desired_job)["job_id"]

host = w.config.host.rstrip("/")
print("M2_SETUP=" + json.dumps({"pipeline_id": pipeline_id, "job_id": job_id,
                                "catalog": catalog, "schema": schema, "landing": landing,
                                "schedule": "PAUSED"}))
print(f"Pipeline: {host}/pipelines/{pipeline_id}")
print(f"Job: {host}/jobs/{job_id}")
print("No run started. Open the job and Run now with parameters.")
