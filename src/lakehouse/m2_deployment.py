"""Pure REST payload builders for the M2 serverless pipeline and job."""
from .milestone2 import identifier, landing_path, target_schema


def names(run_id):
    run_id = identifier(run_id)
    return (f"FI M2 {run_id} - Lakeflow", f"FI M2 {run_id} - Workflow")


def pipeline_spec(repo, catalog, volume, run_id):
    catalog = identifier(catalog)
    pipeline_name, _ = names(run_id)
    root = repo.rstrip("/")
    return {
        "name": pipeline_name,
        "catalog": catalog,
        "schema": target_schema(run_id),
        "serverless": True,
        "continuous": False,
        "development": False,
        "edition": "ADVANCED",
        "channel": "CURRENT",
        "root_path": root,
        "libraries": [{"file": {"path": f"{root}/pipelines/financial_lakeflow.py"}}],
        "configuration": {"fi.landing_path": landing_path(volume, run_id),
                          "fi.repo_src": f"{root}/src"},
    }


def job_spec(pipeline_id, seed_notebook, verify_notebook, catalog, volume, run_id):
    _, job_name = names(run_id)
    static = {"catalog": identifier(catalog), "run_id": identifier(run_id), "landing_volume": volume}
    # Static target identity is bound to the pipeline. Only stage/failure flag are run parameters.
    return {
        "name": job_name,
        "max_concurrent_runs": 1,
        "schedule": {"quartz_cron_expression": "0 0 8 * * ?", "timezone_id": "UTC",
                     "pause_status": "PAUSED"},
        "parameters": [{"name": "stage", "default": "initial"},
                       {"name": "simulate_failure", "default": "false"}],
        "tasks": [
            {"task_key": "stage_input", "notebook_task": {"notebook_path": seed_notebook,
                "source": "WORKSPACE", "base_parameters": static},
             "max_retries": 1, "min_retry_interval_millis": 30000, "timeout_seconds": 900},
            {"task_key": "refresh_lakeflow", "depends_on": [{"task_key": "stage_input"}],
             "pipeline_task": {"pipeline_id": pipeline_id, "full_refresh": False},
             "max_retries": 1, "min_retry_interval_millis": 30000, "timeout_seconds": 1800},
            {"task_key": "verify_settlement", "depends_on": [{"task_key": "refresh_lakeflow"}],
             "notebook_task": {"notebook_path": verify_notebook, "source": "WORKSPACE",
                               "base_parameters": static},
             "max_retries": 0, "timeout_seconds": 900},
        ],
    }
