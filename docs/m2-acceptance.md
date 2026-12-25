# M2 — Lakeflow declarative pipelines and Jobs

M1 was accepted by the project owner for managed Unity Catalog storage.
M2 uses a separate schema and landing path; no M1 table or checkpoint is changed.

## What is different?

```text
Lakeflow Job (triggered, max concurrent runs = 1, schedule PAUSED)
  stage_input [1 retry]
       |
  refresh_lakeflow [1 retry]
       | Auto Loader streaming table: bronze (pipeline-managed checkpoint)
       |         |
       | classified [warn expectation + all reasons]
       |     /     \
       | quarantine   silver_events [fail expectation]
       |                   |
       |              silver_current
       |                   |
       |              gold_settlement [fail expectation]
       |
  verify_settlement [independent exact groups, no retry]
```

The input-stage task publishes immutable synthetic fixture files. The Lakeflow
pipeline owns dependency order, table writes and streaming checkpoints. Rejected
records remain visible in quarantine; the classification expectation warns and
records quality metrics without dropping the data. Critical invariants on valid
events and settlement groups fail the update. Gold is reconciled independently
by the final notebook task. The Job only succeeds if all three tasks succeed.

Bronze is incrementally ingested; the correction-aware downstream materialized
views use Lakeflow's refresh planning, which can be incremental or full recompute.
The actual refresh method must be observed in the event log rather than assumed.
See [incremental refresh](https://docs.databricks.com/aws/en/ldp/incremental-refresh).

## 1. Setup (once)

1. Open the existing Databricks Git folder for
   `https://github.com/AshutoshDekatey/financial-data-lakehouse`.
   Pull branch **financial-intelligence-v0.2**.
2. Open **notebooks/02_setup_lakeflow.py** and attach serverless notebook compute.
   Run the first cell. The widgets default to:
   - catalog: `workspace`
   - landing_volume: `/Volumes/workspace/default/fi_landing` (reuse M1 volume)
   - run_id: `demo02`
   - confirmation: `PREVIEW`
3. Run the second cell to preview. Set confirmation to **CREATE_M2** and Run All.
   It creates a dedicated schema `workspace.fi_m2_demo02`, a fresh landing directory,
   a triggered serverless pipeline and a three-task Job using your authenticated
   workspace SDK. No run is started, no credentials are stored, and no schedule
   is enabled. You need permission to CREATE SCHEMA, CREATE TABLE, use the
   managed volume, and create Jobs and pipelines.
4. Look for `M2_SETUP=...` and click/open the printed Job URL. The pipeline and
   Job should be named `FI M2 demo02 - Lakeflow` and `FI M2 demo02 - Workflow`.
   Check the schedule is **Paused**, the pipeline is triggered, and the task
   graph contains the three tasks in order. Keep the same Git branch and run ID.

If setup fails, send the exact error before repeating it. The SDK uses the
current notebook identity; never paste a PAT into notebook code or chat.
The script checks resource names to avoid replacing existing configurations.
Free Edition imposes quotas; use only this small test and wait for capacity if
the quota is reached. A partially created pipeline can be reused when it
matches the intended configuration. Do not create duplicate pipelines.

### Manual fallback (if SDK creation is unavailable)

- In SQL editor: `CREATE SCHEMA IF NOT EXISTS workspace.fi_m2_demo02;`
  (substitute your actual catalog). Use a new, empty target schema.
- In Jobs & Pipelines create an ETL pipeline. Choose serverless, triggered,
  Unity Catalog catalog `workspace`, schema `fi_m2_demo02`, advanced
  expectations if edition is selectable. Add only
  `pipelines/financial_lakeflow.py` from the Git folder as the source.
  In configuration set:
  - `fi.repo_src` = absolute workspace file path to the repo's `src` folder
    (starts with /Workspace/Users/…).
  - `fi.landing_path` =
    `/Volumes/workspace/default/fi_landing/financial_intelligence/m2/demo02/landing`.
- Create a Job with job parameters `stage=initial`, `simulate_failure=false`.
  Task 1: Notebook `02_stage_input`; Task 2: Pipeline just created (no full
  refresh, depends on Task 1); Task 3: Notebook `02_verify_lakeflow` (depends
  on Task 2). For both notebook tasks set catalog, landing_volume and run_id
  to the same values above. Use serverless notebook tasks. Configure one retry
  each for Tasks 1 and 2, zero retries for Task 3, max concurrent runs 1.
  If you add a daily schedule, pause it immediately. Run manually during tests.

## 2. Execute three Job runs

Use the Job's **Run now with parameters** action, not Run all in the setup
notebook. Open the `verify_settlement` task output after each run.

| Run | stage | simulate_failure | New files | Bronze | Quarantine | Silver events | Current transactions | Gold groups |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 1 | initial | false | 3 | 12 | 3 | 6 | 4 | 3 |
| 2 | backfill | false | 1 | 14 | 3 | 8 | 5 | 4 |
| 3 | replay | true | 0 | 14 | 3 | 8 | 5 | 4 |

Initial and backfill must succeed. Expect `M2_ACCEPTANCE=...` with status PASS.

Backfill delivers an older transaction version correction and a newly arriving
historical transaction. Exact final settlements:

| Settlement date | Currency | Count | Minor-unit amount |
|---|---|---:|---:|
| 2025-12-31 | GBP | 1 | 700 |
| 2026-01-01 | USD | 1 | 3500 |
| 2026-01-02 | EUR | 1 | 4500 |
| 2026-01-02 | USD | 1 | 12000 |

Run 3 should stage **zero new files** and refresh the pipeline successfully.
The final notebook runs the real data checks, then deliberately raises an
exception and prints `M2_INTENTIONAL_FAILURE`. This is a simulated downstream
task failure (not a genuine reconciliation discrepancy). Verify the Job is
failed, while the first two tasks succeeded.

## 3. Repair the failed run

Use **Repair run** on run 3, selecting the failed verify task only. Override
the job parameter `simulate_failure=false` and keep `stage=replay`.
If your UI does not offer parameter overrides, use the Jobs API from a Python
notebook with the existing authenticated SDK:

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
run_id = 123456789  # replace with failed JOB RUN ID (not demo02 or job ID)
w.api_client.do("POST", "/api/2.2/jobs/runs/repair", body={
    "run_id": run_id,
    "rerun_tasks": ["verify_settlement"],
    "job_parameters": {"stage": "replay", "simulate_failure": "false"}
})
```

The repaired run should succeed, producing `M2_ACCEPTANCE=...` with status PASS.
The successful tasks must not need to be re-executed. This tests task-level
repair, not automatic retries (which are configured but not forced in this demo).

## 4. Observe data quality and pipeline refresh

Open the pipeline's update graph and inspect the classification Data Quality
metrics and bronze rows processed. In SQL editor, if you are the pipeline owner,
use the pipeline ID from setup:

```sql
SELECT timestamp, event_type, message, details
FROM event_log('replace-with-pipeline-id')
WHERE event_type IN ('flow_progress', 'planning_information')
ORDER BY timestamp DESC
LIMIT 30;
```

Inspect expectation results and the actual refresh type; capture the graph or
event log if possible. The user should report initial/backfill/repaired
acceptance output, the failed gate, and any observed refresh/quality metrics.
Do not claim all materialized views refreshed incrementally without evidence.

## 5. Keep costs controlled

The schedule is paused; keep it paused and do not run continuous compute.
Free Edition capacity is quota-limited. This example keeps the full immutable
history; a full refresh could rebuild it, but is not necessary for M2's tested
late-file backfill and replay. If testing a full refresh later, retain **all**
source files and use the isolated M2 pipeline only.
After testing, retain the small data and Job for M3. If you decide to clean up,
delete only the Job and pipeline created for M2, then review and drop its
dedicated schema/tables and landing directory. Do not remove the M1 volumes.

## References

- [Lakeflow Python pipeline development](https://docs.databricks.com/aws/en/ldp/developer/python-dev)
- [Data quality expectations](https://docs.databricks.com/aws/en/ldp/best-practices)
- [Job pipeline tasks](https://docs.databricks.com/aws/en/jobs/tasks/pipeline)
- [Job repair](https://docs.databricks.com/aws/en/jobs/repair-job-failures)
- [Event log function](https://docs.databricks.com/aws/en/sql/language-manual/functions/event_log)
- [SDK notebook authentication](https://docs.databricks.com/aws/en/dev-tools/sdk-python)
