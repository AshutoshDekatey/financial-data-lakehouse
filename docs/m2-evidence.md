# M2 verification

## Local execution — 2026-12-25

Command: `python -m pytest -q` with the existing verified Delta JARs, Python
3.12, Java 21, PySpark 4.0.1 and Delta Spark 4.0.0.

```text
........                                                                 [100%]
8 passed in 194.72s (0:03:14)
```

Coverage includes the five prior M1/v0.1 tests plus three M2 tests:
immutable file staging and stage order, deployment payload safety/paused
schedule/task dependencies, and correct local Spark transformation results for
initial, late historical backfill and replay, including currency-level
reconciliation and detection of Gold corruption.

Additional offline SDK check: `PipelineSpec.from_dict(...).as_dict()` and
`JobSettings.from_dict(...).as_dict()` both round-tripped the generated API
payloads without losing fields. This checks model shape, not remote acceptance.

## Databricks verification — owner accepted

No programmatic workspace deployment or remote Lakeflow update has been
performed by the assistant. Local tests execute DataFrame logic; they do not
execute Databricks-specific decorators, Auto Loader, Lakeflow orchestration,
expectation metrics, automatic retries, repair runs or serverless compute.
See [M2 acceptance](m2-acceptance.md) for the owner-run verification.


### Owner-reported acceptance — 2026-12-26

The owner supplied the actual M2_SETUP output confirming creation of a pipeline
and a Job, catalog `workspace`, isolated schema `fi_m2_demo02`, landing path
`/Volumes/workspace/default/fi_landing/financial_intelligence/m2/demo02/landing`
and schedule `PAUSED`. Private workspace hostname and resource IDs are omitted
from this public portfolio repository.

The owner confirmed execution of all three Job runs (initial, backfill, replay)
with the requested parameters and successful repair of the replay run, then
explicitly requested proceeding to M3. Individual M2_ACCEPTANCE outputs,
per-task logs, and materialized-view refresh planning metrics were not supplied.
This records owner-reported acceptance, not independent workspace observation.
Automatic retries and scheduled execution were configured but not demonstrated.
External AWS S3 remains unverified.
