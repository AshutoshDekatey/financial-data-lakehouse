# Databricks Financial Intelligence Platform

Independent engineering portfolio project built on the
[verified v0.1 Financial Data Lakehouse](docs/versions/v0.1-readme.md).
Uses deterministic synthetic financial transactions, never real customer data.

**Current delivery: M2 — Lakeflow declarative pipeline and Jobs implemented; 8 local tests passed; Databricks acceptance pending.**
M1 accepted by the project owner on managed Unity Catalog storage.
This branch is a work in progress; later architecture is planned, not implemented.

## Architecture and milestone gates

| Milestone | Engineering outcome | Status |
|---|---|---|
| M1 | Governed ingestion and reconciliation: Unity Catalog volumes, Auto Loader, PySpark, managed Delta tables, Spark SQL, quarantine and checkpoint replay | Owner verified (managed storage); external S3 open |
| M2 | Lakeflow declarative pipelines and Jobs: dependencies, quality checks, retries, job schedules, incremental processing and backfill | Implemented; local tests passed; Databricks acceptance pending |
| M3 | Financial feature engineering, time-aware train/test splits, XGBoost baseline, MLflow experiments, registry/versioning and model serving | Planned |
| M4 | Grounded AI financial investigation and explanation, evidence retrieval, structured responses and evaluation | Planned |
| M5 | Declarative Automation Bundles, deployment configuration, identity/permissions, end-to-end test, resource cleanup | Planned |

M1 design:

```text
AWS S3 (external volume) OR managed UC volume (fallback)
     |
     | immutable JSONL files
     v
Auto Loader (availableNow) ---- persistent checkpoint volume
     |
     v
Unity Catalog managed Bronze Delta (raw JSON + source file)
     |
     +--> Quarantine (raw input + rejection reasons)
     |
     v
Silver events (semantic dedup) --> Silver current (latest transaction version)
     |
     v
Gold settlement (date + account + currency)
     |
     v
Independent reconciliation against Silver
```

The fallback verifies Databricks/Unity Catalog functionality but **not external
AWS S3 connectivity**. External AWS S3 is deliberately not provisioned here.
No real financial/PII data, production deployment or benchmark is claimed.
See [M1 evidence](docs/m1-evidence.md) for the owner-reported result.

## Run M2

Follow [M2 acceptance guide](docs/m2-acceptance.md). The setup notebook creates
a triggered serverless pipeline and a three-task Lakeflow Job using your
workspace identity. Schedule is paused; test initial, backfill, replay and
failed-task repair. M2 is separate from M1 storage and tables.

## Run M1

Follow [M1 acceptance guide](docs/m1-acceptance.md) in a Databricks Git folder.
Each stage must pass separately. The next milestone starts only after the project
owner runs M1, provides actual output, and verifies deliberate break/recovery.

### Local regression

Python 3.10+, Java 17+, Maven Central and PyPI. Do not install these local Spark
versions in Databricks, which already includes a compatible runtime.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e '.[test]'
python -m pytest -q
```

For environments where Java cannot resolve Maven via the inherited proxy:

```bash
python scripts/fetch_jars.py
export LAKEHOUSE_JARS="$PWD/.cache/jars/delta-spark_2.13-4.0.0.jar,$PWD/.cache/jars/delta-storage-4.0.0.jar"
python -m pytest -q
```

M1 local execution on 2026-12-25: `5 passed in 176.79s` (Python 3.12, Java 21,
Spark 4.0.1 / Delta 4.0.0). See [M1 evidence](docs/m1-evidence.md).

M2 local execution: `8 passed in 194.72s`. See [M2 execution evidence](docs/m2-evidence.md).
Local tests use Spark's text streaming source, Delta managed tables and
checkpoints, plus M2 DataFrame transformations. They do **not** emulate
Databricks Auto Loader, Unity Catalog, Lakeflow, Jobs or S3.

## Documentation

- [M2 setup, job tests and repair](docs/m2-acceptance.md)
- [M2 execution evidence](docs/m2-evidence.md)
- [M1 setup, acceptance and cleanup](docs/m1-acceptance.md)
- [v0.1 evidence](docs/evidence.md) (historical baseline, not M1 evidence)
- [v0.1 architecture](docs/architecture.md)
- [v0.1 version notes](docs/versions/v0.1.md)
