# M1 acceptance — governed file ingestion and settlement reconciliation

## Prerequisites

An existing Unity Catalog-enabled Databricks workspace, a compatible compute
environment (Free Edition: serverless; paid/classic: compatible DBR with Unity Catalog), catalog/schema, and two writable UC volumes.
The notebook does not provision cloud infrastructure, compute or volumes.

Permissions: USE CATALOG, USE SCHEMA, CREATE TABLE on the target schema,
READ VOLUME and WRITE VOLUME on landing/checkpoint volumes. Use a dedicated
schema or prefix for this demo. Use a compute option that supports Auto Loader,
Python notebooks and Unity Catalog. Do not install local PySpark/Delta packages.

### Choose storage

- **AWS-backed route:** If you already have authorized AWS storage configured
  through a UC storage credential and external location, use a writable **external
  volume backed by an S3 prefix** for landing. An existing managed volume is
  sufficient for the checkpoint. Capture `DESCRIBE VOLUME` showing the external
  type and S3 storage location (redact private bucket/account names if necessary).
- **Managed route:** If using Free Edition or no external AWS storage credentials
  are configured, create/use managed UC volumes. This verifies the notebook,
  but S3 integration remains open.
- Do not create S3 buckets, IAM roles, storage credentials, external locations or
  paid compute purely for this test without checking availability and costs.

If allowed, create two **managed** volumes in your existing catalog/schema using
SQL (replace `workspace.default` with your actual names):

```sql
CREATE VOLUME IF NOT EXISTS workspace.default.fi_landing;
CREATE VOLUME IF NOT EXISTS workspace.default.fi_checkpoint;
```

An external volume is a separate configuration; do not replace an existing
volume or reuse a prefix already managed by another workload.

## Execute

1. In Workspace, open the existing Git folder for
   `https://github.com/AshutoshDekatey/financial-data-lakehouse` (or create a
   Git folder with that URL). Pull/fetch if necessary and select branch
   `financial-intelligence-v0.2`. Open
   `notebooks/01_governed_ingestion.py` as a Databricks notebook.
2. Attach serverless compute in Free Edition (or compatible classic compute). Run the first Python cell to initialize
   widgets. Enter your catalog, schema, landing volume and checkpoint volume
   (full `/Volumes/catalog/schema/volume` paths). Use a unique simple identifier
   `demo01` as the run ID, or a fresh one if this was previously used.
3. Set `stage=batch1`; run the notebook. Confirm the line
   `M1_ACCEPTANCE=...` contains `"status": "PASS"`. Inspect Gold and quarantine.
4. Change only stage to `batch2` and run again. Then `batch3`, then `replay`.
   Keep all locations and run ID identical. Never edit existing landing files.
5. Copy the four acceptance lines and the volume description/storage type.
   If any step fails, send the exact error and stop; don't skip stages.

| Stage | Bronze raw lines | Quarantine | Silver events | Silver current | Gold groups | Expected settled minor-unit amounts |
|---|---:|---:|---:|---:|---:|---|
| batch1 | 5 | 2 | 2 | 2 | 1 | USD 12500 |
| batch2 | 9 | 2 | 5 | 3 | 2 | USD 15000 (Jan 1: 3000; Jan 2: 12000) |
| batch3 | 12 | 3 | 6 | 4 | 3 | USD 15000; EUR 4500 |
| replay | 12 | 3 | 6 | 4 | 3 | unchanged |

Batch3 includes an exact replay of an old event in a new file, malformed JSON,
and a separate EUR transaction. Old version 1 must not replace version 2; the
voided transaction must not appear in settlement Gold. Inspect the malformed
record in quarantine and confirm its original line is preserved. No currency
totals are added together. All Gold groups are reconciled on date, account,
currency, transaction count and integer minor-unit amount.

### Controlled failure and recovery

After all four stages pass, add a temporary Python cell in the same notebook.
Only operate on your isolated test prefix. This deliberately corrupts Gold
and checks that independent reconciliation fails:

```python
spark.sql(f"UPDATE {p.name('gold_settlement')} SET amount_minor = amount_minor + 1 WHERE currency = 'EUR'")
assert not p.reconcile()["matches"]
print("EXPECTED FAILURE DETECTED")
```

Delete or disable the temporary cell, leave `stage=replay`, and rerun the
original notebook. Gold must be rebuilt to the original values, all counts must
remain unchanged and acceptance must report PASS. Send the failure detection and
recovery outputs. This checks downstream reconciliation/rebuild, not transactional
atomicity across tables.

## Scope and limitations

- Auto Loader discovers each immutable file with bounded AvailableNow streaming
  and uses a persistent checkpoint and Delta sink. Bronze stores all raw lines,
  including exact duplicates; business-level deduplication occurs in Silver.
- Projections currently recompute from all Bronze after ingestion. This is
  deterministic for the small fixture, not a scalable incremental state design;
  M2 will address incremental dependencies, job retries and backfills.
- Single writer only. Gold and Silver are separately committed tables. Rerun
  from the persisted checkpoint after downstream failure; never delete just the
  checkpoint or just Bronze. A new run ID creates fresh isolated tables and paths.
- Managed volumes test Databricks functionality, not external S3. Local Spark
  tests exercise the shared projections, not `cloudFiles` or Unity Catalog.
- No production security, availability, throughput, feature store or AI claims.

## Cost and cleanup

Availability and billing depend on the workspace/compute plan. Run once for
verification and terminate an active classic cluster after testing (or stop
active compute where applicable). No job schedule is enabled by M1.

Once acceptance evidence is captured, optionally remove only the five
`fi_<run_id>_<table>` tables and the two directories for your specific run.
Review names first; do not remove an entire volume or external S3 bucket.
Only use the following in the original notebook context, after confirmation:

```python
from lakehouse.governed import TABLES
for table in TABLES:
    print(p.name(table))
print(landing, checkpoint)
# After checking printed names and saving evidence:
# for table in TABLES:
#     spark.sql(f"DROP TABLE IF EXISTS {p.name(table)}")
# dbutils.fs.rm(landing, True)
# dbutils.fs.rm(checkpoint, True)
```

## Official documentation

- [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Serverless streaming](https://docs.databricks.com/aws/en/compute/serverless/streaming)

- [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [Run Auto Loader with Unity Catalog](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/unity-catalog)
- [Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/)
- [File metadata column](https://docs.databricks.com/aws/en/ingestion/file-metadata-column)
- [External locations for S3](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/external-locations)
