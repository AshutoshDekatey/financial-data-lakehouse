# M1 evidence

## Local execution — 2026-12-25

Environment: Python 3.12.16, Java 21, PySpark 4.0.1, Delta Spark 4.0.0;
Delta JARs downloaded via the repository's checksum-verification script.

Command: `python -m pytest -q` (with LAKEHOUSE_JARS pointing to the verified JARs).

```text
.....                                                                    [100%]
5 passed in 176.79s (0:02:56)
```

Coverage: deterministic fixtures/path validation; bounded local text file
streaming into Delta tables with persistent checkpoints; every stage's exact
counts and settlement groups; malformed source line and reason retention;
multi-currency corruption detection; the three original v0.1 regression tests.

**What has not been tested:** Databricks Auto Loader, Unity Catalog volumes,
real AWS S3 access, Free Edition compute and the notebook's Databricks-specific
widgets and filesystem operations. The local streaming source is Spark text,
not the Databricks Auto Loader implementation.

## Databricks acceptance — pending

Project owner to execute the four stages and controlled failure/recovery from
[M1 acceptance](m1-acceptance.md), then capture exact outputs and storage type.
No fabricated or inferred remote results.
