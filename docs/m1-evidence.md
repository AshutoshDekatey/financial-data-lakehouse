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

**Not covered by local testing:** Databricks Auto Loader, Unity Catalog volumes,
real AWS S3 access, Free Edition compute and notebook-specific widgets and
filesystem operations. The local streaming source is Spark text, not Auto Loader.

## Databricks acceptance — owner verified

[M1 acceptance](m1-acceptance.md) was provided to the project owner. Evidence
received is recorded below; no direct workspace access or independent remote
execution is claimed.

### Owner-reported Databricks acceptance

The owner reported successful batch execution, then supplied this actual replay
output from the Databricks notebook:

```json
{"counts": {"bronze": 12, "gold_settlement": 3, "quarantine": 3, "silver_current": 4, "silver_events": 6}, "gold": [["2026-01-01", "acct_001", "USD", 1, 3000], ["2026-01-02", "acct_001", "EUR", 1, 4500], ["2026-01-02", "acct_001", "USD", 1, 12000]], "reconciliation": {"matches": true, "missing_or_incorrect_groups": 0, "unexpected_or_incorrect_groups": 0}, "stage": "replay", "status": "PASS"}
```

The owner subsequently confirmed the instructed deliberate Gold corruption and
recovery test was verified. The exact failure/recovery output was not supplied.
M1 accepted for the managed Unity Catalog route by owner report. Actual external
AWS S3 connectivity has not been demonstrated. The original local test evidence
remains distinct from remote acceptance.
