# M3 evidence

## Local focused execution — 2026-12-26

Python 3.12, Java 21, PySpark 4.0.1, Delta Spark 4.0.0, XGBoost CPU
3.1.3, scikit-learn 1.10.0 and MLflow 3.19.0.

```text
python -m pytest -q -s tests/test_m3.py
3 passed in 38.26s
```

Tests establish deterministic synthetic history and endpoint configuration,
outcome-availability lag, strict currency partitioning and immunity to changed
future/current labels; original version-one request selection; temporal splits;
model holdout gate; MLflow logging, registration in an isolated local SQLite
registry, alias-based model loading, probability parity, and rejection of an
incomplete prediction feature payload.

Actual local synthetic run (not Databricks; not market/production estimates):

| Metric | XGBoost | Constant baseline |
|---|---:|---:|
| Holdout ROC-AUC | 0.848335 | 0.500000 |
| Holdout average precision | 0.602271 | 0.200278 |
| Brier score (lower better) | 0.113628 | 0.160172 |
| Precision | 0.524954 | 0.000000 |
| Recall | 0.655889 | 0.000000 |
| F1 | 0.583162 | 0.000000 |
| Holdout label prevalence | 0.200278 | 0.200278 |

10,827 synthetic transactions; train 5,043, validation 2,175, holdout 2,162.
Remaining rows are warm-up / maturity-gap days. Validation-only F1 threshold:
0.32. Local registration version 1 and alias Validated were tested. The
registered model's probability output matched the in-memory estimator.

The serving payload also round-tripped through Databricks SDK 0.180.0
`EndpointCoreConfigInput.from_dict(...).as_dict()`; the SDK query signature
accepts dataframe_records. This is an offline model-shape check, not a live
endpoint test.

## Combined local regression

```text
python -m pytest -q
...........                                                              [100%]
11 passed in 383.98s (0:06:23)
```

All M1, M2 and M3 local regression tests passed in the same run.

## Databricks verification — pending

Run the [M3 acceptance](m3-acceptance.md) notebooks in the existing workspace.
Local tests do not execute UC feature-table DDL or remote MLflow Registry,
serverless notebooks, endpoint provisioning, REST inference, or cleanup.
No real financial predictive efficacy, online lookup or external S3 access
is claimed.
