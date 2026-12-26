# M3 — Payment exception-risk model, feature engineering and MLflow

## Business problem

Given a payment's original request fields, flag payments for potential exception
review **before** the outcome is known. This is a synthetic classification
demonstration, not a real fraud, payment-loss or credit-risk model.

M2's eight unique events are too few for training. M3 generates a deterministic
90-day fictional history across 30 synthetic accounts and supported currencies.
The account/currency scope comes from M2. Historical transaction labels mature
two calendar days after a request. M2 version-one payment events after the
history period are used only as inference examples, never as training labels.

```text
M2 Silver events (version 1 only) ──┐
                                    ├─ PySpark point-in-time features
Synthetic payments & known outcomes ┘            |
                                    UC Delta feature table (primary key)
                                                |
                            Separate label table + temporal split
                                                |
                 XGBoost CPU + constant baseline + validation threshold
                                                |
                      MLflow experiment, metrics, model signature
                                                |
                      Unity Catalog version + Validated alias
                             |                         |
                        M2 batch scores          Temporary CPU REST endpoint
```

## 1. Train, evaluate and register

Pull the latest **financial-intelligence-v0.2** branch in the existing
Databricks Git folder. Open **notebooks/03_train_mlflow.py** on serverless compute.
Use the widgets:

| Widget | Value |
|---|---|
| catalog | workspace |
| m2_run_id | demo02 |
| run_id | demo03 |

The notebook reads the accepted M2 Silver state (eight events). It writes only
to the separate `workspace.fi_m3_demo03` schema. Run All, and inspect the
`M3_TRAINING` and `M3_ACCEPTANCE` output. A successful result creates the
model version with alias `Validated` after the holdout gate and exact registered
model probability parity check. Rerunning creates a new registered version and
updates that demo alias; it does not modify any M2 table.

### Dependency troubleshooting

Use the serverless notebook environment's installed Python libraries where
possible. If imports fail, add a temporary cell at the top with the missing
packages only, e.g.:

```python
%pip install xgboost-cpu==3.1.3
```

Then use `dbutils.library.restartPython()` in a separate cell and rerun the
notebook. If MLflow or scikit-learn is absent, install a supported available
version of `mlflow>=3,<4` or `scikit-learn<2`. Do not install local pinned
Spark/Delta packages in Databricks. If package access is blocked by Free Edition
or a quota is exhausted, send the error instead of using paid compute.

### Features and leakage control

The offline feature table is an ordinary Unity Catalog Delta table with
an informational primary key (`transaction_id`); the notebook asserts uniqueness
and keeps labels in a different table. This is a UC feature table, not an
online feature store. The feature calculation uses the same code for training
and inference. Independent local tests change future/current labels and prove
earlier feature values do not change.

| Feature | Meaning |
|---|---|
| log_amount_minor | log of requested amount in minor units |
| amount_vs_history | request / average prior amount, same account/currency |
| prior_count_7d | count of mature prior payments |
| prior_exception_rate_7d | exceptions / mature prior payments |
| prior_avg_log_amount_7d | log of mature average amount |
| hour, is_weekend | known at submission |
| currency_eur, currency_gbp | indicators; USD is reference category |

History uses **days d-8 through d-2** for a payment requested on day d, because
each historical outcome becomes available at midnight two days later.
Cold-start fallback: count/rate/log-average 0, relative amount 1. Amounts are
never summed across currencies. No corrected amount, final status, current-day
label or future outcome is a model input.

### Training and testing

Day zero is 2025-10-01. The first eight days are warm-up. The train ends day
49; validation days 52–69; test days 72–89. Two-day gaps ensure labels are mature
before later split boundaries. The validation set selects the F1 threshold; the
test set is used once for holdout reporting. Compare the model to a prior-only
constant classifier. Report test ROC-AUC, PR average precision, Brier score,
precision, recall, F1 and prevalence. Pearson correlations and XGBoost importance
are logged from the **training data/model only**.

Fixed synthetic acceptance gate: test ROC-AUC >= 0.65, test average precision
higher than baseline, Brier score lower than baseline. These thresholds are a
demo safeguard, not a recommendation for financial decision-making. If the
gate fails, do not register a model or alter the split to chase test results.

### Check the Unity Catalog and MLflow UI

Under Catalog > workspace > fi_m3_demo03:
- `synthetic_history` — deterministic labeled history.
- `m2_requests` — unlabeled request data from historical M2 version-one events.
- `payment_features` — keyed offline feature table (no labels).
- `synthetic_outcomes` — separate labels.
- `candidate_scores` — original M2 request scores with model version and threshold.
- `payment_exception_risk` — registered model and Validated alias.

The MLflow run logs the exact Delta versions of its training features and labels.
Open the notebook experiment to inspect parameters, metrics and artifacts
`temporal_splits.json` and `feature_analysis.json`. Candidate scores are
demonstration probabilities from fictional data; not estimates of real risk.

## 2. Serve the version and test the API

Open **notebooks/03_serve_risk_model.py**. Set catalog=workspace, run_id=demo03.
The widgets are:

- `PREVIEW`: inspect the model version and endpoint name; no change.
- `CREATE`: create **one CPU Small endpoint**, with scale-to-zero enabled,
  serving the exact registered model version. Do not select CREATE unless
  running on authorized Free Edition/free resources; no paid infrastructure
  is provisioned by the assistant. Monitor the Serving page until Ready.
- `TEST`: send the M2 candidate feature vectors as REST JSON, verify two valid
  probabilities per row, compare the exception probability against the
  stored registry scores, and deliberately omit a required feature. A request
  validation error must be returned for the invalid payload. Expected markers:
  `M3_INVALID_INPUT_REJECTED` and `M3_SERVING_ACCEPTANCE=...`.
- `DELETE`: delete the dedicated endpoint after collecting evidence. Keep the
  registered model and Delta tables for M4. Expected marker:
  `M3_ENDPOINT_DELETED`. Verify the endpoint is absent in Serving.

CREATE initiates provisioning and exits. Don't wait in a notebook loop. Do not
make repeated calls while provisioning; wait for the UI to report Ready. If
model serving is unavailable within your Free Edition quota, retain the
registered model and report the limitation. Do not describe model serving as
verified until the endpoint test succeeds.

The model expects the nine precomputed numerical feature values; the endpoint
does not calculate historical features or look up an online feature store. The
request returns `[P(normal), P(exception)]` for each row. The stored validation
threshold is used in batch score classification, not embedded in the endpoint.

## 3. Evidence to send

- Exact M3_ACCEPTANCE (training metrics, split sizes, model version and parity).
- M3_SERVING_ACCEPTANCE and M3_ENDPOINT_DELETED after testing.
- Any errors or quota restrictions. Do not promote to M4 until the milestone
  is accepted or unavailable capabilities are explicitly deferred.

## References

- [Unity Catalog feature tables](https://docs.databricks.com/aws/en/machine-learning/feature-store/uc/feature-tables-uc)
- [MLflow 3 model registry](https://docs.databricks.com/aws/en/mlflow/mlflow-3-install)
- [Model aliases](https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle)
- [MLflow sklearn flavor](https://mlflow.org/docs/latest/api_reference/python_api/mlflow.sklearn.html)
- [Custom model serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/create-manage-serving-endpoints)
- [Query custom model endpoints](https://docs.databricks.com/aws/en/machine-learning/model-serving/score-custom-model-endpoints)
- [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
