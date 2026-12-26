# Databricks notebook source
# MAGIC %md
# MAGIC # M3 — Point-in-time features, XGBoost and MLflow
# MAGIC Read M2's verified Silver events, generate explicitly synthetic training
# MAGIC history, construct an offline UC feature table, train/test, register a
# MAGIC version, and score version-one M2 requests. No serving endpoint is created.
# MAGIC If a dependency is missing, see docs/m3-acceptance.md before proceeding.

# COMMAND ----------
import importlib.metadata as metadata
import json
import sys
from pathlib import Path

for candidate in (Path.cwd(), *Path.cwd().parents):
    if (candidate / "src/lakehouse/m3_features.py").exists():
        sys.path.insert(0, str(candidate / "src"))
        break
else:
    raise RuntimeError("Open this notebook from the project Git folder.")

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
import xgboost
from mlflow.models import infer_signature
from mlflow import MlflowClient
from pyspark.sql import functions as F

from lakehouse.milestone2 import identifier, target_schema
from lakehouse.m3_features import (FEATURES, INPUT_SCHEMA, ORIGIN, SEED,
                                   synthetic_history, point_in_time_features, m2_candidates)
from lakehouse.m3_model import SPLITS, fit_evaluate, gate, verify_probabilities

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("m2_run_id", "demo02")
dbutils.widgets.text("run_id", "demo03")

# COMMAND ----------
catalog = identifier(dbutils.widgets.get("catalog"))
m2_schema = target_schema(dbutils.widgets.get("m2_run_id"))
run_id = identifier(dbutils.widgets.get("run_id"))
schema = f"fi_m3_{run_id}"
spark.conf.set("spark.sql.session.timeZone", "UTC")
source = f"{catalog}.{m2_schema}.silver_events"
silver = spark.table(source)
assert silver.count() == 8, "Expected the accepted M2 backfill/replay state (8 unique events)."
accounts = sorted(r.account_id for r in silver.select("account_id").distinct().collect())
currencies = sorted(r.currency for r in silver.select("currency").distinct().collect())
history = spark.createDataFrame(synthetic_history(accounts, currencies), INPUT_SCHEMA)
requests = m2_candidates(silver)
assert requests.count() > 0, "No M2 version-one requests after the synthetic history."
assert requests.select("transaction_id").distinct().count() == requests.count()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
def name(table):
    return f"{catalog}.{schema}.{table}"

# Persist raw history (including synthetic finalized labels) and the request inputs.
history.write.format("delta").mode("overwrite").saveAsTable(name("synthetic_history"))
requests.drop("is_exception").write.format("delta").mode("overwrite").saveAsTable(name("m2_requests"))
all_payments = spark.table(name("synthetic_history")).unionByName(
    spark.table(name("m2_requests")).withColumn("is_exception", F.lit(None).cast("int")))
features = point_in_time_features(all_payments)
assert features.select("transaction_id").distinct().count() == features.count()

# COMMAND ----------
# UC Delta feature table with an informational primary key and explicit duplicate check.
# Do not include the label or raw finalized status in the feature table.
feature_name = name("payment_features")
feature_cols = ["transaction_id", "account_id", "currency", "event_day"] + FEATURES
cols = ", ".join(f"{c} DOUBLE" for c in FEATURES)
spark.sql(f"""CREATE TABLE IF NOT EXISTS {feature_name} (
    transaction_id STRING NOT NULL,
    account_id STRING, currency STRING, event_day INT,
    {cols},
    CONSTRAINT payment_features_pk PRIMARY KEY (transaction_id)
) USING DELTA
COMMENT 'Point-in-time offline payment features; labels stored separately'""")
ddl = spark.sql(f"SHOW CREATE TABLE {feature_name}").first()[0]
assert "PRIMARY KEY" in ddl.upper(), "Existing feature table lacks the primary key."
features.select(*feature_cols).createOrReplaceTempView("fi_m3_feature_input")
spark.sql(f"INSERT OVERWRITE TABLE {feature_name} SELECT {', '.join(feature_cols)} FROM fi_m3_feature_input")
(history.select("transaction_id", "is_exception")
 .write.format("delta").mode("overwrite").saveAsTable(name("synthetic_outcomes")))

# Read training features and labels back from separate governed Delta tables.
feature_version = int(spark.sql(f"DESCRIBE HISTORY {feature_name} LIMIT 1").first()["version"])
labels_name = name("synthetic_outcomes")
labels_version = int(spark.sql(f"DESCRIBE HISTORY {labels_name} LIMIT 1").first()["version"])
training = (spark.sql(f"SELECT * FROM {feature_name} VERSION AS OF {feature_version}")
            .join(spark.sql(f"SELECT * FROM {labels_name} VERSION AS OF {labels_version}"),
                  "transaction_id"))
frame = training.toPandas()
model, threshold, metrics, parts, analysis = fit_evaluate(frame)
counts = {k: len(v) for k, v in parts.items()}
print("M3_TRAINING=" + json.dumps({"metrics": metrics, "threshold": threshold,
                                  "splits": counts, "feature_table": feature_name}, sort_keys=True))
display(pd.DataFrame({"feature": FEATURES,
                      "pearson_training": [analysis["pearson_training"][k] for k in FEATURES],
                      "xgboost_gain": [analysis["xgboost_gain"][k] for k in FEATURES]
                     }).sort_values("xgboost_gain", ascending=False))

# COMMAND ----------
# Register only after the fixed synthetic holdout checks pass.
mlflow.set_registry_uri("databricks-uc")
mlflow.autolog(disable=True)
model_name = name("payment_exception_risk")
X_sample = parts["test"][FEATURES].head(3).astype("float64")
signature = infer_signature(X_sample, model.predict_proba(X_sample))

def installed_requirement(package):
    return f"{package}=={metadata.version(package)}"

# CPU-only package is preferred if explicitly installed; otherwise use the runtime's XGBoost.
try:
    xgb_cpu_version = metadata.version("xgboost-cpu")
    xgb_requirement = (f"xgboost-cpu=={xgb_cpu_version}" if xgb_cpu_version == xgboost.__version__
                       else installed_requirement("xgboost"))
except metadata.PackageNotFoundError:
    xgb_requirement = installed_requirement("xgboost")
requirements = [f"mlflow=={mlflow.__version__}", xgb_requirement]
requirements += [installed_requirement(package) for package in
                 ("numpy", "pandas", "scikit-learn", "scipy", "cloudpickle")]

with mlflow.start_run(run_name=f"payment-exception-{run_id}") as run:
    mlflow.log_params({"seed": SEED, "history_origin": ORIGIN.isoformat(),
                       "feature_table": feature_name, "feature_delta_version": feature_version,
                       "labels_table": labels_name, "labels_delta_version": labels_version,
                       "m2_source": source, "threshold": threshold, "data": "synthetic",
                       "n_estimators": model.n_estimators, "max_depth": model.max_depth,
                       "learning_rate": model.learning_rate})
    for split, values in metrics.items():
        mlflow.log_metrics({f"{split}_{key}": value for key, value in values.items()})
    mlflow.log_dict({"ranges": SPLITS, "counts": counts, "outcome_delay_days": 2},
                    "temporal_splits.json")
    mlflow.log_dict(analysis, "feature_analysis.json")
    assert gate(metrics), "Synthetic holdout gate failed; model not registered."
    log_name = {"name": "risk_model"} if int(mlflow.__version__.split(".")[0]) >= 3 else {"artifact_path": "risk_model"}
    info = mlflow.sklearn.log_model(
        sk_model=model, pyfunc_predict_fn="predict_proba", signature=signature,
        input_example=X_sample, serialization_format="cloudpickle",
        pip_requirements=requirements, **log_name)
    version = mlflow.register_model(info.model_uri, model_name)
    run_uuid = run.info.run_id

# COMMAND ----------
# Load the EXACT registered version and verify probability parity.
registered = mlflow.pyfunc.load_model(f"models:/{model_name}/{version.version}")
loaded_probs = verify_probabilities(registered.predict(X_sample), len(X_sample))
np.testing.assert_allclose(loaded_probs, model.predict_proba(X_sample), atol=1e-6)
client = MlflowClient()
client.set_model_version_tag(model_name, version.version, "data", "synthetic")
client.set_model_version_tag(model_name, version.version, "validation_threshold", str(threshold))
client.set_registered_model_alias(model_name, "Validated", version.version)

# M2 requests are not used to train or assess accuracy. They illustrate inference.
candidate_frame = (spark.table(feature_name).join(spark.table(name("m2_requests")).select("transaction_id"),
                                                  "transaction_id").orderBy("transaction_id").toPandas())
X_candidate = candidate_frame[FEATURES].astype("float64")
prob = verify_probabilities(registered.predict(X_candidate), len(X_candidate))
candidate_frame["exception_probability"] = prob[:, 1]
candidate_frame["review_flag"] = (prob[:, 1] >= threshold).astype(int)
candidate_frame["model_version"] = str(version.version)
candidate_frame["threshold"] = threshold
spark.createDataFrame(candidate_frame).write.format("delta").mode("overwrite").saveAsTable(name("candidate_scores"))
display(spark.table(name("candidate_scores")).select("transaction_id", "currency",
                                                     "exception_probability", "review_flag", "model_version"))
print("M3_ACCEPTANCE=" + json.dumps({"status": "PASS", "registered_model": model_name,
    "version": str(version.version), "alias": "Validated", "mlflow_run_id": run_uuid,
    "splits": counts, "metrics": metrics, "threshold": threshold,
    "candidate_count": len(candidate_frame), "registered_probability_parity": True}, sort_keys=True))
