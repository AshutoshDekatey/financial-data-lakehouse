# Databricks notebook source
# MAGIC %md
# MAGIC # M3 — Temporary model-serving endpoint
# MAGIC Run PREVIEW first. CREATE provisions the smallest CPU endpoint with
# MAGIC scale-to-zero. Once READY, TEST checks the REST response against the
# MAGIC independently stored scores. DELETE removes only this dedicated endpoint.
# MAGIC Free Edition quotas apply; do not create a paid endpoint without approval.

# COMMAND ----------
import json
import sys
from pathlib import Path
for candidate in (Path.cwd(), *Path.cwd().parents):
    if (candidate / "src/lakehouse/m3_model.py").exists():
        sys.path.insert(0, str(candidate / "src"))
        break
else:
    raise RuntimeError("Open from the project Git folder.")
import mlflow
import numpy as np
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, BadRequest
from lakehouse.milestone2 import identifier
from lakehouse.m3_features import FEATURES
from lakehouse.m3_model import serving_spec, verify_probabilities

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("run_id", "demo03")
dbutils.widgets.dropdown("action", "PREVIEW", ["PREVIEW", "CREATE", "TEST", "DELETE"])

# COMMAND ----------
catalog = identifier(dbutils.widgets.get("catalog"))
run_id = identifier(dbutils.widgets.get("run_id"))
schema = f"fi_m3_{run_id}"
model_name = f"{catalog}.{schema}.payment_exception_risk"
endpoint_name = f"fi-m3-{run_id.lower()}-risk"
action = dbutils.widgets.get("action")
w = WorkspaceClient()
mlflow.set_registry_uri("databricks-uc")
version = str(mlflow.MlflowClient().get_model_version_by_alias(model_name, "Validated").version)
spec = serving_spec(endpoint_name, model_name, version)
try:
    endpoint = w.serving_endpoints.get(endpoint_name)
except NotFound:
    endpoint = None

def check_endpoint():
    assert endpoint is not None, "Endpoint does not exist. Select CREATE first."
    entities = endpoint.config.served_entities or []
    assert len(entities) == 1 and entities[0].entity_name == model_name, "Unexpected endpoint owner/model."
    assert str(entities[0].entity_version) == version, "Endpoint version differs; do not query another version."
    assert entities[0].scale_to_zero_enabled is True, "Expected scale-to-zero."

print(json.dumps(spec, indent=2))
print(f"Endpoint: {w.config.host.rstrip('/')}/ml/endpoints/{endpoint_name}")
if action == "PREVIEW":
    print("Preview only; no resource changed.")
elif action == "CREATE":
    if endpoint is None:
        w.api_client.do("POST", "/api/2.0/serving-endpoints", body=spec)
        print("M3_ENDPOINT_CREATED: wait for Ready in Serving before TEST.")
    else:
        check_endpoint()
        print("Matching endpoint already exists:", endpoint.state)
elif action == "TEST":
    check_endpoint()
    assert getattr(endpoint.state.ready, "value", None) == "READY", f"Endpoint not ready: {endpoint.state}"
    scores = spark.table(f"{catalog}.{schema}.candidate_scores").orderBy("transaction_id").toPandas()
    assert len(scores) > 0 and set(scores.model_version.astype(str)) == {version}
    request_rows = scores[FEATURES].astype("float64").to_dict(orient="records")
    response = w.serving_endpoints.query(endpoint_name, dataframe_records=request_rows)
    prediction = verify_probabilities(response.predictions, len(scores))
    np.testing.assert_allclose(prediction[:, 1], scores.exception_probability.to_numpy(), atol=1e-5)
    # Deliberately omit one required feature; only a request-validation error counts.
    invalid = dict(request_rows[0])
    invalid.pop(FEATURES[0])
    try:
        w.serving_endpoints.query(endpoint_name, dataframe_records=[invalid])
    except BadRequest:
        print("M3_INVALID_INPUT_REJECTED")
    else:
        raise AssertionError("Endpoint accepted an incomplete feature payload")
    print("M3_SERVING_ACCEPTANCE=" + json.dumps({"status": "PASS", "model_version": version,
        "rows": len(scores), "probability_parity": True, "invalid_input_rejected": True}))
elif action == "DELETE":
    if endpoint is None:
        print("M3_ENDPOINT_DELETED: already absent")
    else:
        # Deletion is an explicit operator action; verify it is our model even if alias moved.
        entities = endpoint.config.served_entities or []
        assert len(entities) == 1 and entities[0].entity_name == model_name
        w.serving_endpoints.delete(endpoint_name)
        print("M3_ENDPOINT_DELETED:", endpoint_name)
