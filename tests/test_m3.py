import json
import numpy as np
import pytest

from lakehouse.m3_features import (FEATURES, INPUT_SCHEMA, synthetic_history,
                                   point_in_time_features, m2_candidates)
from lakehouse.m3_model import SPLITS, fit_evaluate, gate, serving_spec, verify_probabilities
from lakehouse.pipeline import local_spark


def test_deterministic_history_and_serving_config():
    data = synthetic_history()
    assert data == synthetic_history()
    assert len(data) > 10000
    assert len({x[0] for x in data}) == len(data)
    assert {x[-1] for x in data} == {0, 1}
    assert all(x[3] > 0 for x in data)
    assert SPLITS["train"][1] + 2 < SPLITS["validation"][0]
    assert SPLITS["validation"][1] + 2 < SPLITS["test"][0]
    spec = serving_spec("test-risk", "workspace.fi_m3_demo03.payment_exception_risk", 1)
    entity = spec["config"]["served_entities"][0]
    assert entity["scale_to_zero_enabled"] and entity["workload_size"] == "Small"
    assert entity["entity_version"] == "1"
    assert entity["workload_type"] == "CPU"


@pytest.fixture(scope="module")
def m3_spark():
    spark = local_spark()
    yield spark
    spark.stop()


def test_point_in_time_currency_and_label_leakage(m3_spark):
    rows = [
        ("d0", "a", "USD", 100, 0, 10, 0, 1),
        ("d1", "a", "USD", 900, 1, 10, 0, 1),
        ("d2", "a", "USD", 200, 2, 10, 0, 0),
        ("d2_eur", "a", "EUR", 99999, 2, 10, 0, 1),
        ("future", "a", "USD", 999999, 3, 10, 0, 1),
        ("request", "a", "USD", 300, 2, 10, 0, None),
    ]
    frame = m3_spark.createDataFrame(rows, INPUT_SCHEMA)
    features = {r.transaction_id: r for r in point_in_time_features(frame).collect()}
    assert features["d2"].prior_count_7d == 1
    assert features["d2"].prior_exception_rate_7d == 1
    assert features["d2"].amount_vs_history == 2
    assert features["d2_eur"].prior_count_7d == 0
    assert features["request"].amount_vs_history == 3
    assert features["request"].prior_count_7d == 1
    # Changing future/current outcomes cannot change day-2 features.
    altered = [(r[:-1] + (0,)) if r[4] >= 2 and r[-1] is not None else r for r in rows]
    again = {r.transaction_id: r for r in point_in_time_features(
        m3_spark.createDataFrame(altered, INPUT_SCHEMA)).collect()}
    for field in FEATURES:
        assert features["d2"][field] == again["d2"][field]


def test_training_registry_and_scoring(m3_spark, tmp_path):
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature

    historical = m3_spark.createDataFrame(synthetic_history(), INPUT_SCHEMA)
    # Small actual-shaped M2 requests: v1 picked, corrected v2 and final outcomes ignored.
    source = m3_spark.createDataFrame([
        ("t1", "acct_001", "USD", 10000, 1, "2026-01-02 10:00:00"),
        ("t1", "acct_001", "USD", 20000, 2, "2026-01-02 10:00:00"),
        ("t2", "acct_001", "EUR", 3000, 1, "2026-01-02 11:00:00"),
    ], "transaction_id string, account_id string, currency string, amount long, v long, ts_string string")
    from pyspark.sql import functions as F
    candidates = m2_candidates(source.withColumn("ts", F.to_timestamp("ts_string")))
    assert {r.transaction_id: r.amount_minor for r in candidates.collect()} == {"m2_t1": 10000, "m2_t2": 3000}
    frame = point_in_time_features(historical.unionByName(candidates)).toPandas()
    model, threshold, metrics, parts, analysis = fit_evaluate(frame[frame.is_exception.notna()])
    assert gate(metrics), metrics
    assert set(analysis["pearson_training"]) == set(FEATURES)
    assert set(analysis["xgboost_gain"]) == set(FEATURES)
    assert 0 < threshold < 1
    X = parts["test"][FEATURES].head(3).astype("float64")
    expected = verify_probabilities(model.predict_proba(X), len(X))
    # Exercise MLflow logging + local registration, not just the raw estimator.
    old_tracking, old_registry = mlflow.get_tracking_uri(), mlflow.get_registry_uri()
    uri = f"sqlite:///{tmp_path / 'registry.db'}"
    try:
        mlflow.set_tracking_uri(uri)
        mlflow.set_registry_uri(uri)
        with mlflow.start_run():
            logged = mlflow.sklearn.log_model(model, name="payment_risk",
                pyfunc_predict_fn="predict_proba", input_example=X, signature=infer_signature(X, expected),
                serialization_format="cloudpickle",
                pip_requirements=["mlflow", "xgboost-cpu", "scikit-learn", "numpy", "pandas", "cloudpickle", "scipy"])
        version = mlflow.register_model(logged.model_uri, "payment_risk")
        mlflow.MlflowClient().set_registered_model_alias("payment_risk", "Validated", version.version)
        loaded = mlflow.pyfunc.load_model("models:/payment_risk@Validated")
        np.testing.assert_allclose(loaded.predict(X), expected, atol=1e-6)
        inference = frame[frame.transaction_id.str.startswith("m2_")][FEATURES].astype("float64")
        assert len(inference) == 2
        verify_probabilities(loaded.predict(inference), 2)
        with pytest.raises(Exception):
            loaded.predict(inference.drop(columns=[FEATURES[0]]))
    finally:
        mlflow.set_tracking_uri(old_tracking)
        mlflow.set_registry_uri(old_registry)
    print("M3_LOCAL=" + json.dumps({"metrics": metrics, "threshold": threshold,
        "splits": {k: len(v) for k,v in parts.items()}, "synthetic_history": len(frame)-2}, sort_keys=True))
