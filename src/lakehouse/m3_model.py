"""CPU XGBoost training, temporal holdout and reproducible acceptance checks."""
import numpy as np
from .m3_features import FEATURES, SEED

# Two-day maturity gap at every boundary. Day 0..7 are history warm-up.
SPLITS = {"train": (8, 49), "validation": (52, 69), "test": (72, 89)}


def split_frames(frame):
    """Return independent, chronological train/validation/test frames."""
    result = {}
    for name, (lo, hi) in SPLITS.items():
        part = frame[frame.event_day.between(lo, hi)].sort_values(["event_day", "transaction_id"]).copy()
        if part.empty or part.is_exception.nunique() != 2:
            raise ValueError(f"{name} must include both classes")
        if part[FEATURES].isna().any().any() or not np.isfinite(part[FEATURES].to_numpy(dtype=float)).all():
            raise ValueError(f"{name} contains invalid features")
        result[name] = part
    return result


def probability_metrics(y, probability, threshold):
    from sklearn.metrics import (roc_auc_score, average_precision_score, brier_score_loss,
                                 precision_score, recall_score, f1_score)
    pred = probability >= threshold
    return {"roc_auc": float(roc_auc_score(y, probability)),
            "average_precision": float(average_precision_score(y, probability)),
            "brier": float(brier_score_loss(y, probability)),
            "precision": float(precision_score(y, pred, zero_division=0)),
            "recall": float(recall_score(y, pred, zero_division=0)),
            "f1": float(f1_score(y, pred, zero_division=0)),
            "prevalence": float(np.mean(y))}


def fit_evaluate(frame):
    """Fit XGBoost once; choose threshold on validation only; test is holdout."""
    from sklearn.metrics import f1_score
    from sklearn.dummy import DummyClassifier
    from xgboost import XGBClassifier
    parts = split_frames(frame)
    train, val, test = (parts[k] for k in ("train", "validation", "test"))
    model = XGBClassifier(n_estimators=100, max_depth=3, learning_rate=0.06,
                          subsample=0.9, colsample_bytree=0.9, reg_lambda=2.0,
                          objective="binary:logistic", eval_metric="logloss",
                          random_state=SEED, n_jobs=2, tree_method="hist")
    X, y = train[FEATURES].astype("float64"), train.is_exception.astype(int)
    model.fit(X, y)
    vp = model.predict_proba(val[FEATURES].astype("float64"))[:, 1]
    thresholds = np.linspace(.05, .90, 86)
    threshold = float(max(thresholds, key=lambda t: f1_score(val.is_exception, vp >= t, zero_division=0)))
    tp = model.predict_proba(test[FEATURES].astype("float64"))[:, 1]
    baseline = DummyClassifier(strategy="prior").fit(X, y)
    bp = baseline.predict_proba(test[FEATURES].astype("float64"))[:, 1]
    metrics = {"validation": probability_metrics(val.is_exception, vp, threshold),
               "test": probability_metrics(test.is_exception, tp, threshold),
               "baseline_test": probability_metrics(test.is_exception, bp, threshold)}
    correlations = X.assign(label=y).corr(method="pearson")["label"].drop("label")
    importance = {k: float(v) for k, v in zip(FEATURES, model.feature_importances_)}
    return model, threshold, metrics, parts, {
        "pearson_training": {k: float(v) if np.isfinite(v) else None for k, v in correlations.items()},
        "xgboost_gain": importance,
    }


def gate(metrics):
    """Modest synthetic-data acceptance gate; not a production risk threshold."""
    test, base = metrics["test"], metrics["baseline_test"]
    return (test["roc_auc"] >= 0.65 and test["average_precision"] > base["average_precision"]
            and test["brier"] < base["brier"])


def verify_probabilities(values, count):
    values = np.asarray(values, dtype=float)
    assert values.shape == (count, 2), values.shape
    assert np.isfinite(values).all() and ((values >= 0) & (values <= 1)).all()
    np.testing.assert_allclose(values.sum(axis=1), 1.0, atol=1e-6)
    return values


def serving_spec(endpoint, model_name, version):
    return {"name": endpoint, "config": {"served_entities": [
        {"name": "risk-model", "entity_name": model_name, "entity_version": str(version),
         "workload_type": "CPU", "workload_size": "Small", "scale_to_zero_enabled": True}
    ]}}
