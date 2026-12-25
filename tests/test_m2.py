import json
import pytest

from lakehouse import lakeflow_transforms as t
from lakehouse.pipeline import local_spark
from lakehouse.milestone2 import (BACKFILL, expected_m2, landing_path, payloads,
                                 planned_files, reconcile, verify)
from lakehouse.m2_deployment import pipeline_spec, job_spec


def test_staging_and_backfill():
    all_files = set(payloads())
    initial = all_files - {BACKFILL}
    assert len(initial) == 3
    assert planned_files("initial", set()) == sorted(initial)
    assert planned_files("initial", initial) == []
    assert planned_files("backfill", initial) == [BACKFILL]
    assert planned_files("backfill", all_files) == []
    assert planned_files("replay", all_files) == []
    for stage, existing in (("backfill", set()), ("replay", initial), ("initial", all_files),
                            ("initial", {"rogue.jsonl"})):
        with pytest.raises(ValueError):
            planned_files(stage, existing)
    assert expected_m2("backfill") == expected_m2("replay")
    assert expected_m2("initial")[0]["bronze"] == 12
    assert expected_m2("backfill")[0]["bronze"] == 14
    with pytest.raises(ValueError):
        landing_path("/Volumes/workspace/default/fi_landing", "../other")


def test_safe_deployment_payloads():
    root = "/Workspace/Users/owner/lakehouse"
    volume = "/Volumes/workspace/default/fi_landing"
    p = pipeline_spec(root, "workspace", volume, "test")
    j = job_spec("pipe-id", "/Users/owner/seed", "/Users/owner/verify", "workspace", volume, "test")
    assert p["serverless"] and p["continuous"] is False
    assert p["schema"] == "fi_m2_test"
    assert p["libraries"] == [{"file": {"path": f"{root}/pipelines/financial_lakeflow.py"}}]
    assert p["configuration"]["fi.landing_path"].endswith("/m2/test/landing")
    assert j["schedule"]["pause_status"] == "PAUSED" and j["max_concurrent_runs"] == 1
    tasks = {task["task_key"]: task for task in j["tasks"]}
    assert tasks["refresh_lakeflow"]["depends_on"] == [{"task_key": "stage_input"}]
    assert tasks["verify_settlement"]["depends_on"] == [{"task_key": "refresh_lakeflow"}]
    assert tasks["refresh_lakeflow"]["pipeline_task"] == {"pipeline_id": "pipe-id", "full_refresh": False}
    assert tasks["verify_settlement"]["max_retries"] == 0
    assert tasks["stage_input"]["max_retries"] == 1
    json.dumps(j)


def test_m2_lakeflow_transformations():
    from pyspark.sql import functions as F
    spark = local_spark()
    try:
        data = payloads()
        for stage in ("initial", "backfill", "replay"):
            files = [name for name in data if stage != "initial" or name != BACKFILL]
            records = [(line, name) for name in files for line in data[name].splitlines()]
            bronze = spark.createDataFrame(records, "raw_json string, source_file string")
            classified = t.classify(bronze).cache()
            events = t.silver_events(classified).cache()
            current = t.silver_current(events).cache()
            gold = t.gold_settlement(current).cache()
            tables = dict(bronze=bronze, classified=classified, quarantine=t.quarantine(classified),
                          silver_events=events, silver_current=current, gold_settlement=gold)
            assert verify(tables.__getitem__, stage)["status"] == "PASS"
            if stage == "replay":
                bad = gold.withColumn("amount_minor", F.col("amount_minor") +
                                      F.when(F.col("currency") == "EUR", 1).otherwise(0))
                assert not reconcile(current, bad)["matches"]
            for frame in (gold, current, events, classified):
                frame.unpersist()
    finally:
        spark.stop()
