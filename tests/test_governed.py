import pytest

from lakehouse.governed import GovernedPipeline, locations
from lakehouse.milestone1 import expected, stage_files, stage_payloads, verify
from lakehouse.pipeline import local_spark


def test_fixture_contract():
    assert [len(x.splitlines()) for x in stage_payloads().values()] == [5, 4, 3]
    assert stage_files("replay") == stage_files("batch3")
    assert expected("replay") == expected("batch3")
    assert expected("batch3")[0]["bronze"] == 12
    with pytest.raises(ValueError):
        stage_files("batch4")
    with pytest.raises(ValueError):
        locations("/Volumes/c/s/v", "/Volumes/c/s/v", "../escape")
    assert locations("/Volumes/c/s/v", "/Volumes/c/s/v", "demo") == (
        "/Volumes/c/s/v/financial_intelligence/demo/landing",
        "/Volumes/c/s/v/financial_intelligence/demo/checkpoint")


@pytest.fixture(scope="module")
def governed_spark():
    s = local_spark()
    yield s
    s.stop()


def test_governed_replay_and_currency_reconciliation(governed_spark, tmp_path):
    spark = governed_spark
    schema = "test_governed"
    spark.sql(f"CREATE DATABASE {schema} LOCATION '{(tmp_path / 'warehouse').as_uri()}'")
    p = GovernedPipeline(spark, "spark_catalog", schema, "demo")
    source, checkpoint = tmp_path / "source", tmp_path / "checkpoint"
    source.mkdir()
    payloads = stage_payloads()
    try:
        for stage in ("batch1", "batch2", "batch3", "replay"):
            for name in stage_files(stage):
                if not (source / name).exists():
                    (source / name).write_text(payloads[name])
            p.ingest_files(str(source), str(checkpoint), auto_loader=False)
            assert verify(p, stage)["status"] == "PASS"
        # Incorrect allocation between two currencies must not cancel out.
        from pyspark.sql import functions as F
        corrupted = p.table("gold_settlement").withColumn(
            "amount_minor", F.col("amount_minor") + F.when(F.col("currency") == "EUR", 10)
            .when((F.col("currency") == "USD") & (F.col("settlement_date") == "2026-01-02"), -10)
            .otherwise(0))
        # Materialize before overwriting the source table.
        rows = corrupted.collect()
        p._write(spark.createDataFrame(rows, corrupted.schema), "gold_settlement")
        assert not p.reconcile()["matches"]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {schema} CASCADE")
