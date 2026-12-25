"""Lakeflow Spark Declarative Pipelines: triggered streaming ingestion + governed MVs.

Run as a pipeline source, not as an interactive notebook or local Python script.
The pipeline manages checkpoints, writes, dependency ordering and refresh planning.
"""
import sys

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Set by the setup notebook; explicit path also works when the pipeline editor changes cwd.
sys.path.insert(0, spark.conf.get("fi.repo_src"))
from lakehouse import lakeflow_transforms as t

LANDING = spark.conf.get("fi.landing_path")


@dp.table(name="bronze", comment="Immutable raw records; Auto Loader tracks new files.")
def bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "text")
            .option("cloudFiles.allowOverwrites", "false")
            .schema("value STRING").load(LANDING)
            .select(F.col("value").alias("raw_json"), F.col("_metadata.file_path").alias("source_file")))


@dp.materialized_view(name="classified", comment="All records, validity reasons and conflict detection.")
@dp.expect("valid_input_record", "size(reasons) = 0")
def classified():
    # Warn expectation emits metrics but retains bad input for quarantine.
    return t.classify(spark.read.table("bronze"))


@dp.materialized_view(name="quarantine", comment="Rejected raw records and explicit reasons.")
def quarantine():
    return t.quarantine(spark.read.table("classified"))


@dp.materialized_view(name="silver_events", comment="Distinct valid business events.")
@dp.expect_or_fail("only_valid_events", "size(reasons) = 0")
def silver_events():
    return t.silver_events(spark.read.table("classified"))


@dp.materialized_view(name="silver_current", comment="Latest version per transaction, including voids.")
def silver_current():
    return t.silver_current(spark.read.table("silver_events"))


@dp.materialized_view(name="gold_settlement", comment="Settlement by day, account and currency.")
@dp.expect_or_fail("valid_financial_group", "transaction_count > 0 AND amount_minor >= 0")
def gold_settlement():
    return t.gold_settlement(spark.read.table("silver_current"))
