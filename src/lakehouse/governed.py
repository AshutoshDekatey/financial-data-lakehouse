"""M1: file discovery, governed Delta tables, and group-level reconciliation."""
import re

from pyspark.sql import functions as F

from .pipeline import Pipeline

TABLES = ("bronze", "quarantine", "silver_events", "silver_current", "gold_settlement")


def identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Use simple SQL identifiers: {value!r}")
    return value


def volume_path(value):
    parts = value.rstrip("/").split("/")
    if len(parts) != 5 or parts[:2] != ["", "Volumes"]:
        raise ValueError("Use /Volumes/<catalog>/<schema>/<volume>")
    for item in parts[2:]:
        identifier(item)
    return "/".join(parts)


def locations(landing_volume, checkpoint_volume, run_id):
    landing = volume_path(landing_volume)
    checkpoint = volume_path(checkpoint_volume)
    run = identifier(run_id)
    return (f"{landing}/financial_intelligence/{run}/landing",
            f"{checkpoint}/financial_intelligence/{run}/checkpoint")


class GovernedPipeline(Pipeline):
    """Single-writer, bounded streaming ingestion and deterministic batch projections."""

    def __init__(self, spark, catalog, schema, run_id):
        self.spark = spark
        self.catalog, self.schema, self.run_id = map(identifier, (catalog, schema, run_id))
        spark.conf.set("spark.sql.session.timeZone", "UTC")

    def path(self, name):
        raise NotImplementedError("Governed tables use catalog names, not storage paths")

    def name(self, name):
        if name not in TABLES:
            raise ValueError(f"Unknown table: {name}")
        return f"{self.catalog}.{self.schema}.fi_{self.run_id}_{name}"

    def table(self, name):
        return self.spark.table(self.name(name))

    def ingest(self, source, batch_id):
        raise NotImplementedError("Use ingest_files with a persistent checkpoint")

    def ingest_files(self, source, checkpoint, *, auto_loader=True):
        """Append every raw line; checkpoint and Delta sink jointly prevent replay.

        auto_loader=False is only for local Spark regression testing. Never overwrite
        landing files or share the checkpoint across tables or concurrent writers.
        """
        if not source or not checkpoint or source.rstrip("/") == checkpoint.rstrip("/"):
            raise ValueError("Source and checkpoint must be distinct nonempty paths")
        reader = self.spark.readStream.schema("value STRING")
        if auto_loader:
            raw = (reader.format("cloudFiles").option("cloudFiles.format", "text")
                   .option("cloudFiles.allowOverwrites", "false").load(source))
            file_path = F.col("_metadata.file_path")
        else:
            raw = reader.format("text").load(source)
            file_path = F.input_file_name()
        rows = (raw.select(F.col("value").alias("raw_json"), file_path.alias("source_file"))
                .withColumn("batch_id", F.col("source_file"))
                .withColumn("record_key", F.sha2(F.concat_ws("\n", "source_file", "raw_json"), 256)))
        query = (rows.writeStream.format("delta").outputMode("append")
                 .option("checkpointLocation", checkpoint)
                 .trigger(availableNow=True).toTable(self.name("bronze")))
        query.awaitTermination()
        self.refresh()

    def _write(self, df, name):
        (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
         .saveAsTable(self.name(name)))

    def reconcile(self):
        # Recompute expected aggregates independently from current transaction rows.
        expected = (self.table("silver_current").filter("status = 'SETTLED'")
                    .groupBy(F.col("day").alias("settlement_date"), "account_id", "currency")
                    .agg(F.count("*").alias("transaction_count"),
                         F.sum(F.col("amount").cast("decimal(38,0)")).alias("amount_minor")))
        cols = ["settlement_date", "account_id", "currency", "transaction_count", "amount_minor"]
        actual = self.table("gold_settlement").select(*cols)
        expected = expected.select(*cols)
        missing = expected.exceptAll(actual).count()
        unexpected = actual.exceptAll(expected).count()
        return {"matches": missing == 0 and unexpected == 0,
                "missing_or_incorrect_groups": missing, "unexpected_or_incorrect_groups": unexpected}
