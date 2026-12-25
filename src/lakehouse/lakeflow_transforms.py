"""Pure DataFrame transformations for the declarative pipeline, testable in local Spark."""
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructField, StringType, StructType
from .generate import FIELDS

SCHEMA = StructType([StructField(k, StringType()) for k in FIELDS + ["_corrupt_record"]])
EVENT_COLS = FIELDS + ["v", "amount", "ts", "day", "payload_hash", "reasons"]


def classify(bronze):
    """Preserve every source record and annotate all quality/identity violations."""
    events = bronze.withColumn("p", F.from_json("raw_json", SCHEMA)).select("*", "p.*").drop("p")
    events = (events.withColumn("v", F.expr("try_cast(version as bigint)"))
              .withColumn("amount", F.expr("try_cast(amount_minor as bigint)"))
              .withColumn("ts", F.expr("try_cast(event_time as timestamp)"))
              .withColumn("day", F.expr("try_cast(settlement_date as date)")))
    rules = [
        (F.col("_corrupt_record").isNotNull() | F.trim("raw_json").isin("null", ""), "malformed_json"),
        (F.col("event_id").isNull() | (F.trim("event_id") == ""), "missing_event_id"),
        (F.col("transaction_id").isNull() | (F.trim("transaction_id") == ""), "missing_transaction_id"),
        (F.col("account_id").isNull() | (F.trim("account_id") == ""), "missing_account_id"),
        (~F.col("version").rlike("^[1-9][0-9]*$") | F.col("v").isNull(), "invalid_version"),
        (~F.col("amount_minor").rlike("^[0-9]+$") | F.col("amount").isNull(), "invalid_amount"),
        (F.col("ts").isNull(), "invalid_event_time"),
        (F.col("day").isNull() | ~F.col("settlement_date").rlike("^[0-9]{4}-[0-9]{2}-[0-9]{2}$"), "invalid_settlement_date"),
        (~F.col("currency").isin("USD", "EUR", "GBP"), "unsupported_currency"),
        (~F.col("status").isin("SETTLED", "VOID"), "invalid_status"),
    ]
    events = events.withColumn("reasons", F.filter(F.array(*[
        F.when(F.coalesce(condition, F.lit(True)), F.lit(reason))
        for condition, reason in rules
    ]), lambda x: x.isNotNull()))
    events = events.withColumn("payload_hash", F.sha2(F.to_json(F.struct(*FIELDS)), 256))
    # A reused event ID with different content is unsafe, even across separate files.
    variants = events.groupBy("event_id").agg(F.countDistinct("payload_hash").alias("variants"))
    return (events.join(variants, "event_id", "left")
            .withColumn("reasons", F.when(F.col("variants") > 1,
                         F.array_union("reasons", F.array(F.lit("event_id_conflict"))))
                        .otherwise(F.col("reasons"))))


def quarantine(classified):
    return classified.filter(F.size("reasons") > 0)


def silver_events(classified):
    # No arbitrary source-file selection: identical valid payloads project to exactly the same row.
    return classified.filter(F.size("reasons") == 0).select(*EVENT_COLS).distinct()


def silver_current(events):
    window = Window.partitionBy("transaction_id").orderBy(F.desc("v"), F.desc("ts"), F.desc("event_id"))
    return events.withColumn("rank", F.row_number().over(window)).filter("rank = 1").drop("rank")


def gold_settlement(current):
    return (current.filter("status = 'SETTLED'")
            .groupBy(F.col("day").alias("settlement_date"), "account_id", "currency")
            .agg(F.count("*").alias("transaction_count"),
                 F.sum(F.col("amount").cast("decimal(38,0)")).alias("amount_minor")))
