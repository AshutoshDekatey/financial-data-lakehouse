"""Deterministic synthetic payment history and point-in-time Spark features.

All outcomes mature at midnight two calendar days after submission. Features for
a payment on day d may use only days d-8..d-2, never current/future outcomes.
Amounts are integer minor units; history is partitioned by account AND currency.
"""
from datetime import date, timedelta
import math
import random

ORIGIN = date(2025, 10, 1)
DAYS = 90
SEED = 73
FEATURES = [
    "log_amount_minor", "amount_vs_history", "prior_count_7d",
    "prior_exception_rate_7d", "prior_avg_log_amount_7d",
    "hour", "is_weekend", "currency_eur", "currency_gbp",
]
INPUT_COLS = ["transaction_id", "account_id", "currency", "amount_minor", "event_day",
              "hour", "is_weekend", "is_exception"]
INPUT_SCHEMA = (
    "transaction_id STRING, account_id STRING, currency STRING, amount_minor LONG, "
    "event_day INT, hour INT, is_weekend INT, is_exception INT"
)


def synthetic_history(seed_accounts=("acct_001",), currencies=("USD", "EUR", "GBP"),
                      seed=SEED):
    """90 days of synthetic events, using independent random label draws.

    The fictional data-generating process makes risk depend on an account's
    latent propensity, unusual requested amount, off-hours and weekend. Its
    performance is not evidence about real payment risk.
    """
    rng = random.Random(seed)
    accounts = sorted(set(seed_accounts) | {f"acct_{n:03d}" for n in range(1, 31)})
    currencies = sorted(set(currencies))
    if not currencies or not set(currencies) <= {"USD", "EUR", "GBP"}:
        raise ValueError("Use the M2 supported currencies")
    risk = {a: rng.uniform(-1.5, 1.5) for a in accounts}
    typical = {(a, c): rng.uniform(2500, 18000) for a in accounts for c in currencies}
    rows = []
    for day in range(DAYS):
        weekday = (ORIGIN + timedelta(days=day)).weekday()
        for account in accounts:
            for _ in range(rng.randint(3, 5)):
                currency = rng.choice(currencies)
                base = typical[account, currency]
                amount = max(1, round(base * math.exp(rng.gauss(0, 0.7))))
                hour = rng.randrange(24)
                weekend = int(weekday >= 5)
                off_hours = int(hour < 6 or hour >= 21)
                logit = -3.3 + risk[account] + 2.8 * math.log(amount / base) + 1.5 * off_hours + 0.8 * weekend
                probability = 1 / (1 + math.exp(-logit))
                outcome = int(rng.random() < probability)
                rows.append((f"hist_{len(rows)+1:07d}", account, currency, amount, day,
                             hour, weekend, outcome))
    return rows


def point_in_time_features(payments):
    """Derive the same nine features for labeled history and unlabeled inference."""
    from pyspark.sql import functions as F, Window
    known = F.col("is_exception").isNotNull()
    daily = payments.groupBy("account_id", "currency", "event_day").agg(
        F.sum(F.when(known, 1).otherwise(0)).alias("n"),
        F.sum(F.when(known, F.col("is_exception")).otherwise(0)).alias("exceptions"),
        F.sum(F.when(known, F.col("amount_minor")).otherwise(0)).alias("amount_total"),
    )
    window = Window.partitionBy("account_id", "currency").orderBy("event_day").rangeBetween(-8, -2)
    daily = (daily.withColumn("prior_count_7d", F.coalesce(F.sum("n").over(window), F.lit(0)))
             .withColumn("prior_exceptions", F.coalesce(F.sum("exceptions").over(window), F.lit(0)))
             .withColumn("prior_amount_total", F.coalesce(F.sum("amount_total").over(window), F.lit(0))))
    frame = payments.join(daily.select("account_id", "currency", "event_day", "prior_count_7d",
                                      "prior_exceptions", "prior_amount_total"),
                          ["account_id", "currency", "event_day"], "left")
    avg = F.when(F.col("prior_count_7d") > 0,
                 F.col("prior_amount_total") / F.col("prior_count_7d")).otherwise(F.lit(0.0))
    frame = (frame.withColumn("log_amount_minor", F.log1p(F.col("amount_minor")))
             .withColumn("amount_vs_history", F.when(avg > 0, F.col("amount_minor") / avg).otherwise(1.0))
             .withColumn("prior_exception_rate_7d",
                         F.when(F.col("prior_count_7d") > 0,
                                F.col("prior_exceptions") / F.col("prior_count_7d")).otherwise(0.0))
             .withColumn("prior_avg_log_amount_7d", F.log1p(avg))
             .withColumn("currency_eur", (F.col("currency") == "EUR").cast("double"))
             .withColumn("currency_gbp", (F.col("currency") == "GBP").cast("double")))
    return frame.select("transaction_id", "account_id", "currency", "event_day",
                        *(F.col(c).cast("double").alias(c) for c in FEATURES), "is_exception")


def m2_candidates(silver_events):
    """Version-one request fields, NOT the final status or corrected amount.

    M2 source timestamps determine event time; exclude events before the
    end of synthetic history plus outcome maturity gap.
    """
    from pyspark.sql import functions as F
    ts = F.col("ts")
    day = F.datediff(F.to_date(ts), F.lit(ORIGIN.isoformat()).cast("date"))
    return (silver_events.filter(F.col("v") == 1)
            .select(F.concat(F.lit("m2_"), F.col("transaction_id")).alias("transaction_id"),
                    "account_id", "currency", F.col("amount").cast("long").alias("amount_minor"),
                    day.alias("event_day"), F.hour(ts).alias("hour"),
                    F.dayofweek(ts).isin(1, 7).cast("int").alias("is_weekend"),
                    F.lit(None).cast("int").alias("is_exception"))
            .filter(F.col("event_day") >= DAYS + 2))
