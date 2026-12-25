"""Deterministic M2 acceptance fixtures, isolated names and independent reconciliation."""
import json
from .milestone1 import stage_payloads, expected
from .generate import fixtures
import re

STAGES = ("initial", "backfill", "replay")
TABLES = ("bronze", "classified", "quarantine", "silver_events", "silver_current", "gold_settlement")
BACKFILL = "batch_04_backfill.jsonl"


def identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Use a simple SQL identifier: {value!r}")
    return value


def volume_path(value):
    parts = value.rstrip("/").split("/")
    if len(parts) != 5 or parts[:2] != ["", "Volumes"]:
        raise ValueError("Use /Volumes/<catalog>/<schema>/<volume>")
    for part in parts[2:]:
        identifier(part)
    return "/".join(parts)


def target_schema(run_id):
    return "fi_m2_" + identifier(run_id)


def landing_path(volume, run_id):
    return f"{volume_path(volume)}/financial_intelligence/m2/{identifier(run_id)}/landing"


def payloads():
    base = fixtures()[0][0]
    # Correct a prior-day settlement and insert another event from the preceding year.
    rows = [
        base | {"event_id": "e7", "transaction_id": "t3", "version": "2",
                "amount_minor": "3500", "settlement_date": "2026-01-01"},
        base | {"event_id": "e8", "transaction_id": "t5", "currency": "GBP",
                "amount_minor": "700", "event_time": "2025-12-31T23:59:00Z",
                "settlement_date": "2025-12-31"},
    ]
    return stage_payloads() | {BACKFILL: "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows)}


def planned_files(stage, existing):
    """Return missing immutable input files; reject out-of-order or unknown inputs."""
    if stage not in STAGES:
        raise ValueError(f"Unknown stage: {stage}")
    known = set(payloads())
    initial = known - {BACKFILL}
    wanted = initial if stage == "initial" else known
    existing = set(existing)
    if not existing <= wanted:
        raise ValueError(f"Unexpected or future input files: {existing - wanted}")
    required = set() if stage == "initial" else (initial if stage == "backfill" else known)
    if not required <= existing:
        raise ValueError(f"Run prior stages first; missing {required - existing}")
    return sorted(wanted - existing)


def expected_m2(stage):
    if stage not in STAGES:
        raise ValueError(f"Unknown stage: {stage}")
    counts, groups = expected("batch3")
    counts = counts | {"classified": counts["bronze"]}
    if stage != "initial":
        counts = counts | {"bronze": 14, "classified": 14, "silver_events": 8,
                           "silver_current": 5, "gold_settlement": 4}
        groups = [g for g in groups if g[0] != "2026-01-01"]
        groups += [("2026-01-01", "acct_001", "USD", 1, 3500),
                   ("2025-12-31", "acct_001", "GBP", 1, 700)]
    return counts, sorted(groups)


def reconcile(current, actual):
    """Independent grouped recomputation; two-way exceptAll detects incorrect or extra groups."""
    from pyspark.sql import functions as F
    want = (current.filter("status = 'SETTLED'")
            .groupBy(F.col("day").alias("settlement_date"), "account_id", "currency")
            .agg(F.count("*").alias("transaction_count"),
                 F.sum(F.col("amount").cast("decimal(38,0)")).alias("amount_minor")))
    columns = ["settlement_date", "account_id", "currency", "transaction_count", "amount_minor"]
    actual, want = actual.select(*columns), want.select(*columns)
    missing, extra = want.exceptAll(actual).count(), actual.exceptAll(want).count()
    return {"matches": missing == 0 and extra == 0, "missing_or_incorrect_groups": missing,
            "unexpected_or_incorrect_groups": extra}


def verify(table, stage):
    want_counts, want_groups = expected_m2(stage)
    counts = {name: table(name).count() for name in want_counts}
    gold = sorted((str(r.settlement_date), r.account_id, r.currency,
                   int(r.transaction_count), int(r.amount_minor))
                  for r in table("gold_settlement").collect())
    check = reconcile(table("silver_current"), table("gold_settlement"))
    assert counts == want_counts, (counts, want_counts)
    assert gold == want_groups, (gold, want_groups)
    assert check["matches"], check
    bad = table("quarantine").filter("raw_json = '{broken'").select("reasons").collect()
    assert len(bad) == 1 and "malformed_json" in bad[0].reasons, bad
    return {"stage": stage, "counts": counts, "gold": gold, "reconciliation": check, "status": "PASS"}
