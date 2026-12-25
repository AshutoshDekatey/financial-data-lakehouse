"""Small deterministic acceptance scenario; no customer data or cloud credentials."""
import json

from .generate import fixtures

STAGES = ("batch1", "batch2", "batch3", "replay")
FILE_NAMES = ("batch_01.jsonl", "batch_02.jsonl", "batch_03.jsonl")


def stage_payloads():
    first, second = fixtures()
    third = [first[0], "{broken",
             first[0] | {"event_id": "e6", "transaction_id": "t4",
                         "currency": "EUR", "amount_minor": "4500"}]
    return {name: "".join((row if isinstance(row, str) else json.dumps(row, sort_keys=True)) + "\n"
                          for row in rows)
            for name, rows in zip(FILE_NAMES, (first, second, third))}


def stage_files(stage):
    if stage not in STAGES:
        raise ValueError(f"Choose one of {STAGES}")
    index = min(STAGES.index(stage), 2)
    return FILE_NAMES[:index + 1]


def expected(stage):
    stage_files(stage)
    groups = [("2026-01-02", "acct_001", "USD", 2, 12500)]
    counts = dict(bronze=5, quarantine=2, silver_events=2, silver_current=2, gold_settlement=1)
    if stage != "batch1":
        groups = [("2026-01-01", "acct_001", "USD", 1, 3000),
                  ("2026-01-02", "acct_001", "USD", 1, 12000)]
        counts = dict(bronze=9, quarantine=2, silver_events=5, silver_current=3, gold_settlement=2)
    if stage in ("batch3", "replay"):
        groups.append(("2026-01-02", "acct_001", "EUR", 1, 4500))
        counts = dict(bronze=12, quarantine=3, silver_events=6, silver_current=4, gold_settlement=3)
    return counts, sorted(groups)


def verify(pipeline, stage):
    want_counts, want_groups = expected(stage)
    counts = {name: pipeline.table(name).count() for name in want_counts}
    gold = sorted((str(r.settlement_date), r.account_id, r.currency,
                   int(r.transaction_count), int(r.amount_minor))
                  for r in pipeline.table("gold_settlement").collect())
    reconciliation = pipeline.reconcile()
    assert counts == want_counts, (counts, want_counts)
    assert gold == want_groups, (gold, want_groups)
    assert reconciliation["matches"], reconciliation
    if stage in ("batch3", "replay"):
        bad = pipeline.table("quarantine").filter("raw_json = '{broken'").select("reasons").collect()
        assert len(bad) == 1 and "malformed_json" in bad[0].reasons, bad
    return {"stage": stage, "counts": counts, "gold": gold, "reconciliation": reconciliation,
            "status": "PASS"}
