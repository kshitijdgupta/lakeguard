"""CLI commands used by the quickstart."""

from __future__ import annotations

import json
from pathlib import Path

from lakeguard.cli import main

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"


def test_check_blocks_drop_and_run_applies_backfill(tmp_path):
    warehouse = tmp_path / "lake.duckdb"
    audit = tmp_path / "audit"
    drop = main(
        [
            "check",
            "--sql-file",
            str(EXAMPLES / "sql" / "drop_orders.sql"),
            "--setup",
            str(EXAMPLES / "setup.sql"),
            "--contract",
            str(EXAMPLES / "contracts" / "orders.yaml"),
            "--lineage",
            str(EXAMPLES / "lineage.yaml"),
            "--warehouse",
            str(warehouse),
            "--intent",
            "drop orders",
            "--json",
        ]
    )
    assert drop == 2

    applied = main(
        [
            "run",
            "--sql-file",
            str(EXAMPLES / "sql" / "backfill_status.sql"),
            "--setup",
            str(EXAMPLES / "setup.sql"),
            "--contract",
            str(EXAMPLES / "contracts" / "orders.yaml"),
            "--lineage",
            str(EXAMPLES / "lineage.yaml"),
            "--policy",
            str(EXAMPLES / "policy.yaml"),
            "--warehouse",
            str(tmp_path / "applied.duckdb"),
            "--audit-dir",
            str(audit),
            "--intent",
            "backfill null order status",
            "--json",
        ]
    )
    assert applied == 0
    records = [json.loads(line) for line in (audit / "audit.jsonl").read_text().splitlines()]
    assert records[0]["outcome"] == "allowed"
    assert "backfill null order status" in (audit / "audit.md").read_text()

    rolled = main(
        [
            "run",
            "--no-sandbox",
            "--sql-file",
            str(EXAMPLES / "sql" / "negative_amount.sql"),
            "--setup",
            str(EXAMPLES / "setup.sql"),
            "--contract",
            str(EXAMPLES / "contracts" / "orders.yaml"),
            "--warehouse",
            str(tmp_path / "rollback.duckdb"),
            "--intent",
            "sign error",
        ]
    )
    assert rolled == 2

    listed = main(["audit", "--dir", str(audit), "--limit", "5"])
    assert listed == 0


def test_benchmark_check_meets_the_bar():
    assert main(["benchmark", "--check"]) == 0
