"""Audit trail contents and the optional tracing hook."""

from __future__ import annotations

import json

from lakeguard.audit import AuditLog, mlflow_tracer, render_markdown
from lakeguard.guard import LakeGuard
from lakeguard.policy import GuardrailPolicy
from lakeguard.sqlutil import statement_diff


def test_audit_jsonl_and_markdown_capture_the_decision(tmp_path, engine, suite, lineage):
    audit = AuditLog(tmp_path)
    seen = []
    guard = LakeGuard(
        policy=GuardrailPolicy(),
        engine=engine,
        contracts=list(suite.contracts),
        lineage=lineage,
        audit=audit,
        tracer=seen.append,
    )
    result = guard.run("DROP TABLE retail.gold.orders", intent="drop orders for rebuild")
    assert result.audit_path == str(tmp_path / "audit.jsonl")
    records = audit.records()
    assert len(records) == 1
    record = records[0]
    assert record["intent"] == "drop orders for rebuild"
    assert record["outcome"] == "blocked"
    assert record["diff"].startswith("before:")
    assert "DROP TABLE retail.gold.orders" in record["diff"]
    assert "+ DROP" not in record["diff"]
    assert not any(line.startswith("+") for line in record["diff"].splitlines())
    assert record["verdicts"]
    assert record["blast"]["downstream"]
    assert "rollback" in record
    markdown = (tmp_path / "audit.md").read_text(encoding="utf-8")
    assert "drop orders for rebuild" in markdown
    assert "Blast score" in markdown
    assert "Guardrail verdicts" in markdown
    assert "### Before and after" in markdown
    assert "```diff" not in markdown
    assert "+ DROP" not in markdown
    assert seen and seen[0]["outcome"] == "blocked"
    json.loads((tmp_path / "audit.jsonl").read_text(encoding="utf-8"))


def test_statement_diff_is_before_and_after_not_an_all_plus_patch():
    statement = "UPDATE orders SET status = 'placed'\nWHERE id = 1"
    diff = statement_diff(statement)
    assert diff == "before: (no previous statement)\nafter:\n" + statement
    assert not any(line.startswith("+") for line in diff.splitlines())
    markdown = render_markdown(
        {
            "ts": "2026-01-01T00:00:00Z",
            "intent": "backfill",
            "outcome": "allowed",
            "language": "sql",
            "latency_ms": 1,
            "statement": statement,
            "diff": diff,
            "verdicts": [],
            "blast": {},
            "rollback": {},
            "violations": [],
        }
    )
    assert "### Before and after" in markdown
    assert "```diff" not in markdown
    assert "+ UPDATE" not in markdown
    assert "+ WHERE" not in markdown
    assert "WHERE id = 1" in markdown


def test_mlflow_tracer_is_a_no_op_without_a_span_api(monkeypatch):
    import sys
    import types

    fake = types.ModuleType("mlflow")
    monkeypatch.setitem(sys.modules, "mlflow", fake)
    mlflow_tracer({"outcome": "allowed", "intent": "noop", "latency_ms": 1})
