"""Audit trail contents and the optional tracing hook."""

from __future__ import annotations

import json

from lakeguard.audit import AuditLog, mlflow_tracer
from lakeguard.guard import LakeGuard
from lakeguard.policy import GuardrailPolicy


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
    assert record["diff"].startswith("--- target")
    assert record["verdicts"]
    assert record["blast"]["downstream"]
    assert "rollback" in record
    markdown = (tmp_path / "audit.md").read_text(encoding="utf-8")
    assert "drop orders for rebuild" in markdown
    assert "Blast score" in markdown
    assert "Guardrail verdicts" in markdown
    assert seen and seen[0]["outcome"] == "blocked"
    json.loads((tmp_path / "audit.jsonl").read_text(encoding="utf-8"))


def test_mlflow_tracer_is_a_no_op_without_a_span_api(monkeypatch):
    import sys
    import types

    fake = types.ModuleType("mlflow")
    monkeypatch.setitem(sys.modules, "mlflow", fake)
    mlflow_tracer({"outcome": "allowed", "intent": "noop", "latency_ms": 1})
