"""JSONL and Markdown audit trails, with an optional MLflow Tracing hook."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

Tracer = Callable[[dict[str, Any]], None]


class AuditLog:
    """Append-only audit sink. One JSON object per line, plus a Markdown twin."""

    def __init__(self, directory: str | Path, tracer: Tracer | None = None) -> None:
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.jsonl_path = self.directory / "audit.jsonl"
        self.markdown_path = self.directory / "audit.md"
        self.tracer = tracer

    def emit(self, event: dict[str, Any]) -> dict[str, Any]:
        payload = dict(event)
        payload.setdefault("ts", utc_now())
        with self.jsonl_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, default=str, sort_keys=True) + "\n")
        with self.markdown_path.open("a", encoding="utf-8") as handle:
            handle.write(render_markdown(payload))
        if self.tracer is not None:
            self.tracer(payload)
        return payload

    def records(self) -> list[dict[str, Any]]:
        if not self.jsonl_path.exists():
            return []
        records = []
        for line in self.jsonl_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                records.append(json.loads(line))
        return records


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def render_markdown(event: dict[str, Any]) -> str:
    verdicts = event.get("verdicts") or []
    verdict_lines = "\n".join(
        f"- {item.get('name')}: {item.get('status')} ({item.get('detail')})" for item in verdicts
    )
    blast = event.get("blast") or {}
    rollback = event.get("rollback") or {}
    delta_sql = "\n".join(rollback.get("delta_sql") or []) or "(none)"
    downstream = ", ".join(blast.get("downstream") or []) or "none"
    reasons = "; ".join(blast.get("reasons") or []) or "none"
    violations = "\n".join(f"- {item}" for item in event.get("violations") or []) or "- none"
    return (
        f"## {event.get('ts', '')}\n\n"
        f"- Intent: {event.get('intent', '')}\n"
        f"- Outcome: {event.get('outcome', '')}\n"
        f"- Language: {event.get('language', '')}\n"
        f"- Latency ms: {event.get('latency_ms', '')}\n"
        f"- Blast score: {blast.get('score', 0)}\n"
        f"- Downstream: {downstream}\n"
        f"- Blast reasons: {reasons}\n\n"
        f"### Proposal\n\n"
        f"```sql\n{event.get('statement', '').strip()}\n```\n\n"
        f"### Before and after\n\n"
        f"```text\n{event.get('diff', '').strip()}\n```\n\n"
        f"### Guardrail verdicts\n\n"
        f"{verdict_lines}\n\n"
        f"### Violations\n\n"
        f"{violations}\n\n"
        f"### Rollback trace\n\n"
        f"- Attempted: {rollback.get('attempted', False)}\n"
        f"- Success: {rollback.get('success', False)}\n"
        f"- Versions: {rollback.get('versions', {})}\n\n"
        f"```sql\n{delta_sql}\n```\n\n"
    )


def mlflow_tracer(event: dict[str, Any]) -> None:
    """Best-effort MLflow span. Missing mlflow or tracing API is a no-op."""

    try:
        import mlflow
    except ImportError:
        return
    start_span = getattr(mlflow, "start_span", None)
    if start_span is None:
        return
    try:
        with start_span(name="lakeguard.run") as span:
            set_attribute = getattr(span, "set_attribute", None)
            if set_attribute is None:
                return
            set_attribute("lakeguard.outcome", str(event.get("outcome", "")))
            set_attribute("lakeguard.intent", str(event.get("intent", "")))
            set_attribute("lakeguard.latency_ms", float(event.get("latency_ms") or 0))
    except Exception:
        return


def build_tracer(enabled: bool, custom: Tracer | None = None) -> Tracer | None:
    if custom is not None:
        return custom
    if not enabled:
        return None
    return mlflow_tracer
