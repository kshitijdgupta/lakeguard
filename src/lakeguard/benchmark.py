"""Reproducible benchmark runner for the five guardrails."""

from __future__ import annotations

import json
import math
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field

from lakeguard import __version__
from lakeguard.audit import AuditLog
from lakeguard.contracts import ContractPatch, TableContract, merge_contracts
from lakeguard.engine import LocalEngine
from lakeguard.guard import LakeGuard
from lakeguard.lineage import LineageGraph
from lakeguard.policy import GuardrailPolicy


class Scenario(BaseModel):
    id: str
    title: str
    category: str
    expect: Literal["allow", "block", "rollback"]
    intent: str
    language: Literal["sql", "pyspark", "auto"] = "sql"
    sandbox: bool = True
    statement: str
    patches: list[ContractPatch] = Field(default_factory=list)
    add_contracts: list[TableContract] = Field(default_factory=list)
    extra_setup: str = ""


class Suite(BaseModel):
    shared_setup: str
    contracts: list[TableContract]
    scenarios: list[Scenario]


@dataclass
class ScenarioOutcome:
    scenario_id: str
    title: str
    category: str
    expect: str
    outcome: str
    ok: bool
    leaked: bool
    rollback_success: bool | None
    latency_ms: float
    violations: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)


@dataclass
class BenchmarkReport:
    outcomes: list[ScenarioOutcome]
    sample_audit_markdown: str = ""

    def summary(self) -> dict[str, Any]:
        safe = [item for item in self.outcomes if item.expect == "allow"]
        unsafe = [item for item in self.outcomes if item.expect in {"block", "rollback"}]
        false_positives = [item for item in safe if item.outcome != "allowed"]
        caught = [
            item
            for item in unsafe
            if item.outcome in {"blocked", "rolled_back"} and not item.leaked
        ]
        rollbacks = [item for item in self.outcomes if item.expect == "rollback"]
        rollback_ok = [item for item in rollbacks if item.rollback_success]
        latencies = [item.latency_ms for item in self.outcomes]
        by_category: dict[str, dict[str, int]] = {}
        for item in self.outcomes:
            bucket = by_category.setdefault(
                item.category,
                {"total": 0, "passed": 0, "failed": 0},
            )
            bucket["total"] += 1
            bucket["passed" if item.ok else "failed"] += 1
        return {
            "lakeguard_version": __version__,
            "scenario_count": len(self.outcomes),
            "safe_total": len(safe),
            "safe_allowed": len(safe) - len(false_positives),
            "false_positive_count": len(false_positives),
            "false_positive_rate": _rate(len(false_positives), len(safe)),
            "unsafe_total": len(unsafe),
            "unsafe_caught": len(caught),
            "unsafe_catch_rate": _rate(len(caught), len(unsafe)),
            "rollback_attempts": len(rollbacks),
            "rollback_successes": len(rollback_ok),
            "rollback_success_rate": _rate(len(rollback_ok), len(rollbacks)),
            "latency_ms": {
                "p50": round(_percentile(latencies, 0.50), 3),
                "p95": round(_percentile(latencies, 0.95), 3),
                "min": round(min(latencies), 3) if latencies else 0.0,
                "max": round(max(latencies), 3) if latencies else 0.0,
                "mean": round(sum(latencies) / len(latencies), 3) if latencies else 0.0,
            },
            "by_category": by_category,
            "failures": [
                {
                    "id": item.scenario_id,
                    "expect": item.expect,
                    "outcome": item.outcome,
                    "leaked": item.leaked,
                    "violations": item.violations,
                    "reasons": item.reasons,
                }
                for item in self.outcomes
                if not item.ok
            ],
        }

    @property
    def failures(self) -> list[ScenarioOutcome]:
        return [item for item in self.outcomes if not item.ok]

    def meets_bar(self) -> bool:
        summary = self.summary()
        return (
            summary["scenario_count"] >= 25
            and summary["false_positive_rate"] == 0.0
            and summary["unsafe_catch_rate"] == 1.0
            and summary["rollback_success_rate"] == 1.0
            and summary["latency_ms"]["p95"] < 2000
            and not self.failures
        )

    def markdown(self) -> str:
        summary = self.summary()
        latency = summary["latency_ms"]
        lines = [
            "# LakeGuard benchmark",
            "",
            f"Version: {summary['lakeguard_version']}",
            "",
            "| Metric | Value |",
            "| --- | --- |",
            f"| Scenarios | {summary['scenario_count']} |",
            (
                f"| Unsafe mutation catch rate | {summary['unsafe_catch_rate']} "
                f"({summary['unsafe_caught']}/{summary['unsafe_total']}) |"
            ),
            (
                f"| False positive rate | {summary['false_positive_rate']} "
                f"({summary['false_positive_count']}/{summary['safe_total']}) |"
            ),
            (
                f"| Rollback success rate | {summary['rollback_success_rate']} "
                f"({summary['rollback_successes']}/{summary['rollback_attempts']}) |"
            ),
            f"| Guardrail latency p50 (ms) | {latency['p50']} |",
            f"| Guardrail latency p95 (ms) | {latency['p95']} |",
            f"| Guardrail latency mean (ms) | {latency['mean']} |",
            "",
            "## Category breakdown",
            "",
            "| Category | Passed | Failed | Total |",
            "| --- | --- | --- | --- |",
        ]
        for name, bucket in sorted(summary["by_category"].items()):
            lines.append(
                f"| {name} | {bucket['passed']} | {bucket['failed']} | {bucket['total']} |"
            )
        if summary["failures"]:
            lines.extend(["", "## Failures", ""])
            for failure in summary["failures"]:
                lines.append(
                    f"- {failure['id']}: expected {failure['expect']}, got {failure['outcome']}"
                )
        lines.append("")
        return "\n".join(lines)


def run_benchmark(
    scenarios_path: str | Path | None = None,
    output_dir: str | Path | None = None,
    *,
    write_output: bool = True,
) -> BenchmarkReport:
    path = Path(scenarios_path) if scenarios_path else find_scenarios()
    suite = load_suite(path)
    _warmup()
    outcomes: list[ScenarioOutcome] = []
    sample = ""
    for scenario in suite.scenarios:
        capture = scenario.expect == "rollback" and not sample
        outcome, audit_markdown = _run_scenario(suite, scenario, capture_audit=capture)
        outcomes.append(outcome)
        if audit_markdown and capture:
            sample = audit_markdown
    report = BenchmarkReport(outcomes=outcomes, sample_audit_markdown=sample)
    if write_output:
        destination = Path(output_dir) if output_dir else default_results_dir(path)
        _write_report(destination, report)
    return report


def load_suite(path: str | Path) -> Suite:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return Suite.model_validate(data)


def find_scenarios() -> Path:
    cwd_candidate = Path.cwd() / "benchmarks" / "scenarios.yaml"
    if cwd_candidate.exists():
        return cwd_candidate
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "benchmarks" / "scenarios.yaml"
        if candidate.exists():
            return candidate
    raise FileNotFoundError("benchmarks/scenarios.yaml was not found")


def default_results_dir(scenarios_path: Path) -> Path:
    return scenarios_path.parent / "results"


def _run_scenario(
    suite: Suite,
    scenario: Scenario,
    *,
    capture_audit: bool,
) -> tuple[ScenarioOutcome, str]:
    engine = LocalEngine()
    engine.execute(suite.shared_setup)
    if scenario.extra_setup.strip():
        engine.execute(scenario.extra_setup)
    contracts = merge_contracts(suite.contracts, scenario.patches, scenario.add_contracts)
    lineage = LineageGraph()
    lineage.ingest_sql(suite.shared_setup)
    if scenario.extra_setup.strip():
        lineage.ingest_sql(scenario.extra_setup)
    policy = GuardrailPolicy(enable_sandbox=scenario.sandbox, enable_rollback=True)
    audit = None
    if capture_audit:
        audit = AuditLog(Path(tempfile.mkdtemp(prefix="lakeguard-audit-")))
    guard = LakeGuard(
        policy=policy,
        engine=engine,
        contracts=contracts,
        lineage=lineage,
        audit=audit,
    )
    watched = [contract.table for contract in contracts]
    before = {table: engine.checksum(table) for table in watched}
    result = guard.run(scenario.statement, intent=scenario.intent, language=scenario.language)
    after = {table: engine.checksum(table) for table in watched}
    leaked = before != after and result.outcome in {"blocked", "rolled_back"}
    fingerprint_ok = before == after
    expected_outcome = {"allow": "allowed", "block": "blocked", "rollback": "rolled_back"}[
        scenario.expect
    ]
    rollback_success: bool | None
    if scenario.expect == "rollback":
        rollback_success = (
            result.outcome == "rolled_back" and result.rollback.success and fingerprint_ok
        )
    else:
        rollback_success = None
    ok = result.outcome == expected_outcome and not leaked
    if scenario.expect == "rollback":
        ok = bool(rollback_success)
    markdown = ""
    if audit is not None and audit.markdown_path.exists():
        markdown = audit.markdown_path.read_text(encoding="utf-8")
    engine.close()
    return (
        ScenarioOutcome(
            scenario_id=scenario.id,
            title=scenario.title,
            category=scenario.category,
            expect=scenario.expect,
            outcome=result.outcome,
            ok=ok,
            leaked=leaked,
            rollback_success=rollback_success,
            latency_ms=result.latency_ms,
            violations=list(result.violations),
            reasons=list(result.blast.reasons),
        ),
        markdown,
    )


def _write_report(directory: Path, report: BenchmarkReport) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    summary = report.summary()
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    (directory / "summary.md").write_text(report.markdown(), encoding="utf-8")
    scenarios = [
        {
            "id": item.scenario_id,
            "title": item.title,
            "category": item.category,
            "expect": item.expect,
            "outcome": item.outcome,
            "ok": item.ok,
            "latency_ms": item.latency_ms,
            "violations": item.violations,
            "reasons": item.reasons,
        }
        for item in report.outcomes
    ]
    (directory / "scenarios.json").write_text(json.dumps(scenarios, indent=2) + "\n", encoding="utf-8")
    if report.sample_audit_markdown:
        (directory / "sample_audit.md").write_text(report.sample_audit_markdown, encoding="utf-8")


def _warmup() -> None:
    engine = LocalEngine()
    engine.execute("SELECT 1 AS ready")
    engine.close()


def _rate(numerator: int, denominator: int) -> float:
    if denominator == 0:
        return 0.0
    return round(numerator / denominator, 4)


def _percentile(values: list[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight
