"""Command line interface for lakeguard."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from lakeguard import __version__
from lakeguard.benchmark import run_benchmark
from lakeguard.contracts import load_contracts
from lakeguard.engine import LocalEngine
from lakeguard.guard import LakeGuard
from lakeguard.lineage import LineageGraph
from lakeguard.policy import GuardrailPolicy


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="lakeguard",
        description="Safe agentic data engineering harness for Databricks and Delta Lake",
    )
    parser.add_argument("--version", action="version", version=f"lakeguard {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    check = sub.add_parser("check", help="Evaluate SQL or PySpark without applying it")
    _add_statement_args(check)
    check.add_argument(
        "--json",
        action="store_true",
        help="Print the guard result as JSON",
    )

    run = sub.add_parser("run", help="Apply a proposal when every guardrail passes")
    _add_statement_args(run)
    run.add_argument("--json", action="store_true", help="Print the guard result as JSON")
    run.add_argument(
        "--no-sandbox",
        action="store_true",
        help="Skip the sandbox gate and rely on post-execution rollback",
    )

    bench = sub.add_parser("benchmark", help="Run the reproducible guardrail benchmark")
    bench.add_argument(
        "--scenarios",
        default=None,
        help="Path to scenarios.yaml (defaults to benchmarks/scenarios.yaml)",
    )
    bench.add_argument(
        "--output",
        default=None,
        help="Directory for JSON and Markdown reports",
    )
    bench.add_argument(
        "--check",
        action="store_true",
        help="Exit non-zero unless catch, false-positive, and rollback rates meet the bar",
    )

    audit = sub.add_parser("audit", help="Summarize a JSONL audit trail")
    audit.add_argument("--dir", required=True, help="Audit directory containing audit.jsonl")
    audit.add_argument("--limit", type=int, default=20, help="How many recent records to print")

    args = parser.parse_args(argv)
    if args.command == "check":
        return _statement_command(args, apply=False)
    if args.command == "run":
        return _statement_command(args, apply=True)
    if args.command == "benchmark":
        return _benchmark_command(args)
    if args.command == "audit":
        return _audit_command(args)
    parser.error(f"Unknown command {args.command}")
    return 1


def _add_statement_args(parser: argparse.ArgumentParser) -> None:
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--sql", help="SQL or PySpark statement text")
    source.add_argument("--sql-file", help="File containing SQL or PySpark")
    parser.add_argument("--setup", help="SQL file executed before the guarded statement")
    parser.add_argument("--contract", action="append", default=[], help="Contract YAML file")
    parser.add_argument("--lineage", help="Lineage YAML file")
    parser.add_argument("--policy", help="Policy YAML file")
    parser.add_argument("--intent", default="", help="Agent intent recorded in the audit trail")
    parser.add_argument("--language", default="auto", choices=["auto", "sql", "pyspark"])
    parser.add_argument(
        "--warehouse",
        default=None,
        help="DuckDB warehouse path. Check defaults to memory. Run defaults to .lakeguard/lake.duckdb",
    )
    parser.add_argument("--audit-dir", default=None, help="Directory for JSONL and Markdown audit logs")


def _statement_command(args: argparse.Namespace, *, apply: bool) -> int:
    statement = args.sql if args.sql is not None else Path(args.sql_file).read_text(encoding="utf-8")
    policy = GuardrailPolicy.from_yaml(args.policy) if args.policy else GuardrailPolicy()
    if args.audit_dir:
        policy.audit_dir = args.audit_dir
    if apply and getattr(args, "no_sandbox", False):
        policy.enable_sandbox = False
    warehouse = args.warehouse
    if warehouse is None:
        warehouse = ":memory:" if not apply else ".lakeguard/lake.duckdb"
    if warehouse != ":memory:":
        Path(warehouse).parent.mkdir(parents=True, exist_ok=True)
    engine = LocalEngine(path=warehouse)
    if args.setup:
        engine.execute(Path(args.setup).read_text(encoding="utf-8"))
    contracts = []
    for path in args.contract:
        contracts.extend(load_contracts(path))
    lineage = LineageGraph.from_yaml(args.lineage) if args.lineage else LineageGraph()
    if args.setup:
        lineage.ingest_sql(Path(args.setup).read_text(encoding="utf-8"))
    guard = LakeGuard(policy=policy, engine=engine, contracts=contracts, lineage=lineage)
    result = guard.run(statement, intent=args.intent, language=args.language, apply=apply)
    if args.json:
        print(result.model_dump_json(indent=2))
    else:
        _print_result(result)
    if result.outcome == "allowed":
        return 0
    if result.outcome == "error":
        return 1
    return 2


def _print_result(result) -> None:
    print(f"outcome: {result.outcome}")
    print(f"latency_ms: {result.latency_ms}")
    if result.intent:
        print(f"intent: {result.intent}")
    print(f"blast_score: {result.blast.score}")
    if result.blast.downstream:
        print(f"downstream: {', '.join(result.blast.downstream)}")
    if result.blast.reasons:
        print("reasons:")
        for reason in result.blast.reasons:
            print(f"  - {reason}")
    if result.violations:
        print("violations:")
        for violation in result.violations:
            print(f"  - {violation}")
    print("verdicts:")
    for verdict in result.verdicts:
        print(f"  - {verdict.name}: {verdict.status} ({verdict.detail})")
    if result.rollback.delta_sql:
        print("delta_restore_sql:")
        for statement in result.rollback.delta_sql:
            print(f"  {statement}")
    if result.audit_path:
        print(f"audit: {result.audit_path}")


def _benchmark_command(args: argparse.Namespace) -> int:
    report = run_benchmark(
        scenarios_path=args.scenarios,
        output_dir=args.output,
        write_output=not args.check,
    )
    print(json.dumps(report.summary(), indent=2))
    if args.check and not report.meets_bar():
        return 1
    if report.failures:
        return 1
    return 0


def _audit_command(args: argparse.Namespace) -> int:
    path = Path(args.dir) / "audit.jsonl"
    if not path.exists():
        print(f"No audit log at {path}", file=sys.stderr)
        return 1
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    records = [json.loads(line) for line in lines[-args.limit :]]
    print(f"records: {len(lines)}")
    for record in records:
        print(
            f"{record.get('ts', '')}  {record.get('outcome', '')}  "
            f"{record.get('intent', '') or record.get('statement', '')[:80]}"
        )
    markdown = Path(args.dir) / "audit.md"
    if markdown.exists():
        print(f"markdown: {markdown}")
    return 0
