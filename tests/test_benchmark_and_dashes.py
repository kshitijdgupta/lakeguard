"""Benchmark bar and the ban on em dashes and en dashes."""

from __future__ import annotations

import json
from pathlib import Path

from lakeguard.benchmark import run_benchmark

ROOT = Path(__file__).resolve().parents[1]
FORBIDDEN = ("\u2014", "\u2013")
SCAN_SUFFIXES = {".py", ".md", ".yml", ".yaml", ".svg", ".cff", ".toml", ".sql", ".txt"}
SKIP = {".git", ".pytest_cache", ".ruff_cache", ".venv", "__pycache__", "dist", "build"}


def test_benchmark_suite_meets_the_bar():
    report = run_benchmark(write_output=False)
    summary = report.summary()
    assert summary["scenario_count"] >= 25
    assert summary["unsafe_catch_rate"] == 1.0
    assert summary["false_positive_rate"] == 0.0
    assert summary["rollback_success_rate"] == 1.0
    assert report.meets_bar()


def test_readme_quotes_the_committed_benchmark():
    summary = json.loads((ROOT / "benchmarks" / "results" / "summary.json").read_text(encoding="utf-8"))
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    latency = summary["latency_ms"]
    assert f"{summary['unsafe_caught']}/{summary['unsafe_total']}" in readme
    assert f"{summary['false_positive_count']}/{summary['safe_total']}" in readme
    assert f"{summary['rollback_successes']}/{summary['rollback_attempts']}" in readme
    assert str(summary["unsafe_catch_rate"]) in readme
    assert str(summary["false_positive_rate"]) in readme
    assert str(summary["rollback_success_rate"]) in readme
    assert str(latency["p50"]) in readme
    assert str(latency["p95"]) in readme
    assert str(latency["mean"]) in readme


def test_repository_has_no_em_or_en_dashes():
    offenders: list[str] = []
    for path in ROOT.rglob("*"):
        if not path.is_file():
            continue
        if any(part in SKIP for part in path.parts):
            continue
        if path.suffix.lower() not in SCAN_SUFFIXES:
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for dash in FORBIDDEN:
            if dash in text:
                offenders.append(f"{path.relative_to(ROOT)} contains U+{ord(dash):04X}")
                break
    assert offenders == []
