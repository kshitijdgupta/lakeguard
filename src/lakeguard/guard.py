"""LakeGuard orchestration: the five guardrails around one proposal."""

from __future__ import annotations

import time
from collections.abc import Callable
from functools import wraps
from typing import Any

from lakeguard.analyze import StaticAnalysis, analyze_sql
from lakeguard.audit import AuditLog, build_tracer
from lakeguard.contracts import (
    TableContract,
    validate_contracts,
)
from lakeguard.databricks import restore_table_sql
from lakeguard.engine import LocalEngine, sandbox_name
from lakeguard.lineage import LineageGraph
from lakeguard.models import BlastSummary, GuardrailVerdict, GuardResult, RollbackTrace
from lakeguard.policy import GuardrailPolicy
from lakeguard.pyspark import proposal_from_code
from lakeguard.sqlutil import iter_tables, logical_name, parse_sql, statement_diff


class GuardrailViolation(RuntimeError):
    """Raised by @guarded_pipeline when a proposal is not allowed."""

    def __init__(self, result: GuardResult) -> None:
        self.result = result
        reasons = result.blast.reasons or result.violations or [result.outcome]
        super().__init__(f"LakeGuard {result.outcome}: {'; '.join(reasons)}")


class LakeGuard:
    """Enforce schema contracts, sandbox dry-runs, blast radius, rollback, and audit."""

    def __init__(
        self,
        policy: GuardrailPolicy | None = None,
        engine: Any | None = None,
        contracts: list[TableContract] | None = None,
        lineage: LineageGraph | None = None,
        audit: AuditLog | None = None,
        tracer: Callable[[dict], None] | None = None,
    ) -> None:
        self.policy = policy or GuardrailPolicy()
        self.engine = engine if engine is not None else LocalEngine()
        self.contracts = list(contracts or [])
        self.lineage = lineage or LineageGraph()
        self.tracer = tracer
        if audit is not None:
            self.audit = audit
        elif self.policy.audit_dir:
            self.audit = AuditLog(
                self.policy.audit_dir,
                tracer=build_tracer(self.policy.mlflow_tracing, tracer),
            )
        else:
            self.audit = None

    def check(self, statement: str, *, intent: str = "", language: str = "auto") -> GuardResult:
        """Evaluate a proposal without applying it to the target tables."""

        return self.run(statement, intent=intent, language=language, apply=False)

    def run(
        self,
        statement: str,
        *,
        intent: str = "",
        language: str = "auto",
        apply: bool = True,
    ) -> GuardResult:
        started = time.perf_counter()
        proposal = proposal_from_code(statement, language=language)
        sql = proposal.sql
        diff = statement_diff(sql)
        try:
            result = self._run_proposal(
                sql,
                intent=intent,
                language=proposal.language,
                diff=diff,
                dropped=proposal.dropped_columns,
                apply=apply,
            )
        except Exception as exc:  # noqa: BLE001 - last-resort guard so callers get a result
            result = self._error_result(
                sql,
                intent=intent,
                language=proposal.language,
                diff=diff,
                detail=str(exc),
            )
        result.latency_ms = round((time.perf_counter() - started) * 1000, 3)
        self._emit(result)
        return result

    def _run_proposal(
        self,
        sql: str,
        *,
        intent: str,
        language: str,
        diff: str,
        dropped: list[tuple[str, str]],
        apply: bool,
    ) -> GuardResult:
        self._bind_partitions(include_sandbox=False)
        existing = self._existing_contract_tables()
        analysis = analyze_sql(
            sql,
            contracts=self.contracts,
            lineage=self.lineage,
            policy=self.policy,
            existing_tables=existing,
            extra_dropped_columns=dropped,
        )
        preflight = self._preflight_notes()
        blast = BlastSummary(**analysis.as_dict())
        rollback = RollbackTrace(enabled=self.policy.enable_rollback)

        if analysis.blocked:
            verdicts = _verdicts(
                schema=_schema_status(analysis, violations=[], preflight=preflight),
                sandbox=("skip", "static blast-radius check blocked the proposal before sandbox"),
                blast=("fail", _join(analysis.reasons) or "blast radius blocked the proposal"),
                rollback=("skip", "target was not modified"),
                audit=("pass", "audit trail attached to the result"),
            )
            return self._result(
                outcome="blocked",
                intent=intent,
                language=language,
                statement=sql,
                diff=diff,
                verdicts=verdicts,
                blast=blast,
                rollback=rollback,
                violations=list(analysis.reasons),
            )

        violations: list[str] = []
        sandbox_status = ("skip", "sandbox disabled")
        if self.policy.enable_sandbox:
            sandbox_violations, sandbox_error = self._sandbox(sql)
            if sandbox_error:
                violations = [sandbox_error]
                verdicts = _verdicts(
                    schema=("skip", "sandbox failed before contract validation"),
                    sandbox=("fail", sandbox_error),
                    blast=("pass", _blast_pass_detail(analysis)),
                    rollback=("skip", "target was not modified"),
                    audit=("pass", "audit trail attached to the result"),
                )
                return self._result(
                    outcome="blocked",
                    intent=intent,
                    language=language,
                    statement=sql,
                    diff=diff,
                    verdicts=verdicts,
                    blast=blast,
                    rollback=rollback,
                    violations=violations,
                )
            if sandbox_violations:
                violations = sandbox_violations
                verdicts = _verdicts(
                    schema=("fail", _join(sandbox_violations)),
                    sandbox=("fail", "dry-run violated a table contract"),
                    blast=("pass", _blast_pass_detail(analysis)),
                    rollback=("skip", "target was not modified"),
                    audit=("pass", "audit trail attached to the result"),
                )
                return self._result(
                    outcome="blocked",
                    intent=intent,
                    language=language,
                    statement=sql,
                    diff=diff,
                    verdicts=verdicts,
                    blast=blast,
                    rollback=rollback,
                    violations=violations,
                )
            sandbox_status = ("pass", "dry-run matched table contracts")

        if not apply:
            verdicts = _verdicts(
                schema=("pass", _preflight_detail(preflight) or "preflight found no blocking drift"),
                sandbox=sandbox_status,
                blast=("pass", _blast_pass_detail(analysis)),
                rollback=("skip", "check mode does not modify the target"),
                audit=("pass", "audit trail attached to the result"),
            )
            return self._result(
                outcome="allowed",
                intent=intent,
                language=language,
                statement=sql,
                diff=diff,
                verdicts=verdicts,
                blast=blast,
                rollback=rollback,
            )

        written = set(analysis.tables_written) or self._tables_in_sql(sql)
        before = {table: self.engine.checksum(table) for table in sorted(written)}
        versions: dict[str, int] = {}
        for table in sorted(written):
            versions[table] = self.engine.snapshot(table)
        rollback.versions = versions
        rollback.delta_sql = [
            _restore_sql(self.engine, table, version) for table, version in versions.items()
        ]
        rollback.tables = sorted(written)

        try:
            self._bind_partitions(include_sandbox=False)
            self.engine.execute(sql)
        except Exception as exc:  # noqa: BLE001
            restored = self._restore_all(versions, before)
            rollback.attempted = True
            rollback.success = restored
            rollback.detail = f"execution failed ({exc}); restore {'succeeded' if restored else 'failed'}"
            verdicts = _verdicts(
                schema=("skip", "execution failed before post-checks"),
                sandbox=sandbox_status,
                blast=("pass", _blast_pass_detail(analysis)),
                rollback=("pass" if restored else "fail", rollback.detail),
                audit=("pass", "audit trail attached to the result"),
            )
            return self._result(
                outcome="rolled_back" if restored else "error",
                intent=intent,
                language=language,
                statement=sql,
                diff=diff,
                verdicts=verdicts,
                blast=blast,
                rollback=rollback,
                violations=[str(exc)],
            )

        post = validate_contracts(
            self.engine,
            self.contracts,
            policy=self.policy,
            only_tables=written,
        )
        if post:
            if not self.policy.enable_rollback:
                rollback.detail = "post-execution contract failed and rollback is disabled"
                verdicts = _verdicts(
                    schema=("fail", _join(post)),
                    sandbox=sandbox_status,
                    blast=("pass", _blast_pass_detail(analysis)),
                    rollback=("skip", rollback.detail),
                    audit=("pass", "audit trail attached to the result"),
                )
                return self._result(
                    outcome="blocked",
                    intent=intent,
                    language=language,
                    statement=sql,
                    diff=diff,
                    verdicts=verdicts,
                    blast=blast,
                    rollback=rollback,
                    violations=post,
                )
            restored = self._restore_all(versions, before)
            rollback.attempted = True
            rollback.success = restored
            rollback.detail = (
                "post-execution contract failed; "
                + ("restored pre-mutation snapshot" if restored else "snapshot restore failed")
            )
            verdicts = _verdicts(
                schema=("fail", _join(post)),
                sandbox=sandbox_status,
                blast=("pass", _blast_pass_detail(analysis)),
                rollback=("pass" if restored else "fail", rollback.detail),
                audit=("pass", "audit trail attached to the result"),
            )
            return self._result(
                outcome="rolled_back" if restored else "error",
                intent=intent,
                language=language,
                statement=sql,
                diff=diff,
                verdicts=verdicts,
                blast=blast,
                rollback=rollback,
                violations=post,
            )

        rollback.detail = "snapshot retained; restore was not required"
        post_detail = _preflight_detail(preflight) or "post-execution contracts hold"
        verdicts = _verdicts(
            schema=("pass", post_detail),
            sandbox=sandbox_status,
            blast=("pass", _blast_pass_detail(analysis)),
            rollback=("pass", rollback.detail),
            audit=("pass", "audit recorded"),
        )
        return self._result(
            outcome="allowed",
            intent=intent,
            language=language,
            statement=sql,
            diff=diff,
            verdicts=verdicts,
            blast=blast,
            rollback=rollback,
        )

    def _sandbox(self, sql: str) -> tuple[list[str], str | None]:
        name_map = _sandbox_map(sql, self.contracts, self.policy)
        try:
            for original, destination in name_map.items():
                if self.engine.exists(original):
                    self.engine.clone_table(original, destination)
            self._bind_partitions(include_sandbox=True)
            self.engine.execute(sql, rename=name_map)
            written = set(analyze_tables(sql))
            violations = validate_contracts(
                self.engine,
                self.contracts,
                policy=self.policy,
                rename=name_map,
                only_tables=written,
            )
            return violations, None
        except Exception as exc:  # noqa: BLE001
            return [], f"sandbox execution failed: {exc}"
        finally:
            self._drop_sandbox(name_map)
            self._bind_partitions(include_sandbox=False)

    def _drop_sandbox(self, name_map: dict[str, str]) -> None:
        if not name_map:
            return
        destination = next(iter(name_map.values()))
        try:
            self.engine.drop_schema_of(destination)
        except Exception:
            return

    def _restore_all(self, versions: dict[str, int], before: dict[str, str]) -> bool:
        try:
            for table, version in versions.items():
                self.engine.restore(table, version)
        except Exception:
            return False
        after = {table: self.engine.checksum(table) for table in before}
        return after == before

    def _bind_partitions(self, *, include_sandbox: bool) -> None:
        mapping: dict[str, list[str]] = {}
        for contract in self.contracts:
            if not contract.partition_columns:
                continue
            mapping[contract.table.lower()] = list(contract.partition_columns)
            if include_sandbox:
                renamed = sandbox_name(
                    contract.table,
                    self.policy.sandbox_catalog,
                    self.policy.sandbox_schema,
                )
                mapping[renamed] = list(contract.partition_columns)
        binder = getattr(self.engine, "partition_columns", None)
        if isinstance(binder, dict):
            self.engine.partition_columns = mapping

    def _existing_contract_tables(self) -> set[str]:
        found = set()
        for contract in self.contracts:
            if self.engine.exists(contract.table):
                found.add(contract.table.lower())
        return found

    def _tables_in_sql(self, sql: str) -> set[str]:
        return set(analyze_tables(sql))

    def _preflight_notes(self) -> list[str]:
        notes = []
        for contract in self.contracts:
            if not self.engine.exists(contract.table):
                continue
            live = {column.name.lower() for column in self.engine.columns(contract.table)}
            expected = {column.name.lower() for column in contract.columns}
            missing = sorted(expected - live)
            extra = sorted(live - expected)
            if missing:
                notes.append(f"{contract.table} missing before execution: {', '.join(missing)}")
            if extra:
                notes.append(f"{contract.table} extra before execution: {', '.join(extra)}")
        return notes

    def _emit(self, result: GuardResult) -> None:
        event = _event(result)
        if self.audit is not None:
            self.audit.emit(event)
            result.audit_path = str(self.audit.jsonl_path)
        tracer = build_tracer(self.policy.mlflow_tracing, self.tracer)
        audit_tracer = self.audit.tracer if self.audit is not None else None
        if tracer is not None and tracer is not audit_tracer:
            tracer(event)

    def _result(self, **kwargs: Any) -> GuardResult:
        return GuardResult(**kwargs)

    def _error_result(
        self,
        sql: str,
        *,
        intent: str,
        language: str,
        diff: str,
        detail: str,
    ) -> GuardResult:
        verdicts = _verdicts(
            schema=("skip", detail),
            sandbox=("skip", detail),
            blast=("skip", detail),
            rollback=("skip", detail),
            audit=("pass", "audit recorded"),
        )
        return GuardResult(
            outcome="error",
            intent=intent,
            language=language,
            statement=sql,
            diff=diff,
            verdicts=verdicts,
            violations=[detail],
        )


def guarded_pipeline(
    *,
    policy: GuardrailPolicy | None = None,
    contracts: list[TableContract] | None = None,
    lineage: LineageGraph | None = None,
    engine: Any | None = None,
    intent: str | None = None,
    audit: AuditLog | None = None,
):
    """Decorator that runs the returned SQL or PySpark through LakeGuard."""

    def decorate(fn):
        guard = LakeGuard(
            policy=policy,
            contracts=contracts,
            lineage=lineage,
            engine=engine,
            audit=audit,
        )

        @wraps(fn)
        def wrapper(*args, **kwargs):
            statement = fn(*args, **kwargs)
            if not isinstance(statement, str):
                raise TypeError("@guarded_pipeline function must return a SQL or PySpark string")
            result = guard.run(statement, intent=intent or fn.__name__)
            if result.outcome != "allowed":
                raise GuardrailViolation(result)
            return result

        wrapper.guard = guard
        return wrapper

    return decorate


def _restore_sql(engine: Any, table: str, version: int) -> str:
    renderer = getattr(engine, "restore_statement", None)
    if renderer is not None:
        return renderer(table, version)
    return restore_table_sql(table, version)


def analyze_tables(sql: str) -> list[str]:
    names: set[str] = set()
    for expression in parse_sql(sql):
        for table in iter_tables(expression):
            names.add(logical_name(table))
    return sorted(names)


def _sandbox_map(sql: str, contracts: list[TableContract], policy: GuardrailPolicy) -> dict[str, str]:
    names: set[str] = set(analyze_tables(sql))
    for contract in contracts:
        names.add(contract.table.lower())
        for invariant in contract.invariants:
            names.update(analyze_tables(invariant.sql))
    return {
        name: sandbox_name(name, policy.sandbox_catalog, policy.sandbox_schema) for name in sorted(names)
    }


def _schema_status(
    analysis: StaticAnalysis,
    *,
    violations: list[str],
    preflight: list[str],
) -> tuple[str, str]:
    schema_reasons = [
        reason
        for reason in analysis.reasons
        if any(token in reason.lower() for token in ("column", "pii", "null"))
    ]
    if schema_reasons or violations:
        return "fail", _join(schema_reasons or violations)
    detail = _preflight_detail(preflight) or "no schema contract violation"
    return "pass", detail


def _preflight_detail(notes: list[str]) -> str:
    if not notes:
        return ""
    return "preflight drift (informational): " + "; ".join(notes)


def _blast_pass_detail(analysis: StaticAnalysis) -> str:
    downstream = ", ".join(sorted(analysis.downstream)) or "none"
    return (
        f"score {analysis.score} within max, downstream {downstream}, "
        f"operations {', '.join(analysis.operations) or 'none'}"
    )


def _verdicts(
    *,
    schema: tuple[str, str],
    sandbox: tuple[str, str],
    blast: tuple[str, str],
    rollback: tuple[str, str],
    audit: tuple[str, str],
) -> list[GuardrailVerdict]:
    pairs = {
        "schema_contract": schema,
        "sandbox": sandbox,
        "blast_radius": blast,
        "rollback": rollback,
        "audit": audit,
    }
    return [
        GuardrailVerdict(name=name, status=status, detail=detail)  # type: ignore[arg-type]
        for name, (status, detail) in pairs.items()
    ]


def _join(items: list[str]) -> str:
    return "; ".join(items) if items else "none"


def _event(result: GuardResult) -> dict[str, Any]:
    return {
        "intent": result.intent,
        "outcome": result.outcome,
        "language": result.language,
        "statement": result.statement,
        "diff": result.diff,
        "verdicts": [item.model_dump() for item in result.verdicts],
        "blast": result.blast.model_dump(),
        "rollback": result.rollback.model_dump(),
        "violations": result.violations,
        "latency_ms": result.latency_ms,
    }
