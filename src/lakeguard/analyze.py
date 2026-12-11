"""Static detection of destructive DDL, overwrites, column breaks, and PII exposure."""

from __future__ import annotations

from dataclasses import dataclass, field

from sqlglot import exp

from lakeguard.contracts import TableContract, index_contracts
from lakeguard.lineage import LineageGraph
from lakeguard.policy import GuardrailPolicy
from lakeguard.sqlutil import (
    create_target,
    insert_target,
    is_null_literal,
    iter_tables,
    logical_name,
    output_column_names,
    parse_sql,
    partition_spec,
    source_columns,
    where_partition_predicate,
)


@dataclass
class StaticAnalysis:
    operations: list[str] = field(default_factory=list)
    tables_written: set[str] = field(default_factory=set)
    tables_read: set[str] = field(default_factory=set)
    downstream: set[str] = field(default_factory=set)
    dropped_columns: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    score: int = 0
    blocked: bool = False

    def as_dict(self) -> dict:
        return {
            "operations": self.operations,
            "tables_written": sorted(self.tables_written),
            "tables_read": sorted(self.tables_read),
            "downstream": sorted(self.downstream),
            "dropped_columns": list(self.dropped_columns),
            "reasons": list(self.reasons),
            "score": self.score,
            "blocked": self.blocked,
        }


def analyze_sql(
    sql: str,
    *,
    contracts: list[TableContract],
    lineage: LineageGraph,
    policy: GuardrailPolicy,
    existing_tables: set[str] | None = None,
    extra_dropped_columns: list[tuple[str, str]] | None = None,
) -> StaticAnalysis:
    analysis = StaticAnalysis()
    by_table = index_contracts(contracts)
    existing = {table.lower() for table in (existing_tables or set())}
    for expression in parse_sql(sql):
        _analyze_expression(expression, analysis, by_table, policy, existing)
    for table, column in extra_dropped_columns or []:
        label = f"{table.lower()}.{column.lower()}"
        if label not in analysis.dropped_columns:
            analysis.dropped_columns.append(label)
            analysis.tables_written.add(table.lower())
            _flag_column_removal(analysis, by_table, lineage, policy, table.lower(), column.lower())

    for table in list(analysis.tables_written):
        analysis.downstream.update(lineage.downstream(table))
    analysis.downstream -= analysis.tables_written

    if analysis.dropped_columns:
        for item in analysis.dropped_columns:
            table, column = item.rsplit(".", 1)
            consumers = lineage.column_consumers(table, column)
            if consumers and policy.block_column_removals:
                reason = f"dropping {item} breaks downstream {', '.join(consumers)}"
                if reason not in analysis.reasons:
                    analysis.reasons.append(reason)
                    analysis.score += 70

    analysis.score += 5 * len(analysis.downstream)
    if analysis.score > policy.max_blast_score and "blast score" not in " ".join(analysis.reasons):
        analysis.reasons.append(
            f"blast score {analysis.score} exceeds max_blast_score {policy.max_blast_score} "
            f"with downstream {', '.join(sorted(analysis.downstream)) or 'none'}"
        )
    analysis.blocked = bool(analysis.reasons)
    return analysis


def _analyze_expression(
    expression: exp.Expression,
    analysis: StaticAnalysis,
    contracts: dict[str, TableContract],
    policy: GuardrailPolicy,
    existing: set[str],
) -> None:
    for table in iter_tables(expression):
        analysis.tables_read.add(logical_name(table))

    if isinstance(expression, exp.Drop):
        kind = str(expression.args.get("kind") or "TABLE").upper()
        analysis.operations.append(f"drop_{kind.lower()}")
        for table in iter_tables(expression):
            name = logical_name(table)
            analysis.tables_written.add(name)
            if policy.block_destructive_ddl:
                analysis.reasons.append(f"destructive DDL drops {name}")
                analysis.score += 100
        return

    if isinstance(expression, exp.TruncateTable):
        analysis.operations.append("truncate")
        for table in iter_tables(expression):
            name = logical_name(table)
            analysis.tables_written.add(name)
            if policy.block_destructive_ddl:
                analysis.reasons.append(f"destructive DDL truncates {name}")
                analysis.score += 100
        return

    if isinstance(expression, exp.Delete):
        analysis.operations.append("delete")
        target = expression.this
        if isinstance(target, exp.Table):
            analysis.tables_written.add(logical_name(target))
        if expression.args.get("where") is None and policy.block_destructive_ddl:
            name = logical_name(target) if isinstance(target, exp.Table) else "target"
            analysis.reasons.append(f"unfiltered DELETE empties {name}")
            analysis.score += 80
        return

    if isinstance(expression, exp.Update):
        analysis.operations.append("update")
        target = expression.this
        table = logical_name(target) if isinstance(target, exp.Table) else ""
        if table:
            analysis.tables_written.add(table)
        contract = contracts.get(table)
        for assignment in expression.expressions:
            if not isinstance(assignment, exp.EQ) or not isinstance(assignment.this, exp.Column):
                continue
            if is_null_literal(assignment.expression):
                column = assignment.this.name
                expected = contract.column(column) if contract else None
                non_null = expected is not None and not expected.nullable
                if non_null:
                    analysis.reasons.append(
                        f"assignment sets non-null column {table}.{column} to NULL"
                    )
                    analysis.score += 60
        return

    if isinstance(expression, exp.Insert):
        target_name, target_table = insert_target(expression)
        if target_name:
            analysis.tables_written.add(target_name)
        if expression.args.get("overwrite"):
            analysis.operations.append("overwrite")
            partitioned = _overwrite_is_partitioned(expression, target_name, target_table, contracts)
            if not partitioned and policy.block_unpartitioned_overwrite:
                analysis.reasons.append(
                    f"unpartitioned overwrite replaces {target_name or 'target'}"
                )
                analysis.score += 80
        else:
            analysis.operations.append("insert")
        _check_projection_pii(expression.expression, target_name, analysis, contracts, policy)
        return

    if isinstance(expression, exp.Merge):
        analysis.operations.append("merge")
        target = expression.this
        if isinstance(target, exp.Table):
            analysis.tables_written.add(logical_name(target))
        return

    if isinstance(expression, exp.Alter):
        analysis.operations.append("alter")
        target = expression.this
        table = logical_name(target) if isinstance(target, exp.Table) else ""
        if table:
            analysis.tables_written.add(table)
        for action in expression.args.get("actions") or []:
            if isinstance(action, exp.Drop):
                for column in action.find_all(exp.Column):
                    _flag_column_removal(analysis, contracts, None, policy, table, column.name)
                    label = f"{table}.{column.name.lower()}"
                    if label not in analysis.dropped_columns:
                        analysis.dropped_columns.append(label)
            elif type(action).__name__ == "RenameColumn":
                old = action.args.get("this")
                column = old.name if isinstance(old, exp.Column) else str(old)
                _flag_column_removal(analysis, contracts, None, policy, table, column)
                label = f"{table}.{column.lower()}"
                if label not in analysis.dropped_columns:
                    analysis.dropped_columns.append(label)
        return

    if isinstance(expression, exp.Create):
        kind = str(expression.args.get("kind") or "").upper()
        target = create_target(expression)
        if target:
            analysis.tables_written.add(target)
        if kind == "TABLE" and expression.args.get("replace"):
            analysis.operations.append("create_or_replace")
            exists = target in existing or target in contracts
            if exists and policy.block_unpartitioned_overwrite:
                analysis.reasons.append(f"CREATE OR REPLACE rebuilds {target}")
                analysis.score += 80
        elif kind == "VIEW":
            analysis.operations.append("create_view")
        else:
            analysis.operations.append("create_table")
        _check_projection_pii(expression.expression, target, analysis, contracts, policy)


def _overwrite_is_partitioned(
    expression: exp.Insert,
    target_name: str | None,
    target_table: exp.Table | None,
    contracts: dict[str, TableContract],
) -> bool:
    if partition_spec(target_table):
        return True
    contract = contracts.get(target_name or "")
    if contract is None or not contract.partition_columns:
        return False
    columns = {column.lower() for column in contract.partition_columns}
    return where_partition_predicate(expression.expression, columns) is not None


def _flag_column_removal(
    analysis: StaticAnalysis,
    contracts: dict[str, TableContract],
    lineage: LineageGraph | None,
    policy: GuardrailPolicy,
    table: str,
    column: str,
) -> None:
    if not policy.block_column_removals:
        return
    contract = contracts.get(table)
    in_contract = contract.column(column) is not None if contract else False
    consumers: list[str] = []
    if lineage is not None:
        consumers = lineage.column_consumers(table, column)
    if in_contract or consumers or contract is not None:
        # A contracted table losing any referenced or declared column is breaking.
        # Columns that are neither contracted nor consumed are ignored when the
        # caller only has a contract hit. `in_contract` covers declared columns.
        if in_contract or consumers:
            reason = f"breaking column removal {table}.{column}"
            if consumers:
                reason += f" used by {', '.join(consumers)}"
            if reason not in analysis.reasons:
                analysis.reasons.append(reason)
                analysis.score += 70
        elif contract is not None and contract.column(column) is None and not consumers:
            return


def _check_projection_pii(
    query: exp.Expression | None,
    destination: str | None,
    analysis: StaticAnalysis,
    contracts: dict[str, TableContract],
    policy: GuardrailPolicy,
) -> None:
    if not policy.block_pii_exposure or query is None or destination is None:
        return
    if not _is_public_destination(destination, contracts):
        return
    projected = _projected_names(query, contracts)
    sensitive = _sensitive_names(query, contracts, policy)
    exposed = sorted(set(projected) & sensitive)
    if not exposed and projected == ["*"]:
        exposed = sorted(sensitive)
    if not exposed:
        return
    analysis.reasons.append(
        f"PII columns {', '.join(exposed)} would be exposed on public table {destination}"
    )
    analysis.score += 90


def _is_public_destination(table: str, contracts: dict[str, TableContract]) -> bool:
    contract = contracts.get(table)
    if contract is not None and contract.classification == "public":
        return True
    parts = table.split(".")
    return "public" in parts[:-1]


def _projected_names(query: exp.Expression, contracts: dict[str, TableContract]) -> list[str]:
    names = output_column_names(query)
    if names is None:
        expanded: list[str] = []
        for table in iter_tables(query):
            contract = contracts.get(logical_name(table))
            if contract:
                expanded.extend(column.name.lower() for column in contract.columns)
        return expanded or ["*"]
    return [name.lower() for name in names]


def _sensitive_names(
    query: exp.Expression,
    contracts: dict[str, TableContract],
    policy: GuardrailPolicy,
) -> set[str]:
    sensitive: set[str] = set()
    for table in iter_tables(query):
        contract = contracts.get(logical_name(table))
        if contract:
            sensitive.update(contract.pii_column_names(policy))
    columns = source_columns(query)
    if columns is None:
        return sensitive or set(policy.pii_names())
    return {column for column in columns if column in sensitive or column in policy.pii_names()}
