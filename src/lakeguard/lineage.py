"""Table and column lineage used to estimate blast radius."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import BaseModel, Field
from sqlglot import exp

from lakeguard.sqlutil import create_target, iter_tables, logical_name, parse_sql, source_columns


class LineageEdge(BaseModel):
    upstream: str
    downstream: str
    columns: list[str] = Field(default_factory=list)

    def normalized(self) -> LineageEdge:
        return LineageEdge(
            upstream=self.upstream.lower(),
            downstream=self.downstream.lower(),
            columns=[column.lower() for column in self.columns],
        )


class LineageGraph:
    """Directed graph from upstream tables to the objects that read them."""

    def __init__(self, edges: list[LineageEdge] | None = None) -> None:
        self._edges: list[LineageEdge] = []
        for edge in edges or []:
            self.add(edge)

    def add(self, edge: LineageEdge) -> None:
        self._edges.append(edge.normalized())

    def extend(self, edges: list[LineageEdge]) -> None:
        for edge in edges:
            self.add(edge)

    @classmethod
    def from_yaml(cls, path: str | Path) -> LineageGraph:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        raw = data.get("edges", data if isinstance(data, list) else [])
        return cls([LineageEdge.model_validate(item) for item in raw])

    def ingest_sql(self, sql: str) -> None:
        for expression in parse_sql(sql):
            self.ingest_expression(expression)

    def ingest_expression(self, expression: exp.Expression) -> None:
        if not isinstance(expression, exp.Create):
            return
        kind = str(expression.args.get("kind") or "").upper()
        if kind not in {"VIEW", "TABLE"} or expression.expression is None:
            return
        downstream = create_target(expression)
        if downstream is None:
            return
        columns = source_columns(expression.expression)
        column_list = ["*"] if columns is None else sorted(columns)
        seen: set[str] = set()
        for table in iter_tables(expression.expression):
            upstream = logical_name(table)
            if upstream == downstream or upstream in seen:
                continue
            seen.add(upstream)
            self.add(
                LineageEdge(upstream=upstream, downstream=downstream, columns=column_list)
            )

    def downstream(self, table: str) -> list[str]:
        table = table.lower()
        seen: set[str] = set()
        stack = [table]
        while stack:
            current = stack.pop()
            for edge in self._edges:
                if edge.upstream == current and edge.downstream not in seen and edge.downstream != table:
                    seen.add(edge.downstream)
                    stack.append(edge.downstream)
        return sorted(seen)

    def column_consumers(self, table: str, column: str) -> list[str]:
        table = table.lower()
        column = column.lower()
        direct = {
            edge.downstream
            for edge in self._edges
            if edge.upstream == table and ("*" in edge.columns or column in edge.columns)
        }
        expanded: set[str] = set()
        for downstream in direct:
            expanded.add(downstream)
            expanded.update(self.downstream(downstream))
        return sorted(expanded)

    def edges(self) -> list[LineageEdge]:
        return list(self._edges)
