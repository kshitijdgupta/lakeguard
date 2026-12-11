"""SQL parsing helpers shared by the engine, lineage, and blast-radius checks."""

from __future__ import annotations

import sqlglot
from sqlglot import exp


def parse_sql(sql: str) -> list[exp.Expression]:
    statements = []
    for expression in sqlglot.parse(sql, read="spark"):
        if expression is not None:
            statements.append(expression)
    return statements


def logical_name(table: exp.Table) -> str:
    parts: list[str] = []
    for part in (table.catalog, table.db, table.name):
        if part:
            parts.append(str(part).strip('"').lower())
    return ".".join(parts)


def split_logical(name: str) -> tuple[str, str]:
    parts = [part for part in name.lower().split(".") if part]
    if not parts:
        raise ValueError("Empty table name")
    if len(parts) == 1:
        return "lg_default", parts[0]
    return "lg_" + "__".join(parts[:-1]), parts[-1]


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def physical_fq(name: str) -> str:
    schema, table = split_logical(name)
    return f"{quote_ident(schema)}.{quote_ident(table)}"


def iter_tables(expression: exp.Expression) -> list[exp.Table]:
    return list(expression.find_all(exp.Table))


def retarget(expression: exp.Expression, rename) -> exp.Expression:
    """Return a copy whose table names were passed through `rename(logical) -> logical`."""

    cloned = expression.copy()
    for table in iter_tables(cloned):
        current = logical_name(table)
        updated = rename(current)
        if updated == current:
            continue
        _set_table_name(table, updated)
    return cloned


def retarget_sql(sql: str, rename) -> str:
    parts = []
    for expression in parse_sql(sql):
        parts.append(retarget(expression, rename).sql(dialect="spark"))
    return ";\n".join(parts)


def _set_table_name(table: exp.Table, logical: str) -> None:
    parts = [part for part in logical.split(".") if part]
    table.set("catalog", None)
    table.set("db", None)
    if len(parts) == 1:
        table.set("this", exp.to_identifier(parts[0]))
    elif len(parts) == 2:
        table.set("db", exp.to_identifier(parts[0]))
        table.set("this", exp.to_identifier(parts[1]))
    else:
        table.set("catalog", exp.to_identifier(parts[0]))
        table.set("db", exp.to_identifier(parts[1]))
        table.set("this", exp.to_identifier(parts[-1]))


def physicalize(expression: exp.Expression) -> exp.Expression:
    cloned = expression.copy()
    for table in iter_tables(cloned):
        logical = logical_name(table)
        schema, leaf = split_logical(logical)
        table.set("catalog", None)
        table.set("db", exp.to_identifier(schema))
        table.set("this", exp.to_identifier(leaf))
    return cloned


def create_target(expression: exp.Create) -> str | None:
    node = expression.this
    if isinstance(node, exp.Schema):
        node = node.this
    if isinstance(node, exp.Table):
        return logical_name(node)
    return None


def insert_target(expression: exp.Insert) -> tuple[str | None, exp.Table | None]:
    node = expression.this
    if isinstance(node, exp.Schema):
        node = node.this
    if isinstance(node, exp.Table):
        return logical_name(node), node
    return None, None


def output_column_names(query: exp.Expression | None) -> list[str] | None:
    """Projected names. None means a star that the caller should expand."""

    if not isinstance(query, exp.Select):
        return []
    names: list[str] = []
    for projection in query.expressions:
        if isinstance(projection, exp.Star):
            return None
        names.append(projection.alias_or_name)
    return names


def source_columns(query: exp.Expression | None) -> set[str] | None:
    """Columns read from source tables. None means `SELECT *`."""

    if query is None:
        return set()
    if any(isinstance(node, exp.Star) for node in query.find_all(exp.Star)):
        return None
    return {column.name.lower() for column in query.find_all(exp.Column)}


def partition_spec(table: exp.Table | None) -> list[tuple[str, str]]:
    if table is None:
        return []
    partition = table.args.get("partition")
    if not partition:
        return []
    pairs: list[tuple[str, str]] = []
    for item in partition.args.get("expressions") or []:
        if isinstance(item, exp.EQ) and isinstance(item.this, exp.Column):
            pairs.append((item.this.name.lower(), item.expression.sql(dialect="duckdb")))
    return pairs


def where_partition_predicate(query: exp.Expression | None, partition_columns: set[str]) -> str | None:
    if not isinstance(query, exp.Select):
        return None
    where = query.args.get("where")
    if where is None:
        return None
    matched = False
    for eq in where.find_all(exp.EQ):
        if isinstance(eq.this, exp.Column) and eq.this.name.lower() in partition_columns:
            if isinstance(eq.expression, (exp.Literal, exp.Cast)):
                matched = True
                break
    if not matched:
        return None
    return where.this.sql(dialect="duckdb")


def is_null_literal(expression: exp.Expression | None) -> bool:
    return isinstance(expression, exp.Null)


def statement_diff(statement: str) -> str:
    """Before/after text for an audit record.

    The harness does not keep a previous statement body. A unified diff
    against that empty before-image would mark every proposal line with
    ``+``. Show the proposal as the after side instead.
    """

    body = statement.strip() or "(empty)"
    return f"before: (no previous statement)\nafter:\n{body}"
