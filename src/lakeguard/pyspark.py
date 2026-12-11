"""Translate a narrow slice of PySpark writes into SQL proposals."""

from __future__ import annotations

import ast
from dataclasses import dataclass, field


@dataclass
class Proposal:
    language: str
    sql: str
    dropped_columns: list[tuple[str, str]] = field(default_factory=list)
    intent_hint: str = ""


def proposal_from_code(code: str, language: str = "auto") -> Proposal:
    detected = language
    if language == "auto":
        detected = "pyspark" if _looks_like_pyspark(code) else "sql"
    if detected == "sql":
        return Proposal(language="sql", sql=code.strip())
    return _from_pyspark(code)


def _looks_like_pyspark(code: str) -> bool:
    markers = ("spark.sql", "saveAsTable", "DataFrameWriter", ".write", "df.drop")
    return any(marker in code for marker in markers)


def _from_pyspark(code: str) -> Proposal:
    try:
        tree = ast.parse(code)
    except SyntaxError as exc:
        raise ValueError(f"PySpark snippet is not valid Python: {exc}") from exc
    sql_parts: list[str] = []
    dropped: list[tuple[str, str]] = []
    writes: list[tuple[str, str, list[str]]] = []
    for node in tree.body:
        call = _expression_call(node)
        if call is None:
            continue
        chain = _call_chain(call)
        sql_text = _spark_sql(chain)
        if sql_text:
            sql_parts.append(sql_text)
        save = _save_as_table(chain)
        if save is not None:
            table, mode, columns = save
            writes.append((table, mode, columns))
            for column in columns:
                dropped.append((table, column))
    rendered: list[str] = list(sql_parts)
    for table, mode, columns in writes:
        if mode == "append":
            rendered.append(f"INSERT INTO {table} SELECT * FROM {table} WHERE 1 = 0")
        else:
            if columns:
                rendered.append(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM {table}")
            else:
                rendered.append(f"INSERT OVERWRITE TABLE {table} SELECT * FROM {table}")
    if not rendered:
        raise ValueError("No spark.sql or saveAsTable call found in PySpark snippet")
    return Proposal(language="pyspark", sql=";\n".join(rendered), dropped_columns=dropped)


def _expression_call(node: ast.stmt) -> ast.Call | None:
    if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
        return node.value
    if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
        return node.value
    return None


def _call_chain(call: ast.Call) -> list[ast.Call]:
    chain: list[ast.Call] = []
    current: ast.AST | None = call
    while current is not None:
        if isinstance(current, ast.Call):
            chain.append(current)
            current = current.func.value if isinstance(current.func, ast.Attribute) else None
        elif isinstance(current, ast.Attribute):
            current = current.value
        else:
            break
    return chain


def _attr(call: ast.Call) -> str | None:
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return None


def _spark_sql(chain: list[ast.Call]) -> str | None:
    for call in chain:
        if _attr(call) != "sql":
            continue
        if not call.args or not isinstance(call.args[0], ast.Constant):
            continue
        if isinstance(call.args[0].value, str):
            return call.args[0].value
    return None


def _save_as_table(chain: list[ast.Call]) -> tuple[str, str, list[str]] | None:
    save = next((call for call in chain if _attr(call) == "saveAsTable"), None)
    if save is None or not save.args or not isinstance(save.args[0], ast.Constant):
        return None
    table = save.args[0].value
    if not isinstance(table, str):
        return None
    mode = "overwrite"
    dropped: list[str] = []
    for call in chain:
        name = _attr(call)
        if name == "mode" and call.args and isinstance(call.args[0], ast.Constant):
            if isinstance(call.args[0].value, str):
                mode = call.args[0].value.lower()
        if name == "drop":
            for arg in call.args:
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    dropped.append(arg.value)
    return table, mode, dropped
