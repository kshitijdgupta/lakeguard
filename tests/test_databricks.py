"""Databricks Delta and Unity Catalog command helpers."""

from __future__ import annotations

import hashlib

from lakeguard.databricks import (
    SparkSessionEngine,
    content_checksum_sql,
    create_sandbox_schema_sql,
    deep_clone_sql,
    describe_history_sql,
    empty_content_checksum,
    restore_table_sql,
    sandbox_table_name,
)


class _Frame:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class _Spark:
    def __init__(self):
        self.queries: list[str] = []

    def sql(self, statement: str):
        self.queries.append(statement)
        if statement.startswith("DESCRIBE HISTORY"):
            return _Frame([{"version": 4, "operation": "WRITE"}])
        if statement.startswith("DESCRIBE TABLE"):
            return _Frame([{"col_name": "order_id", "data_type": "bigint"}])
        return _Frame([{"value": 1}])


def test_delta_command_text():
    assert deep_clone_sql("main.retail.orders", "main.sandbox.orders") == (
        "CREATE OR REPLACE TABLE main.sandbox.orders DEEP CLONE main.retail.orders"
    )
    assert restore_table_sql("main.retail.orders", 4) == (
        "RESTORE TABLE main.retail.orders TO VERSION AS OF 4"
    )
    assert describe_history_sql("main.retail.orders") == "DESCRIBE HISTORY main.retail.orders"
    assert create_sandbox_schema_sql("main", "sandbox") == "CREATE SCHEMA IF NOT EXISTS main.sandbox"
    assert sandbox_table_name("main.retail.orders", "main", "sandbox").endswith("main__retail__orders")


def test_spark_engine_snapshots_the_current_delta_version_and_restores_it():
    spark = _Spark()
    engine = SparkSessionEngine(spark, sandbox_catalog="main", sandbox_schema="sandbox")
    version = engine.snapshot("main.retail.orders")
    assert "DESCRIBE HISTORY main.retail.orders LIMIT 1" in spark.queries
    statement = engine.restore_statement("main.retail.orders", version)
    assert statement == "RESTORE TABLE main.retail.orders TO VERSION AS OF 4"
    engine.restore("main.retail.orders", version)
    assert spark.queries[-1] == statement
    engine.clone_table("main.retail.orders", "main.sandbox.main__retail__orders")
    assert any("DEEP CLONE" in query for query in spark.queries)


class _TableSpark:
    """In-memory stand-in for a Spark session.

    Checksum SQL is answered from stored rows. An empty table returns no
    aggregate row so the engine's empty-table fallback is what gets tested.
    """

    def __init__(self, tables: dict[str, tuple[list[str], list[dict]]]):
        self.tables = tables
        self.queries: list[str] = []

    def sql(self, statement: str):
        self.queries.append(statement)
        text = statement.strip()
        upper = text.upper()
        if upper.startswith("DESCRIBE TABLE"):
            name = text.split(None, 2)[2].strip()
            if name not in self.tables:
                raise RuntimeError(f"missing table {name}")
            columns = self.tables[name][0]
            return _Frame([{"col_name": column, "data_type": "string"} for column in columns])
        if upper.startswith("SELECT SHA2"):
            name = text.rsplit(" FROM ", 1)[1].strip()
            columns, rows = self.tables[name]
            if not rows:
                return _Frame([])
            return _Frame([{"checksum": _row_content_digest(columns, rows)}])
        raise AssertionError(f"unexpected SQL: {statement}")


def _row_content_digest(columns: list[str], rows: list[dict]) -> str:
    """Independent oracle for the Spark checksum payload."""

    ordered = sorted(columns, key=lambda name: (name.lower(), name))
    row_hashes: list[str] = []
    for row in rows:
        parts: list[str] = []
        for name in ordered:
            value = row[name]
            encoded = "0" if value is None else "1" + str(value)
            parts.append(hashlib.sha256(f"{name}={encoded}".encode()).hexdigest())
        row_hashes.append(hashlib.sha256(",".join(parts).encode()).hexdigest())
    payload = ",".join(ordered) + "|" + ",".join(sorted(row_hashes))
    return hashlib.sha256(payload.encode()).hexdigest()


def _checksum(tables: dict[str, tuple[list[str], list[dict]]], name: str = "main.retail.orders") -> str:
    return SparkSessionEngine(_TableSpark(tables)).checksum(name)


def test_spark_checksum_detects_value_changes_and_matches_identical_tables():
    columns = ["order_id", "amount"]
    left_rows = [{"order_id": 1, "amount": 10}, {"order_id": 2, "amount": 20}]
    changed_rows = [{"order_id": 1, "amount": 10}, {"order_id": 2, "amount": 99}]
    reordered_rows = [{"order_id": 2, "amount": 20}, {"order_id": 1, "amount": 10}]
    null_rows = [{"order_id": 1, "amount": None}, {"order_id": 2, "amount": 20}]
    blank_rows = [{"order_id": 1, "amount": ""}, {"order_id": 2, "amount": 20}]

    original = _checksum({"main.retail.orders": (columns, left_rows)})
    changed = _checksum({"main.retail.orders": (columns, changed_rows)})
    reordered = _checksum({"main.retail.orders": (["amount", "order_id"], reordered_rows)})
    nulls = _checksum({"main.retail.orders": (columns, null_rows)})
    blanks = _checksum({"main.retail.orders": (columns, blank_rows)})
    empty = _checksum({"main.retail.orders": (columns, [])})
    empty_again = _checksum({"main.retail.orders": (["amount", "order_id"], [])})

    assert original != changed
    assert original == reordered
    assert nulls != original
    assert nulls != blanks
    assert empty == empty_again
    assert empty != original
    assert empty == empty_content_checksum(columns)
    assert empty == hashlib.sha256(b"amount,order_id|").hexdigest()
    assert _checksum({}) == "missing"


def test_spark_checksum_sql_hashes_sorted_rows_and_nulls():
    spark = _TableSpark(
        {
            "main.retail.orders": (
                ["order_id", "amount"],
                [{"order_id": 1, "amount": 10}, {"order_id": 2, "amount": 20}],
            )
        }
    )
    digest = SparkSessionEngine(spark).checksum("main.retail.orders")
    assert digest == _row_content_digest(
        ["order_id", "amount"],
        [{"order_id": 1, "amount": 10}, {"order_id": 2, "amount": 20}],
    )
    sql = [query for query in spark.queries if query.upper().startswith("SELECT SHA2")][-1]
    assert "sort_array(collect_list(" in sql
    assert "IS NULL THEN '0'" in sql
    assert "concat('1', CAST(" in sql
    assert "bit_xor" not in sql.lower()
    assert sql.index("'amount='") < sql.index("'order_id='")
    assert not any(query.upper().startswith("SELECT COUNT") for query in spark.queries)
    assert ":2" not in digest

    quoted = content_checksum_sql("main.retail.orders", ["order_id", "weird`name", "o'clock"])
    assert "`weird``name`" in quoted
    assert "'o''clock='" in quoted
    assert quoted.index("'o''clock='") < quoted.index("'order_id='")
    assert content_checksum_sql("t", []).endswith("AS checksum FROM t")
