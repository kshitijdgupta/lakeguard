"""Databricks Delta and Unity Catalog command helpers."""

from __future__ import annotations

from lakeguard.databricks import (
    SparkSessionEngine,
    create_sandbox_schema_sql,
    deep_clone_sql,
    describe_history_sql,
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
