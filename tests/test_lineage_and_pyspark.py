"""Lineage graph and PySpark proposal translation."""

from __future__ import annotations

from lakeguard.lineage import LineageEdge, LineageGraph
from lakeguard.pyspark import proposal_from_code


def test_view_lineage_tracks_columns_actually_read():
    graph = LineageGraph()
    graph.ingest_sql(
        """
        CREATE VIEW retail.gold.daily_revenue AS
        SELECT order_date, SUM(amount) AS revenue
        FROM retail.gold.orders
        GROUP BY order_date
        """
    )
    graph.add(
        LineageEdge(
            upstream="retail.gold.orders",
            downstream="retail.gold.customer_360",
            columns=["order_id"],
        )
    )
    assert graph.downstream("retail.gold.orders") == [
        "retail.gold.customer_360",
        "retail.gold.daily_revenue",
    ]
    assert graph.column_consumers("retail.gold.orders", "amount") == ["retail.gold.daily_revenue"]
    assert graph.column_consumers("retail.gold.orders", "status") == []


def test_pyspark_sql_append_and_overwrite_and_drop():
    append = proposal_from_code(
        'spark.sql("INSERT INTO retail.gold.orders VALUES (1, 1, 1.0, \'placed\', DATE \'2024-01-01\')")',
        language="pyspark",
    )
    assert append.language == "pyspark"
    assert append.sql.startswith("INSERT INTO")

    overwrite = proposal_from_code(
        'df.write.mode("overwrite").saveAsTable("retail.gold.orders")',
        language="auto",
    )
    assert "INSERT OVERWRITE TABLE retail.gold.orders" in overwrite.sql

    dropped = proposal_from_code(
        'df.drop("amount").write.mode("overwrite").saveAsTable("retail.gold.orders")'
    )
    assert dropped.dropped_columns == [("retail.gold.orders", "amount")]
    assert "CREATE OR REPLACE TABLE retail.gold.orders" in dropped.sql
