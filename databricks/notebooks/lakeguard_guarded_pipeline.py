# Databricks notebook source
# MAGIC %md
# MAGIC # LakeGuard on Unity Catalog
# MAGIC
# MAGIC Synthetic retail orders only. The job runs on serverless compute.
# MAGIC LakeGuard checks each proposal, dry-runs it in a sandbox schema, and
# MAGIC restores the pre-mutation Delta version when a contract fails.

# COMMAND ----------

# MAGIC %pip install lakeguard==0.1.0

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "lakeguard_demo")
dbutils.widgets.text("sandbox_schema", "lakeguard_sandbox")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
sandbox_schema = dbutils.widgets.get("sandbox_schema")
orders = f"{catalog}.{schema}.orders"
revenue = f"{catalog}.{schema}.daily_revenue"

# COMMAND ----------

import mlflow

from lakeguard import (
    ColumnContract,
    GuardrailPolicy,
    LakeGuard,
    LineageEdge,
    LineageGraph,
    TableContract,
)
from lakeguard.databricks import SparkSessionEngine


def _enable_tracing(demo_schema: str) -> None:
    tracing = getattr(mlflow, "tracing", None)
    enable = getattr(tracing, "enable", None)
    if enable is not None:
        try:
            enable()
        except Exception:
            pass
    try:
        mlflow.set_experiment(f"/Shared/lakeguard-{demo_schema}")
    except Exception:
        pass


_enable_tracing(schema)

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {orders} (
      order_id BIGINT,
      customer_id BIGINT,
      amount DOUBLE,
      status STRING,
      order_date DATE
    )
    USING DELTA
    PARTITIONED BY (order_date)
    """
)
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {revenue} AS
    SELECT order_date, SUM(amount) AS revenue
    FROM {orders}
    GROUP BY order_date
    """
)

existing = spark.sql(f"SELECT COUNT(*) AS n FROM {orders}").collect()[0]["n"]
if existing == 0:
    spark.sql(
        f"""
        INSERT INTO {orders} VALUES
          (101, 1, 50.0, 'placed', DATE '2024-01-01'),
          (102, 2, 75.0, 'shipped', DATE '2024-01-02'),
          (103, 1, 20.0, NULL, DATE '2024-01-03')
        """
    )

# COMMAND ----------

contract = TableContract(
    table=orders,
    classification="internal",
    primary_key=["order_id"],
    partition_columns=["order_date"],
    row_count={"min": 1, "max": 1000},
    columns=[
        ColumnContract(name="order_id", dtype="bigint", nullable=False, unique=True),
        ColumnContract(name="customer_id", dtype="bigint", nullable=False),
        ColumnContract(name="amount", dtype="double", nullable=False),
        ColumnContract(name="status", dtype="string", nullable=False),
        ColumnContract(name="order_date", dtype="date", nullable=False),
    ],
    invariants=[
        {
            "name": "amounts_non_negative",
            "sql": f"SELECT COUNT(*) FROM {orders} WHERE amount < 0",
            "expect": "zero",
        }
    ],
)
lineage = LineageGraph(
    [
        LineageEdge(
            upstream=orders,
            downstream=revenue,
            columns=["order_date", "amount"],
        )
    ]
)
policy = GuardrailPolicy(
    sandbox_catalog=catalog,
    sandbox_schema=sandbox_schema,
    mlflow_tracing=True,
    enable_rollback=True,
)
guard = LakeGuard(
    policy=policy,
    engine=SparkSessionEngine(spark, sandbox_catalog=catalog, sandbox_schema=sandbox_schema),
    contracts=[contract],
    lineage=lineage,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Safe backfill
# MAGIC The null status is filled in. Sandbox validation runs before the target write.

# COMMAND ----------

backfill = guard.run(
    f"UPDATE {orders} SET status = 'placed' WHERE status IS NULL",
    intent="backfill null order status",
)
print(backfill.outcome)
print(backfill.verdict("sandbox").detail)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Blocked drop
# MAGIC Downstream `daily_revenue` keeps this DROP from reaching the target table.

# COMMAND ----------

blocked = guard.run(
    f"DROP TABLE {orders}",
    intent="drop orders and rebuild later",
)
print(blocked.outcome)
for reason in blocked.blast.reasons:
    print(reason)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Automatic rollback
# MAGIC Sandbox is skipped so the write hits Delta, the contract fails, and
# MAGIC LakeGuard restores the pre-mutation version.

# COMMAND ----------

policy.enable_sandbox = False
rollback = guard.run(
    f"UPDATE {orders} SET amount = -1 * amount WHERE order_id = 101",
    intent="faulty sign correction",
)
print(rollback.outcome)
for statement in rollback.rollback.delta_sql:
    print(statement)
