"""Databricks Unity Catalog and Delta Lake command helpers.

These functions build the SQL a workspace runs for sandbox clones and
time-travel restore. The local engine performs the equivalent snapshot
restore itself. `SparkSessionEngine` sends the same commands to a live
Spark session when one is available.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

from lakeguard.engine import LocalEngine, sandbox_name


def create_sandbox_schema_sql(catalog: str, schema: str) -> str:
    return f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}"


def deep_clone_sql(source: str, destination: str) -> str:
    return f"CREATE OR REPLACE TABLE {destination} DEEP CLONE {source}"


def restore_table_sql(table: str, version: int) -> str:
    return f"RESTORE TABLE {table} TO VERSION AS OF {version}"


def describe_history_sql(table: str) -> str:
    return f"DESCRIBE HISTORY {table}"


def sandbox_table_name(source: str, catalog: str, schema: str) -> str:
    return sandbox_name(source, catalog, schema)


def content_checksum_sql(logical: str, columns: list[str]) -> str:
    """Spark SQL for an order-independent SHA-256 of row content.

    The digest is ``sha2(schema + '|' + sorted row hashes, 256)``. Column
    names are sorted. A null becomes the sentinel ``0`` and any other value
    becomes ``1`` plus its string form, so nulls do not collide with text.
    ``sort_array(collect_list(...))`` keeps duplicate rows and ignores row
    order. An empty table folds to an empty hash list, which is the schema
    alone.
    """

    ordered = _sorted_column_names(columns)
    schema = ",".join(ordered)
    pieces: list[str] = []
    for name in ordered:
        ident = _spark_quote_ident(name)
        encoded = f"CASE WHEN {ident} IS NULL THEN '0' ELSE concat('1', CAST({ident} AS STRING)) END"
        pieces.append(f"sha2(concat({_spark_string_literal(name + '=')}, {encoded}), 256)")
    if pieces:
        row_hash = "sha2(concat_ws(',', " + ", ".join(pieces) + "), 256)"
        folded = f"coalesce(concat_ws(',', sort_array(collect_list({row_hash}))), '')"
    else:
        folded = "''"
    return (
        "SELECT sha2(concat("
        + _spark_string_literal(schema)
        + ", '|', "
        + folded
        + "), 256) AS checksum FROM "
        + logical
    )


def empty_content_checksum(columns: list[str]) -> str:
    """Digest used when the aggregate returns no row, matching an empty table."""

    schema = ",".join(_sorted_column_names(columns))
    return hashlib.sha256(f"{schema}|".encode()).hexdigest()


def _sorted_column_names(columns: list[str]) -> list[str]:
    return sorted(columns, key=lambda name: (name.lower(), name))


def _spark_string_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _spark_quote_ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


@dataclass
class SparkSessionEngine:
    """Delta-aware engine backed by a Spark session.

    Contract checks still run through SQL issued on the session. Snapshots
    record the current Delta version from `DESCRIBE HISTORY`. Rollback runs
    `RESTORE TABLE ... TO VERSION AS OF`. Sandbox copies use `DEEP CLONE`.
    """

    spark: Any
    sandbox_catalog: str = "lakeguard_sandbox"
    sandbox_schema: str = "dry_run"
    partition_columns: dict[str, list[str]] = field(default_factory=dict)
    _versions: dict[str, list[int | None]] = field(default_factory=dict, init=False, repr=False)
    commands: list[str] = field(default_factory=list, init=False, repr=False)

    def execute(self, sql: str, *, rename=None) -> None:
        statement = sql
        if rename is not None:
            from lakeguard.sqlutil import retarget_sql

            statement = retarget_sql(
                sql, rename if not isinstance(rename, dict) else (lambda name: rename.get(name, name))
            )
        self._sql(statement)

    def exists(self, logical: str) -> bool:
        try:
            self._sql(f"DESCRIBE TABLE {logical}")
            return True
        except Exception:
            return False

    def columns(self, logical: str):
        from lakeguard.engine import ColumnInfo

        frame = self._sql(f"DESCRIBE TABLE {logical}")
        rows = _collect(frame)
        columns = []
        for row in rows:
            name = _field(row, "col_name", 0)
            dtype = _field(row, "data_type", 1)
            if not name or str(name).startswith("#"):
                break
            columns.append(ColumnInfo(name=str(name), dtype=str(dtype), nullable=True))
        return columns

    def row_count(self, logical: str) -> int:
        return int(self.fetch_scalar(f"SELECT COUNT(*) FROM {logical}") or 0)

    def null_count(self, logical: str, column: str) -> int:
        value = self.fetch_scalar(
            f"SELECT COALESCE(SUM(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END), 0) FROM {logical}"
        )
        return int(value or 0)

    def duplicate_count(self, logical: str, columns: list[str]) -> int:
        listed = ", ".join(columns)
        value = self.fetch_scalar(
            f"SELECT COUNT(*) FROM (SELECT {listed} FROM {logical} GROUP BY {listed} HAVING COUNT(*) > 1)"
        )
        return int(value or 0)

    def disallowed_count(self, logical: str, column: str, allowed: list[str]) -> int:
        quoted = ", ".join("'" + value.replace("'", "''") + "'" for value in allowed)
        value = self.fetch_scalar(
            f"SELECT COUNT(*) FROM {logical} WHERE {column} IS NOT NULL AND {column} NOT IN ({quoted})"
        )
        return int(value or 0)

    def fetch_scalar(self, sql: str, *, rename=None):
        statement = sql
        if rename is not None:
            from lakeguard.sqlutil import retarget_sql

            mapping = rename if not isinstance(rename, dict) else (lambda name: rename.get(name, name))
            statement = retarget_sql(sql, mapping)
        row = _collect(self._sql(statement))
        if not row:
            return None
        return _field(row[0], None, 0)

    def checksum(self, logical: str) -> str:
        """Order-independent SHA-256 of the table's row content.

        Column names are sorted, so physical order does not change the
        digest. Each row is hashed from those columns. Nulls use a sentinel
        that cannot collide with a string value. Spark sorts the row hashes
        before the final SHA-256, so row order does not matter and duplicate
        rows stay visible. An empty table hashes the schema alone. A missing
        table returns ``missing``.
        """

        if not self.exists(logical):
            return "missing"
        columns = [column.name for column in self.columns(logical)]
        value = self.fetch_scalar(content_checksum_sql(logical, columns))
        if value is None:
            return empty_content_checksum(columns)
        return str(value)

    def clone_table(self, source: str, destination: str) -> None:
        self._sql(create_sandbox_schema_sql(self.sandbox_catalog, self.sandbox_schema))
        self._sql(deep_clone_sql(source, destination))

    def drop_schema_of(self, logical: str) -> None:
        parts = logical.split(".")
        if len(parts) >= 2:
            self._sql(f"DROP SCHEMA IF EXISTS {parts[0]}.{parts[1]} CASCADE")

    def snapshot(self, logical: str) -> int:
        version = self._current_version(logical)
        history = self._versions.setdefault(logical.lower(), [])
        history.append(version)
        return len(history) - 1

    def restore(self, logical: str, version: int) -> None:
        self._sql(self.restore_statement(logical, version))

    def restore_statement(self, logical: str, version: int) -> str:
        recorded = self._versions.get(logical.lower(), [])
        if version < 0 or version >= len(recorded):
            raise ValueError(f"No snapshot {version} for {logical}")
        delta_version = recorded[version]
        if delta_version is None:
            return f"DROP TABLE IF EXISTS {logical}"
        return restore_table_sql(logical, int(delta_version))

    def ensure(self, logical: str) -> None:
        return None

    def _current_version(self, logical: str) -> int | None:
        try:
            rows = _collect(self._sql(describe_history_sql(logical) + " LIMIT 1"))
        except Exception:
            return None
        if not rows:
            return None
        value = _field(rows[0], "version", 0)
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def _sql(self, statement: str):
        self.commands.append(statement)
        return self.spark.sql(statement)


def _collect(frame: Any) -> list[Any]:
    if frame is None:
        return []
    if hasattr(frame, "collect"):
        return list(frame.collect())
    return list(frame)


def _field(row: Any, name: str | None, index: int) -> Any:
    if isinstance(row, dict):
        if name and name in row:
            return row[name]
        return list(row.values())[index]
    if name and hasattr(row, "asDict"):
        data = row.asDict(recursive=True)
        if name in data:
            return data[name]
    if name and hasattr(row, name):
        return getattr(row, name)
    try:
        return row[index]
    except Exception:
        return None


def local_engine_for_tests() -> LocalEngine:
    return LocalEngine()
