"""Local lakehouse engine with transactional snapshots.

The engine executes Spark-dialect SQL on DuckDB. Table versions are real
copies taken before a mutation. Restoring a version replaces the live table,
which is the local equivalent of Delta `RESTORE TABLE ... TO VERSION AS OF`.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

import duckdb
from sqlglot import exp

from lakeguard.sqlutil import (
    create_target,
    insert_target,
    iter_tables,
    logical_name,
    parse_sql,
    partition_spec,
    physical_fq,
    physicalize,
    split_logical,
    where_partition_predicate,
)


@dataclass
class ColumnInfo:
    name: str
    dtype: str
    nullable: bool


@dataclass
class _Snapshot:
    version: int
    kind: str
    table: str | None = None
    definition: str | None = None
    object_kind: str = "table"


@dataclass
class LocalEngine:
    """In-process catalog used for tests, the CLI, and the benchmark."""

    path: str = ":memory:"
    partition_columns: dict[str, list[str]] = field(default_factory=dict)
    _connection: duckdb.DuckDBPyConnection | None = field(default=None, init=False, repr=False)
    _history: dict[str, list[_Snapshot]] = field(default_factory=dict, init=False, repr=False)
    _tmp_seq: int = field(default=0, init=False, repr=False)

    def connect(self) -> duckdb.DuckDBPyConnection:
        if self._connection is None:
            self._connection = duckdb.connect(self.path)
            self._connection.execute("PRAGMA threads=1")
            self._connection.execute('CREATE SCHEMA IF NOT EXISTS "lg_snapshots"')
            self._connection.execute('CREATE SCHEMA IF NOT EXISTS "lg_tmp"')
        return self._connection

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def execute(self, sql: str, *, rename=None) -> None:
        for expression in parse_sql(sql):
            if rename is not None:
                expression = _rename_expression(expression, rename)
            self._execute_expression(expression)

    def _execute_expression(self, expression: exp.Expression) -> None:
        self._ensure_schemas(expression)
        if isinstance(expression, exp.Insert) and expression.args.get("overwrite"):
            self._execute_overwrite(expression)
            return
        if (
            isinstance(expression, exp.Create)
            and str(expression.args.get("kind") or "").upper() == "TABLE"
            and expression.args.get("replace")
            and expression.expression is not None
        ):
            target = create_target(expression)
            if target is None:
                raise ValueError("CREATE OR REPLACE is missing a target table")
            self._replace_from_select(target, expression.expression)
            return
        rendered = physicalize(expression).sql(dialect="duckdb")
        self.connect().execute(rendered)

    def _execute_overwrite(self, expression: exp.Insert) -> None:
        target_name, target_table = insert_target(expression)
        if target_name is None or target_table is None or expression.expression is None:
            raise ValueError("INSERT OVERWRITE is missing a target or source query")
        bare = target_table.copy()
        bare.set("partition", None)
        pairs = partition_spec(target_table)
        partition_cols = {column.lower() for column in self.partition_columns.get(target_name, [])}
        if pairs:
            predicate = " AND ".join(f"{name} = {literal}" for name, literal in pairs)
            self._delete_where(target_name, predicate)
            self._insert_select(bare, expression.expression)
            return
        predicate = where_partition_predicate(expression.expression, partition_cols)
        if predicate:
            self._delete_where(target_name, predicate)
            self._insert_select(bare, expression.expression)
            return
        self._replace_from_select(target_name, expression.expression)

    def _delete_where(self, table: str, predicate: str) -> None:
        self.ensure(table)
        self.connect().execute(f"DELETE FROM {physical_fq(table)} WHERE {predicate}")

    def _insert_select(self, table: exp.Table, query: exp.Expression) -> None:
        insert = exp.Insert(this=table.copy(), expression=query.copy())
        self.connect().execute(physicalize(insert).sql(dialect="duckdb"))

    def _replace_from_select(self, table: str, query: exp.Expression) -> None:
        self.ensure(table)
        self._tmp_seq += 1
        temporary = f'"lg_tmp"."repl_{self._tmp_seq}"'
        select_sql = physicalize(query).sql(dialect="duckdb")
        connection = self.connect()
        connection.execute(f"CREATE TABLE {temporary} AS {select_sql}")
        self._drop_object(table)
        connection.execute(f"CREATE TABLE {physical_fq(table)} AS SELECT * FROM {temporary}")
        connection.execute(f"DROP TABLE {temporary}")

    def _ensure_schemas(self, expression: exp.Expression) -> None:
        for table in iter_tables(expression):
            self.ensure(logical_name(table))

    def ensure(self, logical: str) -> None:
        schema, _table = split_logical(logical)
        self.connect().execute(f"CREATE SCHEMA IF NOT EXISTS {physical_schema_sql(schema)}")

    def exists(self, logical: str) -> bool:
        schema, table = split_logical(logical)
        row = self.connect().execute(
            """
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_schema = ? AND table_name = ?
            """,
            [schema, table],
        ).fetchone()
        return bool(row and row[0])

    def columns(self, logical: str) -> list[ColumnInfo]:
        schema, table = split_logical(logical)
        rows = self.connect().execute(
            """
            SELECT column_name, data_type, is_nullable
            FROM information_schema.columns
            WHERE table_schema = ? AND table_name = ?
            ORDER BY ordinal_position
            """,
            [schema, table],
        ).fetchall()
        return [
            ColumnInfo(name=row[0], dtype=row[1], nullable=str(row[2]).upper() == "YES")
            for row in rows
        ]

    def row_count(self, logical: str) -> int:
        value = self.fetch_scalar(f"SELECT COUNT(*) FROM {logical}")
        return int(value or 0)

    def null_count(self, logical: str, column: str) -> int:
        value = self.fetch_scalar(
            f"SELECT COALESCE(SUM(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END), 0) FROM {logical}"
        )
        return int(value or 0)

    def duplicate_count(self, logical: str, columns: list[str]) -> int:
        listed = ", ".join(columns)
        value = self.fetch_scalar(
            "SELECT COUNT(*) FROM ("
            f"SELECT {listed} FROM {logical} GROUP BY {listed} HAVING COUNT(*) > 1"
            ") AS dupes"
        )
        return int(value or 0)

    def disallowed_count(self, logical: str, column: str, allowed: list[str]) -> int:
        quoted = ", ".join("'" + value.replace("'", "''") + "'" for value in allowed)
        value = self.fetch_scalar(
            f"SELECT COUNT(*) FROM {logical} WHERE {column} IS NOT NULL AND {column} NOT IN ({quoted})"
        )
        return int(value or 0)

    def fetch_scalar(self, sql: str, *, rename=None) -> Any:
        expression = parse_sql(sql)[0]
        if rename is not None:
            expression = _rename_expression(expression, rename)
        rendered = physicalize(expression).sql(dialect="duckdb")
        row = self.connect().execute(rendered).fetchone()
        if not row:
            return None
        return row[0]

    def checksum(self, logical: str) -> str:
        if not self.exists(logical):
            return "missing"
        columns = [column.name for column in self.columns(logical)]
        rows = self.connect().execute(f"SELECT * FROM {physical_fq(logical)}").fetchall()
        ordered = sorted(rows, key=lambda row: tuple(str(value) for value in row))
        payload = json.dumps({"columns": columns, "rows": ordered}, default=str, sort_keys=True)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def clone_table(self, source: str, destination: str) -> None:
        if not self.exists(source):
            raise ValueError(f"Cannot clone missing table {source}")
        self.ensure(destination)
        source_sql = physical_fq(source)
        dest_sql = physical_fq(destination)
        self._drop_object(destination)
        self.connect().execute(f"CREATE TABLE {dest_sql} AS SELECT * FROM {source_sql}")

    def drop_schema_of(self, logical: str) -> None:
        schema, _table = split_logical(logical)
        self.connect().execute(f"DROP SCHEMA IF EXISTS {physical_schema_sql(schema)} CASCADE")

    def snapshot(self, logical: str) -> int:
        logical = logical.lower()
        version = len(self._history.get(logical, []))
        if not self.exists(logical):
            snap = _Snapshot(version=version, kind="absent")
        else:
            object_kind = self._object_kind(logical)
            if object_kind == "view":
                definition = self._view_definition(logical)
                snap = _Snapshot(
                    version=version,
                    kind="view",
                    definition=definition,
                    object_kind="view",
                )
            else:
                snap_name = _snapshot_table(logical, version)
                self.connect().execute(
                    f"CREATE OR REPLACE TABLE {snap_name} AS SELECT * FROM {physical_fq(logical)}"
                )
                snap = _Snapshot(version=version, kind="table", table=snap_name, object_kind="table")
        self._history.setdefault(logical, []).append(snap)
        return version

    def restore(self, logical: str, version: int) -> None:
        logical = logical.lower()
        history = self._history.get(logical, [])
        match = next((item for item in history if item.version == version), None)
        if match is None:
            raise ValueError(f"No snapshot {version} for {logical}")
        fq_name = physical_fq(logical)
        connection = self.connect()
        if match.kind == "absent":
            self._drop_object(logical)
            return
        if match.kind == "view":
            self._drop_object(logical)
            if match.definition:
                connection.execute(match.definition)
            return
        if match.table is None:
            raise ValueError(f"Snapshot {version} for {logical} has no data")
        self.ensure(logical)
        self._drop_object(logical)
        connection.execute(f"CREATE TABLE {fq_name} AS SELECT * FROM {match.table}")

    def restore_statement(self, logical: str, version: int) -> str:
        """Delta restore SQL for the audit trail.

        Local versions are snapshot ids. A snapshot taken when the table did
        not exist restores by dropping the table.
        """

        from lakeguard.databricks import restore_table_sql

        logical = logical.lower()
        match = next(
            (item for item in self._history.get(logical, []) if item.version == version),
            None,
        )
        if match is None or match.kind == "absent":
            return f"DROP TABLE IF EXISTS {logical}"
        return restore_table_sql(logical, version)

    def _drop_object(self, logical: str) -> None:
        if not self.exists(logical):
            return
        fq_name = physical_fq(logical)
        if self._object_kind(logical) == "view":
            self.connect().execute(f"DROP VIEW IF EXISTS {fq_name}")
        else:
            self.connect().execute(f"DROP TABLE IF EXISTS {fq_name}")

    def _object_kind(self, logical: str) -> str:
        schema, table = split_logical(logical)
        row = self.connect().execute(
            """
            SELECT table_type
            FROM information_schema.tables
            WHERE table_schema = ? AND table_name = ?
            """,
            [schema, table],
        ).fetchone()
        if not row:
            return "missing"
        return "view" if "VIEW" in str(row[0]).upper() else "table"

    def _view_definition(self, logical: str) -> str:
        schema, table = split_logical(logical)
        row = self.connect().execute(
            """
            SELECT view_definition
            FROM information_schema.views
            WHERE table_schema = ? AND table_name = ?
            """,
            [schema, table],
        ).fetchone()
        if not row or not row[0]:
            return ""
        return f"CREATE VIEW {physical_fq(logical)} AS {row[0]}"


def physical_schema_sql(schema: str) -> str:
    return '"' + schema.replace('"', '""') + '"'


def _snapshot_table(logical: str, version: int) -> str:
    schema, table = split_logical(logical)
    leaf = f"{schema}__{table}__v{version}"
    return f'"lg_snapshots".{physical_schema_sql(leaf)}'


def _rename_expression(expression: exp.Expression, rename) -> exp.Expression:
    from lakeguard.sqlutil import retarget

    def _apply(name: str) -> str:
        mapped = rename(name) if not isinstance(rename, dict) else rename.get(name, name)
        return mapped

    if isinstance(rename, dict):
        return retarget(expression, lambda name: rename.get(name, name))
    return retarget(expression, _apply)


def sandbox_name(logical: str, catalog: str, schema: str) -> str:
    flat = logical.lower().replace(".", "__")
    return f"{catalog}.{schema}.{flat}"


def sandbox_rename(catalog: str, schema: str):
    def _rename(logical: str) -> str:
        return sandbox_name(logical, catalog, schema)

    return _rename
