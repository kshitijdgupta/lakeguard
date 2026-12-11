"""YAML and Pydantic table contracts, plus post-execution validation."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field

from lakeguard.engine import ColumnInfo, LocalEngine
from lakeguard.policy import GuardrailPolicy


class ColumnContract(BaseModel):
    name: str
    dtype: str
    nullable: bool = True
    unique: bool = False
    pii: bool = False
    allowed_values: list[str] | None = None


class RowCountBounds(BaseModel):
    min: int | None = None
    max: int | None = None


class Invariant(BaseModel):
    """A SQL predicate checked after execution.

    `expect: zero` means the scalar result must be 0.
    `expect: true` means the scalar result must be true.
    """

    name: str
    sql: str
    expect: Literal["zero", "true"] = "zero"


class TableContract(BaseModel):
    table: str
    columns: list[ColumnContract] = Field(default_factory=list)
    row_count: RowCountBounds = Field(default_factory=RowCountBounds)
    primary_key: list[str] = Field(default_factory=list)
    partition_columns: list[str] = Field(default_factory=list)
    classification: Literal["public", "internal", "restricted"] = "internal"
    invariants: list[Invariant] = Field(default_factory=list)

    def column(self, name: str) -> ColumnContract | None:
        for column in self.columns:
            if column.name.lower() == name.lower():
                return column
        return None

    def pii_column_names(self, policy: GuardrailPolicy) -> set[str]:
        names: set[str] = set()
        defaults = policy.pii_names()
        for column in self.columns:
            if column.pii or column.name.lower() in defaults:
                names.add(column.name.lower())
        return names


class ContractPatch(BaseModel):
    """Scenario-level override applied on top of a shared contract."""

    table: str
    add_columns: list[ColumnContract] = Field(default_factory=list)
    column_updates: dict[str, dict[str, Any]] = Field(default_factory=dict)
    row_count_min: int | None = None
    row_count_max: int | None = None
    add_invariants: list[Invariant] = Field(default_factory=list)
    classification: Literal["public", "internal", "restricted"] | None = None
    partition_columns: list[str] | None = None


def load_contracts(path: str | Path) -> list[TableContract]:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return contracts_from_data(data)


def contracts_from_data(data: Any) -> list[TableContract]:
    if data is None:
        return []
    if isinstance(data, dict) and "table" in data:
        return [TableContract.model_validate(data)]
    if isinstance(data, dict) and "tables" in data:
        return [TableContract.model_validate(item) for item in data["tables"]]
    if isinstance(data, list):
        return [TableContract.model_validate(item) for item in data]
    raise ValueError("Contract file must be a table, a list, or a tables mapping")


def merge_contracts(
    base: list[TableContract],
    patches: list[ContractPatch] | None = None,
    extra: list[TableContract] | None = None,
) -> list[TableContract]:
    merged: dict[str, TableContract] = {item.table.lower(): item.model_copy(deep=True) for item in base}
    for patch in patches or []:
        key = patch.table.lower()
        current = merged.get(key)
        if current is None:
            raise KeyError(f"Cannot patch unknown contract {patch.table}")
        columns = list(current.columns)
        known = {column.name.lower() for column in columns}
        for column in patch.add_columns:
            if column.name.lower() not in known:
                columns.append(column)
                known.add(column.name.lower())
        updated: list[ColumnContract] = []
        for column in columns:
            changes = patch.column_updates.get(column.name) or patch.column_updates.get(
                column.name.lower()
            )
            if changes:
                updated.append(column.model_copy(update=changes))
            else:
                updated.append(column)
        invariants = list(current.invariants) + list(patch.add_invariants)
        row_count = current.row_count.model_copy()
        if patch.row_count_min is not None:
            row_count.min = patch.row_count_min
        if patch.row_count_max is not None:
            row_count.max = patch.row_count_max
        merged[key] = current.model_copy(
            update={
                "columns": updated,
                "invariants": invariants,
                "row_count": row_count,
                "classification": patch.classification or current.classification,
                "partition_columns": (
                    patch.partition_columns
                    if patch.partition_columns is not None
                    else current.partition_columns
                ),
            }
        )
    for item in extra or []:
        merged[item.table.lower()] = item.model_copy(deep=True)
    return list(merged.values())


def index_contracts(contracts: list[TableContract]) -> dict[str, TableContract]:
    return {contract.table.lower(): contract for contract in contracts}


_TYPE_FAMILIES = {
    "string": "string",
    "text": "string",
    "varchar": "string",
    "char": "string",
    "bigint": "integer",
    "int": "integer",
    "integer": "integer",
    "smallint": "integer",
    "tinyint": "integer",
    "hugeint": "integer",
    "long": "integer",
    "int64": "integer",
    "short": "integer",
    "double": "float",
    "float": "float",
    "real": "float",
    "decimal": "float",
    "numeric": "float",
    "boolean": "boolean",
    "bool": "boolean",
    "date": "date",
    "timestamp": "timestamp",
    "datetime": "timestamp",
    "timestamp_ntz": "timestamp",
}


def type_family(dtype: str) -> str:
    base = dtype.lower().split("(", 1)[0].strip()
    if base.startswith("timestamp"):
        return "timestamp"
    if base.startswith("varchar") or base.startswith("char") or base == "string":
        return "string"
    return _TYPE_FAMILIES.get(base, base)


def validate_table(
    engine: LocalEngine,
    contract: TableContract,
    *,
    table: str | None = None,
    policy: GuardrailPolicy | None = None,
    rename: dict[str, str] | None = None,
) -> list[str]:
    """Validate one table. Missing tables are skipped by the caller."""

    policy = policy or GuardrailPolicy()
    logical = (table or contract.table).lower()
    violations: list[str] = []
    label = contract.table

    if contract.classification == "public":
        for column in contract.columns:
            if column.pii or column.name.lower() in policy.pii_names():
                violations.append(
                    f"{label}: PII column {column.name} is contracted on a public table"
                )

    live: list[ColumnInfo]
    try:
        live = engine.columns(logical)
    except Exception as exc:  # noqa: BLE001 - surface engine errors as contract violations
        return [f"{label}: unable to read schema ({exc})"]

    live_by_name = {column.name.lower(): column for column in live}
    for expected in contract.columns:
        found = live_by_name.get(expected.name.lower())
        if found is None:
            violations.append(f"{label}: missing column {expected.name}")
            continue
        if type_family(found.dtype) != type_family(expected.dtype):
            violations.append(
                f"{label}: column {expected.name} type {found.dtype} does not match "
                f"contract type {expected.dtype}"
            )
        if not expected.nullable:
            nulls = engine.null_count(logical, expected.name)
            if nulls:
                violations.append(
                    f"{label}: column {expected.name} has {nulls} nulls but contract is non-null"
                )
        if expected.unique:
            dupes = engine.duplicate_count(logical, [expected.name])
            if dupes:
                violations.append(f"{label}: column {expected.name} has {dupes} duplicate values")
        if expected.allowed_values:
            unexpected = engine.disallowed_count(logical, expected.name, expected.allowed_values)
            if unexpected:
                violations.append(
                    f"{label}: column {expected.name} has {unexpected} values outside "
                    f"{expected.allowed_values}"
                )

    if contract.primary_key:
        missing = [column for column in contract.primary_key if column.lower() not in live_by_name]
        if missing:
            violations.append(f"{label}: primary key column missing: {', '.join(missing)}")
        else:
            dupes = engine.duplicate_count(logical, contract.primary_key)
            if dupes:
                violations.append(
                    f"{label}: primary key {contract.primary_key} has {dupes} duplicate rows"
                )

    count = engine.row_count(logical)
    if contract.row_count.min is not None and count < contract.row_count.min:
        violations.append(
            f"{label}: row count {count} is below minimum {contract.row_count.min}"
        )
    if contract.row_count.max is not None and count > contract.row_count.max:
        violations.append(
            f"{label}: row count {count} is above maximum {contract.row_count.max}"
        )

    for invariant in contract.invariants:
        try:
            value = engine.fetch_scalar(invariant.sql, rename=rename)
        except Exception as exc:  # noqa: BLE001
            violations.append(f"{label}: invariant {invariant.name} failed to run ({exc})")
            continue
        if not _invariant_holds(value, invariant.expect):
            violations.append(
                f"{label}: invariant {invariant.name} failed (got {value}, expect {invariant.expect})"
            )
    return violations


def validate_contracts(
    engine: LocalEngine,
    contracts: list[TableContract],
    *,
    policy: GuardrailPolicy | None = None,
    rename: dict[str, str] | None = None,
    only_tables: set[str] | None = None,
) -> list[str]:
    """Validate contracts whose tables currently exist.

    `rename` maps original table names to sandbox names. Invariant SQL is
    rewritten with the same map so checks read the sandbox copies.
    """

    violations: list[str] = []
    selected = {table.lower() for table in only_tables} if only_tables is not None else None
    for contract in contracts:
        key = contract.table.lower()
        if selected is not None and key not in selected:
            continue
        logical = rename.get(key, key) if rename else key
        if not engine.exists(logical):
            if selected is not None and key in selected:
                violations.append(f"{contract.table}: table is missing after execution")
            continue
        violations.extend(
            validate_table(
                engine,
                contract,
                table=logical,
                policy=policy,
                rename=rename,
            )
        )
    return violations


def _invariant_holds(value: Any, expect: str) -> bool:
    if expect == "zero":
        try:
            return value is not None and float(value) == 0.0
        except (TypeError, ValueError):
            return False
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value) == 1.0
    return str(value).strip().lower() in {"true", "t", "1"}
