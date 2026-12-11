"""Schema and data-contract validation."""

from __future__ import annotations

from lakeguard.contracts import (
    ColumnContract,
    TableContract,
    merge_contracts,
    type_family,
    validate_table,
)
from lakeguard.engine import LocalEngine
from lakeguard.policy import GuardrailPolicy


def _orders() -> TableContract:
    return TableContract(
        table="retail.gold.orders",
        primary_key=["order_id"],
        columns=[
            ColumnContract(name="order_id", dtype="bigint", nullable=False, unique=True),
            ColumnContract(name="amount", dtype="double", nullable=False),
            ColumnContract(name="status", dtype="string", allowed_values=["placed", "shipped"]),
        ],
        row_count={"min": 1, "max": 2},
    )


def test_type_family_normalizes_spark_and_duckdb_names():
    assert type_family("TIMESTAMP WITH TIME ZONE") == "timestamp"
    assert type_family("VARCHAR") == "string"
    assert type_family("BIGINT") == "integer"
    assert type_family("DOUBLE") == "float"


def test_contract_catches_nulls_duplicates_types_and_bounds():
    engine = LocalEngine()
    engine.execute(
        """
        CREATE TABLE retail.gold.orders (
          order_id BIGINT,
          amount DOUBLE,
          status STRING
        );
        INSERT INTO retail.gold.orders VALUES
          (1, NULL, 'placed'),
          (1, 5.0, 'nope'),
          (2, 5.0, 'placed');
        """
    )
    violations = validate_table(engine, _orders(), policy=GuardrailPolicy())
    text = " ".join(violations)
    assert "nulls" in text
    assert "duplicate" in text
    assert "outside" in text
    assert "above maximum" in text
    engine.close()


def test_missing_column_and_public_pii_are_violations():
    engine = LocalEngine()
    engine.execute(
        "CREATE TABLE retail.public.export (customer_id BIGINT); "
        "INSERT INTO retail.public.export VALUES (1);"
    )
    contract = TableContract(
        table="retail.public.export",
        classification="public",
        columns=[
            ColumnContract(name="customer_id", dtype="bigint", nullable=False),
            ColumnContract(name="email", dtype="string", pii=True),
        ],
    )
    violations = validate_table(engine, contract, policy=GuardrailPolicy())
    text = " ".join(violations)
    assert "missing column email" in text
    assert "PII column email" in text
    engine.close()


def test_merge_contracts_adds_columns_and_tightens_bounds():
    base = [_orders()]
    from lakeguard.contracts import ContractPatch

    merged = merge_contracts(
        base,
        [
            ContractPatch(
                table="retail.gold.orders",
                add_columns=[ColumnContract(name="loyalty_tier", dtype="string", nullable=False)],
                row_count_max=8,
            )
        ],
    )
    contract = merged[0]
    assert contract.column("loyalty_tier") is not None
    assert contract.row_count.max == 8
    assert contract.row_count.min == 1
