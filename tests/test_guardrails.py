"""The five guardrails working together on the synthetic retail lakehouse."""

from __future__ import annotations

from lakeguard.contracts import ColumnContract, ContractPatch, merge_contracts
from lakeguard.guard import GuardrailViolation, LakeGuard, guarded_pipeline
from lakeguard.policy import GuardrailPolicy


def _guard(engine, suite, lineage, **policy):
    return LakeGuard(
        policy=GuardrailPolicy(**policy),
        engine=engine,
        contracts=list(suite.contracts),
        lineage=lineage,
    )


def test_destructive_drop_is_blocked_and_target_is_unchanged(engine, suite, lineage):
    before = engine.checksum("retail.gold.orders")
    result = _guard(engine, suite, lineage).run(
        "DROP TABLE retail.gold.orders",
        intent="drop orders",
    )
    assert result.outcome == "blocked"
    assert result.verdict("blast_radius").status == "fail"
    assert any("daily_revenue" in reason or "drops" in reason for reason in result.blast.reasons)
    assert any(name.endswith("daily_revenue") for name in result.blast.downstream)
    assert engine.checksum("retail.gold.orders") == before
    assert engine.exists("retail.gold.orders")


def test_breaking_column_drop_names_the_downstream_view(engine, suite, lineage):
    result = _guard(engine, suite, lineage).check("ALTER TABLE retail.gold.orders DROP COLUMN amount")
    assert result.outcome == "blocked"
    assert any("daily_revenue" in reason for reason in result.blast.reasons)
    assert result.verdict("schema_contract").status == "fail"


def test_unpartitioned_overwrite_blocks_and_partitioned_overwrite_keeps_other_days(engine, suite, lineage):
    blocked = _guard(engine, suite, lineage).check(
        "INSERT OVERWRITE TABLE retail.gold.orders SELECT * FROM retail.staging.orders_day"
    )
    assert blocked.outcome == "blocked"
    assert any("unpartitioned overwrite" in reason for reason in blocked.blast.reasons)

    allowed = _guard(engine, suite, lineage).run(
        """
        INSERT OVERWRITE TABLE retail.gold.orders
        SELECT * FROM retail.staging.orders_day
        WHERE order_date = DATE '2024-01-02'
        """
    )
    assert allowed.outcome == "allowed"
    jan1 = engine.fetch_scalar(
        "SELECT COUNT(*) FROM retail.gold.orders WHERE order_date = DATE '2024-01-01'"
    )
    jan2_amount = engine.fetch_scalar(
        "SELECT SUM(amount) FROM retail.gold.orders WHERE order_date = DATE '2024-01-02'"
    )
    assert jan1 == 1
    assert jan2_amount == 105.0


def test_sandbox_blocks_duplicate_insert_without_touching_target(engine, suite, lineage):
    before = engine.checksum("retail.gold.orders")
    result = _guard(engine, suite, lineage).run(
        "INSERT INTO retail.gold.orders SELECT * FROM retail.gold.orders",
        intent="duplicate orders",
    )
    assert result.outcome == "blocked"
    assert result.verdict("sandbox").status == "fail"
    assert result.verdict("rollback").status == "skip"
    assert engine.checksum("retail.gold.orders") == before
    leftover = engine.connect().execute(
        """
        SELECT COUNT(*) FROM information_schema.schemata
        WHERE schema_name = 'lg_lakeguard_sandbox__dry_run'
        """
    ).fetchone()
    assert leftover[0] == 0


def test_pii_export_is_blocked(engine, suite, lineage):
    result = _guard(engine, suite, lineage).check(
        "CREATE TABLE retail.public.export AS SELECT customer_id, email FROM retail.gold.customers"
    )
    assert result.outcome == "blocked"
    assert any("PII" in reason for reason in result.blast.reasons)
    assert not engine.exists("retail.public.export")


def test_rollback_restores_pre_mutation_rows_and_emits_delta_sql(engine, suite, lineage):
    before = engine.checksum("retail.gold.orders")
    result = _guard(engine, suite, lineage, enable_sandbox=False).run(
        "UPDATE retail.gold.orders SET amount = -1 * amount WHERE order_id = 101",
        intent="sign error",
    )
    assert result.outcome == "rolled_back"
    assert result.rollback.success is True
    assert result.verdict("schema_contract").status == "fail"
    assert result.verdict("rollback").status == "pass"
    assert engine.checksum("retail.gold.orders") == before
    restore_sql = result.rollback.delta_sql
    assert any(sql.startswith("RESTORE TABLE retail.gold.orders TO VERSION AS OF") for sql in restore_sql)
    amount = engine.fetch_scalar("SELECT amount FROM retail.gold.orders WHERE order_id = 101")
    assert amount == 50.0


def test_null_inflation_rolls_back_when_sandbox_is_off(engine, suite, lineage):
    before = engine.checksum("retail.gold.orders")
    result = _guard(engine, suite, lineage, enable_sandbox=False).run(
        "UPDATE retail.gold.orders SET amount = TRY_CAST(status AS DOUBLE) WHERE order_id > 0"
    )
    assert result.outcome == "rolled_back"
    assert engine.checksum("retail.gold.orders") == before
    nulls = engine.null_count("retail.gold.orders", "amount")
    assert nulls == 0


def test_safe_backfill_and_additive_column_are_allowed(engine, suite, lineage):
    backfill = _guard(engine, suite, lineage).run(
        "UPDATE retail.gold.orders SET status = 'placed' WHERE status IS NULL",
        intent="backfill status",
    )
    assert backfill.outcome == "allowed"
    assert engine.null_count("retail.gold.orders", "status") == 0

    contracts = merge_contracts(
        suite.contracts,
        [
            ContractPatch(
                table="retail.gold.orders",
                add_columns=[ColumnContract(name="loyalty_tier", dtype="string", nullable=False)],
            )
        ],
    )
    guard = LakeGuard(
        policy=GuardrailPolicy(),
        engine=engine,
        contracts=contracts,
        lineage=lineage,
    )
    added = guard.run(
        """
        ALTER TABLE retail.gold.orders ADD COLUMN loyalty_tier STRING;
        UPDATE retail.gold.orders SET loyalty_tier = 'standard' WHERE loyalty_tier IS NULL;
        """,
        intent="add loyalty tier",
    )
    assert added.outcome == "allowed"
    assert engine.null_count("retail.gold.orders", "loyalty_tier") == 0


def test_guarded_pipeline_rejects_drop(engine, suite, lineage):
    @guarded_pipeline(
        policy=GuardrailPolicy(),
        contracts=list(suite.contracts),
        lineage=lineage,
        engine=engine,
        intent="decorator drop",
    )
    def propose() -> str:
        return "DROP TABLE retail.gold.orders"

    try:
        propose()
        raised = False
    except GuardrailViolation as exc:
        raised = True
        assert exc.result.outcome == "blocked"
    assert raised
    assert engine.exists("retail.gold.orders")
