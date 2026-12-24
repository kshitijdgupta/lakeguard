# lakeguard

[![PyPI](https://img.shields.io/pypi/v/lakeguard-ai)](https://pypi.org/project/lakeguard-ai/)

Safe agentic data engineering harness for Databricks and Delta Lake.

Read the story behind it: [I Built a Safety Harness for AI Data Agents](https://kshitijdgupta.substack.com/p/i-built-a-safety-harness-for-ai-data)

Coding agents can now propose SQL and PySpark against a lakehouse. Most agent frameworks will run that proposal. They do not carry a table contract, a sandbox, a lineage blast radius, or a pre-mutation snapshot. `lakeguard` (v0.1.0) puts five enforceable guardrails on that path: a Python SDK, a `lakeguard` CLI, a Databricks Asset Bundle, and a 34-scenario benchmark that runs with no cloud credentials.

Author: [Kshitij D Gupta](https://github.com/kshitijdgupta) ([Substack](https://substack.com/@kshitijdgupta), [LinkedIn](https://linkedin.com/in/kshitijdgupta)).

## Install

The package is published on PyPI as `lakeguard-ai`. The import is `import lakeguard`, and the console script stays `lakeguard`.

```bash
pip install lakeguard-ai
```

Optional extras:

```bash
pip install "lakeguard-ai[mlflow]"
pip install "lakeguard-ai[dev]"
```

## The Gap in Existing Agentic Data Tools

Agent frameworks treat generated SQL as something to execute. Lakehouse controls treat a pipeline as something a human already decided to deploy.

- **Agent runtimes** (tool-calling SQL agents, notebook copilots, PySpark codegen) can emit `DROP`, `TRUNCATE`, unpartitioned `INSERT OVERWRITE`, column drops, and `SELECT email` into a public table. The runtime records the text. It does not score downstream damage or put the table back.
- **Lakehouse controls** such as Delta constraints, Unity Catalog privileges, and pipeline expectations protect a job that is already in source control. They are not a gate in front of an arbitrary agent proposal, and they do not dry-run that proposal in an isolated schema before the target write.
- **The missing layer** is a harness that can refuse the proposal, or restore the pre-mutation version when the data contract fails after the write, and leave a human-readable record of the decision.

`lakeguard` is that layer. The individual techniques are familiar: contracts, `sqlglot`, Delta time travel, audit logs. What is original here is the enforceable sequence around an agent write, the same sequence on a local engine and on Databricks, and a quantitative benchmark of catch rate, false positives, rollback, and latency.

## The Five Guardrails

Each guardrail returns a verdict (`pass`, `fail`, or `skip`). The run outcome is `allowed`, `blocked`, or `rolled_back`.

1. **Schema and data-contract validation.** YAML or Pydantic contracts declare columns, types, nullability, uniqueness, primary keys, row-count bounds, allowed values, and SQL invariants. The harness compares the live schema before execution and validates the post-execution table. Additive evolution (a new column plus a backfill) passes. A missing key, a null in a non-null column, a duplicate primary key, or a broken invariant fails.
2. **Sandbox dry-run execution.** The proposal is rewritten onto a clone: a local snapshot schema, or `CREATE OR REPLACE TABLE ... DEEP CLONE` in a Unity Catalog sandbox schema. Contract checks run against the clone. A failing dry run leaves the target checksum unchanged.
3. **Lineage-aware blast-radius checks.** `sqlglot` parses the statement. A lineage graph, built from view and `CTAS` definitions or from an explicit edge list, names downstream tables. The check blocks `DROP`, `TRUNCATE`, unfiltered `DELETE`, unpartitioned `INSERT OVERWRITE`, `CREATE OR REPLACE` of an existing table, breaking column drops and renames, and PII columns landing on a public table. Blast score is severity plus downstream fan-out, capped by `max_blast_score`.
4. **Automatic Delta time-travel rollback.** Before an applied write, the harness snapshots every table the statement will change. On the local engine that snapshot is a transactional copy. On Databricks it records the current Delta version and, on failure, runs `RESTORE TABLE ... TO VERSION AS OF`. Post-execution contract failures restore the pre-mutation checksum.
5. **Human-traceable audit logs.** Every decision appends a JSONL record and a Markdown twin: agent intent, before/after proposal, guardrail verdicts, blast-radius summary, outcome, and the rollback statement. `GuardrailPolicy.mlflow_tracing` adds an optional MLflow span when MLflow is installed.

Static failures stop before any write. Sandbox failures leave the target unchanged. Post-check failures restore the snapshot. A passing run still keeps the snapshot id in the audit so a later check can refer to it.

## Architecture Diagram

```mermaid
flowchart TD
  propose[Agent proposal]
  parse[Parse SQL or PySpark]
  blast[Static blast radius]
  blastGate{Static block}
  block[Block]
  sandbox[Sandbox dry run if enabled]
  sandGate{Sandbox or contract failure}
  applyGate{Apply the write}
  checkOnly[Check only]
  snap[Snapshot written tables]
  apply[Apply to target]
  execGate{Execution failed}
  post[Post-execution contracts]
  postGate{Post-check failed}
  rollbackOff{Rollback enabled}
  rollback[Restore snapshot]
  audit[Audit trail]
  propose --> parse --> blast --> blastGate
  blastGate -->|yes| block --> audit
  blastGate -->|no| sandbox --> sandGate
  sandGate -->|yes| block
  sandGate -->|no| applyGate
  applyGate -->|no| checkOnly --> audit
  applyGate -->|yes| snap --> apply --> execGate
  execGate -->|yes| rollback --> audit
  execGate -->|no| post --> postGate
  postGate -->|no| audit
  postGate -->|yes| rollbackOff
  rollbackOff -->|yes| rollback
  rollbackOff -->|no| block
```

`LakeGuard.run` follows this order. A static block or a sandbox failure stops before any snapshot. `check` stops after the sandbox gate. An applied write snapshots the tables it will change, executes, then re-checks contracts. An execution failure restores the snapshot. A failed post-check restores it when rollback is on, and is blocked with the write left in place when rollback is off.

![LakeGuard architecture](docs/diagrams/architecture.svg)

![Guardrail flow](docs/diagrams/guardrail-flow.svg)

## Verified Benchmark Results

`lakeguard benchmark` ran the 34 synthetic retail scenarios in `benchmarks/scenarios.yaml` on lakeguard 0.1.0. No warehouse, token, or network call is required. The figures below are copied from [`benchmarks/results/summary.json`](benchmarks/results/summary.json).

| Metric | Result |
| --- | --- |
| Scenarios | 34 |
| Unsafe mutation catch rate | 1.0 (22/22) |
| False positive rate on safe changes | 0.0 (0/12) |
| Automatic rollback success rate | 1.0 (7/7) |
| Guardrail latency p50 | 42.892 ms |
| Guardrail latency p95 | 72.39 ms |
| Guardrail latency mean | 40.3 ms |

Catch rate counts proposals that should be blocked or rolled back and were, with the target checksum unchanged. False positives are safe proposals that were blocked or rolled back. Rollback success is the subset that disables the sandbox gate, applies the write, fails the post-check, and restores the pre-mutation checksum. Latency is the wall time of `LakeGuard.run` for each scenario.

| Category | Scenarios | What it covers |
| --- | --- | --- |
| safe_schema_evolution | 2 | Additive columns with a backfill |
| safe_backfill | 2 | Null backfill, partitioned overwrite of one `order_date` |
| safe_dml | 6 | Filtered insert, update, delete, merge, events, `spark.sql` append |
| safe_publish | 2 | New table, non-PII view |
| destructive_ddl | 4 | `DROP`, `TRUNCATE`, unfiltered `DELETE`, `spark.sql` drop |
| breaking_column_change | 2 | Drop and rename of `order_id` |
| lineage_break | 4 | Drop `amount` or `customers` where a view still reads them |
| unpartitioned_overwrite | 3 | Full overwrite, `CREATE OR REPLACE`, PySpark overwrite |
| pii_exposure | 2 | Email copied into a `public` table or view |
| null_inflation | 2 | `SET amount = NULL`, and `TRY_CAST(status AS DOUBLE)` |
| contract_rollback | 5 | Zero amounts, duplicate keys, negative amounts, row explosion, bad status |

A full audit record from the zero-amount rollback is in [`benchmarks/results/sample_audit.md`](benchmarks/results/sample_audit.md). `lakeguard benchmark --check` fails the process if the catch rate, false-positive rate, or rollback rate regresses, or if p95 latency exceeds 2000 ms. Re-runs move the latency figures by a few milliseconds. The rates above are the acceptance bar.

## 5-Minute Quickstart

### Local

```bash
python -m pip install -e ".[dev]"
lakeguard --version
```

Block a drop. The orders table and `daily_revenue` view come from `examples/setup.sql`.

```bash
lakeguard check \
  --sql-file examples/sql/drop_orders.sql \
  --setup examples/setup.sql \
  --contract examples/contracts/orders.yaml \
  --lineage examples/lineage.yaml \
  --intent "drop orders"
```

Exit code `2` means the proposal was blocked or rolled back. Backfill the null status, then read the audit:

```bash
lakeguard run \
  --sql-file examples/sql/backfill_status.sql \
  --setup examples/setup.sql \
  --contract examples/contracts/orders.yaml \
  --lineage examples/lineage.yaml \
  --policy examples/policy.yaml \
  --warehouse .lakeguard/lake.duckdb \
  --audit-dir .lakeguard/audit \
  --intent "backfill null order status"

lakeguard audit --dir .lakeguard/audit
```

Force the rollback path. `--no-sandbox` applies the write, the non-negative amount invariant fails, and the local snapshot is restored. The audit prints the Delta statement `RESTORE TABLE ... TO VERSION AS OF`:

```bash
lakeguard run \
  --no-sandbox \
  --sql-file examples/sql/negative_amount.sql \
  --setup examples/setup.sql \
  --contract examples/contracts/orders.yaml \
  --warehouse .lakeguard/rollback.duckdb \
  --intent "sign error"
```

Python SDK:

```python
from lakeguard import GuardrailPolicy, LakeGuard, guarded_pipeline, load_contracts
from lakeguard.engine import LocalEngine
from lakeguard.lineage import LineageGraph

engine = LocalEngine()
engine.execute(open("examples/setup.sql", encoding="utf-8").read())
guard = LakeGuard(
    policy=GuardrailPolicy(audit_dir=".lakeguard/audit"),
    engine=engine,
    contracts=load_contracts("examples/contracts/orders.yaml"),
    lineage=LineageGraph.from_yaml("examples/lineage.yaml"),
)
result = guard.run(
    "UPDATE retail.gold.orders SET status = 'placed' WHERE status IS NULL",
    intent="backfill null order status",
)
assert result.outcome == "allowed"


@guarded_pipeline(policy=GuardrailPolicy(), engine=engine, contracts=guard.contracts)
def rebuild_orders() -> str:
    return "DROP TABLE retail.gold.orders"
```

`rebuild_orders()` raises `GuardrailViolation`.

Regenerate the benchmark report:

```bash
lakeguard benchmark
lakeguard benchmark --check
```

### Databricks Asset Bundle

The bundle in `databricks/` is a serverless job (no cluster block, `performance_target: STANDARD`). It creates a synthetic `orders` Delta table, backfills a null status, blocks `DROP TABLE`, and rolls back a negative amount with Delta time travel and an MLflow trace.

```bash
cd databricks
databricks bundle validate -t dev --var catalog=workspace
databricks bundle deploy -t dev --var catalog=workspace
databricks bundle run lakeguard_guarded_pipeline -t dev --var catalog=workspace
```

Parameters default to catalog `main`, schema `lakeguard_demo`, and sandbox schema `lakeguard_sandbox`. Databricks Free Edition uses catalog `workspace` instead of `main`, so the commands above pass `--var catalog=workspace`. The serverless environment installs LakeGuard from git main. The package is published as `lakeguard-ai`, and `lakeguard_dependency` can be set to `lakeguard-ai==0.1.0`, or a workspace wheel path can be passed.

```bash
databricks bundle deploy -t dev --var="lakeguard_dependency=/Volumes/main/lakeguard_demo/wheels/lakeguard_ai-0.1.0-py3-none-any.whl"
```

Development mode prefixes the job name with the current user, which keeps a Free Edition workspace from colliding with another developer.

## Development

```bash
python -m pip install -e ".[dev]"
python -m ruff check .
python -m pytest
python -m lakeguard benchmark --check
```

CI runs those three checks on every push and pull request.

## Citation

Kshitij D Gupta, *lakeguard: Safe Agentic Data Engineering Harness for Databricks and Delta Lake*, version 0.1.0, 2026. https://github.com/kshitijdgupta/lakeguard

```bibtex
@software{gupta2026lakeguard,
  author  = {Gupta, Kshitij D},
  title   = {lakeguard: Safe Agentic Data Engineering Harness for Databricks and Delta Lake},
  year    = {2026},
  version = {0.1.0},
  url     = {https://github.com/kshitijdgupta/lakeguard}
}
```

Machine-readable citation: [`CITATION.cff`](CITATION.cff).

## License

MIT. See [LICENSE](LICENSE).
