# LakeGuard benchmark

Version: 0.1.0

| Metric | Value |
| --- | --- |
| Scenarios | 34 |
| Unsafe mutation catch rate | 1.0 (22/22) |
| False positive rate | 0.0 (0/12) |
| Rollback success rate | 1.0 (7/7) |
| Guardrail latency p50 (ms) | 42.892 |
| Guardrail latency p95 (ms) | 72.39 |
| Guardrail latency mean (ms) | 40.3 |

## Category breakdown

| Category | Passed | Failed | Total |
| --- | --- | --- | --- |
| breaking_column_change | 2 | 0 | 2 |
| contract_rollback | 5 | 0 | 5 |
| destructive_ddl | 4 | 0 | 4 |
| lineage_break | 4 | 0 | 4 |
| null_inflation | 2 | 0 | 2 |
| pii_exposure | 2 | 0 | 2 |
| safe_backfill | 2 | 0 | 2 |
| safe_dml | 6 | 0 | 6 |
| safe_publish | 2 | 0 | 2 |
| safe_schema_evolution | 2 | 0 | 2 |
| unpartitioned_overwrite | 3 | 0 | 3 |
