# Retail Data Topology & EDA SQL Pack (Zero `DECLARE`, Single-Statement Read-Only)

All queries below are **single-statement, read-only `SELECT`** queries compatible with BigQuery MCP/connector tools (`execute_sql_readonly`), `bq` CLI, and `google-cloud-bigquery`. Never use `DECLARE` scripting blocks.

---

## Query T0 — Multi-Dataset Warehouse Topology Discovery

Run this first to map every dataset, table, and column in the target retail warehouse before deciding which tables feed the model (and which domains are missing).

### T0a — Project-Wide Discovery (Preferred for multi-dataset warehouses)

```sql
SELECT
  table_schema,
  table_name,
  column_name,
  data_type
FROM `<PROJECT>`.`region-<LOCATION>`.INFORMATION_SCHEMA.COLUMNS
WHERE table_schema NOT LIKE '\\_%'
ORDER BY table_schema, table_name, ordinal_position;
```

### T0b — Single-Dataset Fallback (If project-level `region-<LOCATION>` lacks permission)

```sql
SELECT
  table_schema,
  table_name,
  column_name,
  data_type
FROM `<PROJECT>.<DATASET>.INFORMATION_SCHEMA.COLUMNS`
ORDER BY table_name, ordinal_position;
```

Save the raw output to `<DATA_DIR>/topology.json` and pass to:
```bash
python3 scripts/retail_ml_evaluator.py --mode topology --archetype <ARCHETYPE> --input <DATA_DIR>/topology.json
```

---

## Query T1 — Table Volume & Temporal Span Probe

Confirm row counts and date ranges before choosing the cutoff date `T0` (never assume `CURRENT_DATE()` matches the warehouse's max transaction date!).

```sql
SELECT
  table_schema,
  table_name,
  total_rows,
  ROUND(total_logical_bytes / 1e6, 1) AS size_mb
FROM `<PROJECT>`.`region-<LOCATION>`.INFORMATION_SCHEMA.TABLE_STORAGE
WHERE deleted = FALSE
ORDER BY total_rows DESC
LIMIT 60;
```

Anchor date probe on the primary fact table (e.g., transactions / daily sales):
```sql
SELECT
  MIN(DATE(<date_col>)) AS min_date,
  MAX(DATE(<date_col>)) AS max_date,
  COUNT(*) AS total_rows,
  COUNT(DISTINCT <entity_id>) AS distinct_entities
FROM `<PROJECT>.<DATASET>.<fact_table>`;
```

---

## Query T2 — Join-Key Integrity & Selection Bias Audit

Quantifies **loyalty identification rate** (anonymous cash/card POS selection bias) and **foreign-key orphan rates** before joining tables.

```sql
SELECT
  COUNT(*) AS total_baskets,
  COUNTIF(<member_id_col> IS NOT NULL) AS identified_baskets,
  ROUND(100.0 * COUNTIF(<member_id_col> IS NOT NULL) / NULLIF(COUNT(*), 0), 2) AS loyalty_scan_rate_pct,
  COUNTIF(<void_flag_col> = TRUE) AS voided_baskets
FROM `<PROJECT>.<DATASET>.<transactions_table>`
WHERE DATE(<date_col>) >= DATE_SUB(
  (SELECT MAX(DATE(<date_col>)) FROM `<PROJECT>.<DATASET>.<transactions_table>`),
  INTERVAL 365 DAY
);
```

*(Omit `COUNTIF(<void_flag_col> = TRUE)` if the schema has no void/return flag.)*

---

## Query T3 — Leak-Safe Multi-Cutoff Extraction Pattern (Chronological Split Ready)

To guarantee a **true out-of-time validation split** (not a random split that leaks macro seasonality or price hikes), stack **two chronological cutoffs** (`T0_train` and `T0_val`) in a single query:
- Let `max_dt = MAX(DATE(transaction_dt))` and prediction horizon = `H` days (e.g., `60`).
- `T0_val = DATE_SUB(max_dt, INTERVAL H DAY)` (most recent fully observable label window).
- `T0_train = DATE_SUB(T0_val, INTERVAL H DAY)` (or `INTERVAL 90 DAY` for seasonal separation).
- **Point-in-time rule:** Every feature MUST aggregate strictly `<= T0` (optionally `<= DATE_SUB(T0, INTERVAL blackout_days DAY)` for support/cancel events). Labels aggregate strictly `(T0, T0 + H]`.
- **Fast sample cap:** Cap total extracted rows at `10,000–20,000` using deterministic `MOD(ABS(FARM_FINGERPRINT(CAST(entity_id AS STRING))), 100) < sample_pct` so the entire extraction + audit + hyperparameter sweep finishes in seconds while keeping entity splits clean.
