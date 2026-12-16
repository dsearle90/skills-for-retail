---
name: retail-data-scientist
license: Apache-2.0
description: >-
  Rapid, automated retail data science workbench for building and evaluating
  traditional supervised ML models (churn, CLV/forward spend, propensity/promo
  response, demand/elasticity, shrink/waste, returns, store performance) over
  any retail BigQuery warehouse. Autonomously maps multi-dataset topology,
  audits within-table and missing-table data gaps, detects target leakage,
  biases, multicollinearity (VIF), temporal drift (PSI), and heteroscedasticity
  (Breusch-Pagan), benchmarks and optimizes supervised models on leak-safe
  out-of-time splits, reports concise 3-part results, and exports a standalone
  reproducible Python training script artifact. Use when a data scientist asks
  to explore data for modelling, build a churn/CLV/propensity/shrink/returns
  model, audit data quality/nuances for ML, or rapidly benchmark supervised
  models. Don't use for buyer sales reporting (use retail-commercial-analytics),
  TimesFM stockout forecasting (use retail-demand-forecasting), 1-for-1 NPD
  swaps (use prospective-npd-analyser), or 50-SKU shelf optimization (use
  range-review-skill).
metadata:
  display_name: Retail Data Scientist (Rapid ML Workbench)
  display_description: Automated retail warehouse topology audit, statistical diagnostics (leakage, VIF, PSI, Breusch-Pagan), fast supervised model benchmarking & standalone Python script export.
  version: "1.3.0"
---

# Retail Data Scientist — Rapid ML Workbench

This skill acts as an autonomous staff retail data scientist. Given a brief prompt (e.g., *"I'm trying to build a churn prediction model"*), it maps the BigQuery data landscape, audits data gaps and statistical nuances, runs and optimizes a leak-safe supervised ML benchmark end-to-end, delivers a succinct 3-part readout, and exports a standalone reproducible Python script artifact.

## Bundled Resources

| Resource | When to Read / Run |
| :--- | :--- |
| [Topology & EDA SQL Pack](references/topology_and_eda_sql.md) | Stage 1: Single-statement `DECLARE`-free SQL for multi-dataset topology discovery, row/date probes, loyalty scan coverage, and chronological multi-cutoff extraction |
| [Retail ML Archetypes](references/retail_ml_archetypes.md) | Stage 2: Domain framing, target definitions, classic retail leakage traps, missing-table checklists, and feature-engineering SQL templates (Churn, CLV, Propensity, Demand, Shrink, Returns) |
| [Output Template](references/output_template.md) | Stage 5: Mandatory 3-part progressive disclosure format (Always-Visible Verdict → `Go Deeper` → `Deep Dive & Appendix`) + script artifact handoff |
| [retail_ml_evaluator.py](scripts/retail_ml_evaluator.py) | Stage 3–4: Deterministic topology mapper, statistical auditor (leakage, VIF, PSI, Breusch-Pagan), hybrid supervised model optimizer (`sklearn`/`LightGBM`/`XGBoost` with zero-dependency Python stdlib fallback + BQML SQL), and standalone `.py` script exporter |

## BigQuery Execution Mode (Zero Shims, Zero `DECLARE`)

- **Never write custom `bq` CLI shims, wrap `remote_cli`, or use `DECLARE` scripting statements.** Read-only BigQuery MCP/connector tools (`execute_sql_readonly`) reject multi-statement scripts. Always run single-statement read-only `SELECT` queries.
- **In BigQuery MCP / Gemini Enterprise sandboxes:**
  1. Execute topology and feature-extraction `SELECT` queries directly via `execute_sql_readonly` (in parallel where independent) and save each raw result (flat JSON, BigQuery REST `schema`/`rows`, JSONL, or CSV) to `/tmp/retail_ds/<name>.json` (or `.csv`).
  2. Pass saved files directly into `scripts/retail_ml_evaluator.py --input ...` (the script parses every BigQuery/MCP output format natively — no `bq` binary needed).
- **In local CLI / ADK environments:** Pass `--sql-file` with `--project` and `--location` (if local `bq`/SDK auth is unavailable, the script cleanly returns `{"status": "NEED_DATA", ...}` instead of failing).

## Autonomous 5-Stage Execution Protocol

Execute end-to-end on a single prompt without pausing for confirmation (state framing assumptions clearly in Part 1 so the user can override on follow-up):

1. **Map Warehouse Topology & Identify Useful Tables:**
   - Run Query T0 from [references/topology_and_eda_sql.md](references/topology_and_eda_sql.md) via BigQuery, save to `/tmp/retail_ds/topology.json`, and run:
     ```bash
     python3 scripts/retail_ml_evaluator.py --mode topology --archetype <archetype> --input /tmp/retail_ds/topology.json
     ```
   - Classify discovered tables into retail domains, check join keys, and note **missing high-lift domains** (tables the warehouse lacks for this problem).
2. **Frame the Problem Like a Senior Retail Data Scientist:**
   - Consult [references/retail_ml_archetypes.md](references/retail_ml_archetypes.md) to pick the right entity grain, target definition (e.g., contractual subscription churn vs. 60d non-contractual POS lapsing), eligibility filters (tenure floor, active base, `NOT is_voided`), and **two chronological cutoffs** (`T0_train`, `T0_val` anchored to `MAX(DATE(transaction_dt))`, never `CURRENT_DATE()`).
   - Run a fast date-bounds & join-coverage probe (Queries T1–T2) if table spans or loyalty scan rates are unknown.
3. **Extract Leak-Safe Point-in-Time Features in BigQuery:**
   - Push heavy transaction aggregations into BigQuery SQL (strictly `<= T0` for features, `(T0, T0 + H]` for labels; deterministic `FARM_FINGERPRINT` cap at `10,000–20,000` rows for rapid prototyping).
   - Never include post-outcome columns or current-state snapshots (`lifetime_spend_aud`, `account_status`, `cancel_requested_date`, un-reconstructed `points_balance`) as features. Save the SQL to `/tmp/retail_ds/features.sql` and extracted rows to `/tmp/retail_ds/dataset.json` (or `.csv`).
4. **Run Deterministic Audit, Optimize Supervised Models & Export `.py` Artifact:**
   ```bash
   python3 scripts/retail_ml_evaluator.py \
     --mode evaluate \
     --archetype <archetype> \
     --input /tmp/retail_ds/dataset.json \
     --sql-file /tmp/retail_ds/features.sql \
     --target <target_col> \
     --time-col cutoff_date \
     --group-col <entity_id> \
     --export-script <output_dir>/train_<archetype>_model.py
   ```
   - The script automatically: (a) enforces chronological out-of-time splitting, (b) audits nulls, zero-inflation, skewness, IQR outliers, VIF multicollinearity, train-vs-val PSI drift, and Breusch-Pagan heteroscedasticity / calibration ECE, (c) quarantines any residual leakage features, (d) benchmarks & tunes Naive Baseline, Regularized Linear (+ `log1p` when skewed), and Gradient Boosted Trees / RF / LightGBM / XGBoost (falling back cleanly to pure-Python stdlib models + BQML SQL if ML libraries aren't installed), and (e) writes the standalone reproducible `.py` script artifact.
5. **Deliver Succinct 3-Part Readout + Python Artifact:**
   - Follow [references/output_template.md](references/output_template.md) strictly.

## Mandatory Output & Brevity Rules

- **Brevity is key.** No walls of text, no tool/SQL play-by-play, and never repeat Part 1 inside Part 2 or Part 3.
- **Charts policy:** **Do NOT render charts, plots, or visual widgets unless the user explicitly asks for a chart** (or a visual is strictly unavoidable).
- **Always split output into exactly 3 parts** (blank line right after `</summary>`):
  1. **Part 1 (Always Visible):** Feasibility verdict headline, 3–4 crisp bullets (framing/split, top drivers, #1 data risk & #1 missing table gap, standalone `.py` script path), and **one** compact Model Leaderboard table (≤5 columns).
  2. **Part 2 (`<details><summary><b>Go Deeper</b></summary>`):** Concise synthesis of data topology, within-table & missing-table gaps, statistical/bias nuances (leakage, heteroscedasticity/calibration, VIF, PSI, selection bias), and next iteration lever.
  3. **Part 3 (`<details><summary><b>Deep Dive & Appendix</b></summary>`):** Feature audit table, decile lift / residual diagnostics, tuned hyperparameters, BigQuery feature SQL, and BigQuery ML fallback SQL.
- **No fabricated numbers:** Every metric, null %, VIF, PSI, Breusch-Pagan p-value, and lift figure must come directly from `scripts/retail_ml_evaluator.py` and BigQuery.
