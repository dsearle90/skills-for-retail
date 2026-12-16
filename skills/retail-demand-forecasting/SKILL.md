---
name: retail-demand-forecasting
license: Apache-2.0
description: >-
  Real-time retail demand forecasting with empirical baseline-lift
  decomposition, BigQuery AI.FORECAST (TimesFM), multi-origin rolling
  backtesting across grains, and stockout-risk detection joined to store stock
  on hand (SOH), on-order quantities, supplier lead times, and optional future
  commercial plans. Use when forecasting SKU, cluster, or store-level demand,
  identifying where forecasted sales exceed current stock on hand, calculating
  days-of-cover, evaluating upcoming promotional stockout risk, or benchmarking
  TimesFM against seasonal naive, plan-aware tabular, and ensemble baselines
  (Altitude 2). Don't use for historical sales lookups without forecasting (use
  retail-commercial-analytics), single NPD swap evaluation (use
  prospective-npd-analyser), or full 50-SKU shelf optimization (use
  range-review-skill).
metadata:
  display_name: Retail Demand Forecasting (TimesFM)
  display_description: Grain-aware, baseline-decomposed BigQuery TimesFM demand forecasting and multi-origin backtested stockout triage.
  version: "1.3.0"
---

# Retail Demand Forecasting & Stockout Risk (Altitude 2)

This skill runs time-series demand forecasting natively inside BigQuery using **TimesFM (`AI.FORECAST`)** paired with **empirical baseline-lift decomposition** (de-promoting historical sales before forecasting, then layering in scheduled `commercial_plan` promo depths, regular-price shifts, and post-promo pantry-loading troughs) joined against `store_stock_ranging_current` at `sku`, `cluster`, or `store` grain.

## Bundled Resources

| Resource | Purpose |
| :--- | :--- |
| [TimesFM BigQuery SQL Patterns](references/timesfm_bq_patterns.md) | Single-statement, `DECLARE`-free SQL patterns for de-promoted baseline `AI.FORECAST`, empirical promo-depth elasticity, autocorrelation-adjusted P10/P90 bounds, and multi-origin rolling backtesting |
| [run_stockout_forecast.py](scripts/run_stockout_forecast.py) | Schema-adaptive Python script supporting **BigQuery MCP/connector `--data-dir` mode** (zero `bq` CLI needed), `bq` CLI, or `google-cloud-bigquery` SDK for live baseline-decomposed `AI.FORECAST` or 5-model `--backtest` |

## BigQuery Execution Mode (Check First — Zero Shims, Zero `DECLARE`)

- **Never write a custom `bq` CLI shim, wrap `remote_cli`, or use `DECLARE` statements.**
- **In BigQuery MCP / Gemini Enterprise sandboxes** (where BigQuery runs via `execute_sql_readonly` and `bq` CLI isn't installed or authenticated), use `--data-dir`:
  1. Run `python3 scripts/run_stockout_forecast.py --project <PROJECT> --dataset <DATASET> --grain cluster --horizon 14 --top-skus 15 --data-dir /tmp/retail_forecast_data`.
  2. When the script outputs `{"status": "NEED_DATA", ...}`, execute each emitted single-statement SQL query directly via `execute_sql_readonly` (in parallel) and save each raw result (flat JSON dicts, BigQuery REST `schema`/`rows`, JSONL, or CSV) to its `save_result_to` path.
  3. Re-run the exact same command (Stage 1 discovery → Stage 2 extract → Stage 3 formatted output).
- **In local CLI/ADK environments** with authenticated `bq` CLI or `google-cloud-bigquery`, omit `--data-dir` to run directly (if neither is authenticated, the script automatically emits `NEED_DATA` without crashing).

## Core Principles & Workflow

1. **Match Forecast Grain to the Decision:**
   - `--grain cluster` *(default when `region_cluster` exists)*: regional/promo allocation.
   - `--grain sku`: quick national overview (note national `SUM(soh)` can mask local store stockouts).
   - `--grain store`: store-level ordering for specific flagged SKUs (`--sku`).
2. **De-Promote Before Forecasting, Then Condition on Promo Plan:**
   - `run_stockout_forecast.py` estimates per-category promo-depth response ($L_c(d) = 1 + \alpha_c d^{0.75}$ with Empirical-Bayes shrinkage), regular-price elasticity, and post-deep-promo troughs directly from `sales`, de-promotes historical units before `AI.FORECAST`, then applies `commercial_plan` lift (degrading cleanly to univariate baseline if `commercial_plan` is absent).
3. **Evaluate Dual Shortfall & Lead-Time Urgency:**
   - **Immediate Shelf Risk:** `plan_forecast_units - soh` · **Net Pipeline Risk:** `plan_forecast_units - (soh + on_order_qty)`.
   - Flag **`CRITICAL`** when `days_of_cover < lead_time_days`; highlight **`UPCOMING PROMO`** when scheduled promos drive surge demand.
4. **Optional Backtest & Handoff:**
   - Pass `--backtest --origins 4` only when the buyer asks to benchmark accuracy (evaluates 5 models on WAPE + asymmetric planning cost).
   - Pass `--format json` to feed forward demand directly into Altitude 4 (`range_optimizer.py --forecast-json`).

## Mandatory Output Structure (3-Part Progressive Disclosure, Brevity & Charts)

- **Brevity is key.** Never write walls of text, tool/SQL narration, or repeat Part 1 inside Part 2 or Part 3. Hide statistical machinery (Empirical-Bayes $\alpha$, P10–P90 formulas, WAPE) out of Part 1.
- **Charts policy:** **Do NOT render charts, plots, or visual widgets unless the user explicitly asks for a chart** (or a visual is strictly unavoidable).
- **Always split your response into exactly 3 parts** (leave a blank line right after `</summary>` so Markdown tables/lists render properly):
  1. **Part 1 — Succinct Answer (Always Visible):** 2–3 sentence plain-English callout (urgent items running dry before delivery, upcoming promo trigger, total sales & profit at risk) + compact top-risk action table (`Product | Area | On Hand | Forecast | Days Left | Order Now | Action`, capped to top 8–10 urgent rows).
  2. **Part 2 — `<details><summary><b>Go Deeper</b></summary>` (Collapsed by default):** Concise operational breakdown (~10–15 lines max) — promo-driven surge vs. baseline velocity, PO pipeline coverage vs. lead-time gaps, remaining watch-list items (if >10 rows), and prioritized supplier call list.
  3. **Part 3 — `<details><summary><b>Deep Dive & Appendix</b></summary>` (Collapsed by default):** Full 14-column technical table (`--detailed` P10–P90 bounds, clean baseline vs. plan-adjusted demand, learned category elasticity), 5-model rolling backtest table (if run), and detected schema capabilities.

## Guardrails

- **Zero Fabricated Forecasts:** Never estimate demand in prose. Always cite forecast grain, horizon, and whether `commercial_plan` was applied.
- **Ranged Stores Only:** Aggregate `soh` and `on_order_qty` only across `ranging_status IN ('RA', 'LOW', 'OOS')`.
- **Cold-Start Boundary:** For `CANDIDATE_NPD` items with zero sales history, hand off to `prospective-npd-analyser`.
