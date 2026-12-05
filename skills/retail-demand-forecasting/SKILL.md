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
  version: "1.2.0"
---

# Retail Demand Forecasting & Stockout Risk (Altitude 2)

This skill runs time-series demand forecasting natively inside BigQuery using Google's **TimesFM foundation model (`AI.FORECAST`)** paired with **empirical baseline-lift decomposition** (de-promoting historical sales before forecasting, then layering in scheduled `commercial_plan` promo depths, regular-price shifts, and post-promotion pantry-loading troughs) and joins forecasted demand against `store_stock_ranging_current` at the decision grain (`sku`, `cluster`, or `store`).

## Bundled Resources

| Resource | Purpose |
| :--- | :--- |
| [TimesFM BigQuery SQL Patterns](references/timesfm_bq_patterns.md) | Partition-pruned SQL patterns for de-promoted baseline `AI.FORECAST`, empirical promo-depth elasticity, autocorrelation-adjusted P10/P90 bounds, and multi-origin rolling backtesting |
| [run_stockout_forecast.py](scripts/run_stockout_forecast.py) | Schema-adaptive Python script (`INFORMATION_SCHEMA` auto-discovery + `--schema-map`) that runs live baseline-decomposed `AI.FORECAST`, prices stockout risk at planned selling price, or runs a 5-model multi-origin `--backtest` |

## Core Principles (Grain, Decomposition & Honest Verification)

1. **Match Forecast Grain to the Commercial Decision:**
   - **National replenishment / supplier funding:** `--grain sku` (fast overview, but warn that national `SUM(soh)` can mask local store stockouts).
   - **Regional / promo allocation (recommended default when `region_cluster` exists):** `--grain cluster` (`sku × region_cluster`).
   - **Store-level ordering (for specific flagged SKUs or subcategories):** `--grain store` (`sku × store_id`) — eliminates pooling bias where overstocked regional stores hide out-of-stock metro stores.
2. **De-Promote Before Forecasting, Then Condition on Continuous Promo Depth:**
   - Feeding raw promo-spiked POS directly into univariate `AI.FORECAST` and then multiplying by promo lift **double-counts** historical promotions and misreads post-promo troughs.
   - `run_stockout_forecast.py` estimates per-category diminishing-returns promo-depth response ($L_c(d) = 1 + \alpha_c \cdot d^{0.75}$ with Empirical-Bayes shrinkage toward a domain prior), regular-price elasticity, and post-deep-promo pantry-loading troughs directly from historical `sales`—generalizing cleanly to *any* discount depth or retailer promo label.
   - It de-promotes historical daily units before calling `AI.FORECAST`, then applies future `commercial_plan` lift, regular-price changes, and carryover troughs. If `commercial_plan` is absent, it degrades cleanly to a univariate baseline.
3. **Benchmark Across Multiple Rolling Origins, Velocity Tiers & Asymmetric Planning Cost:**
   - Use `--backtest` (default `--origins 4`) to evaluate **5 models** at the chosen `--grain` stratified by **Fast Movers** vs. **Mid/Slow Movers**:
     1. Seasonal Naive (4-week same-weekday average)
     2. Univariate TimesFM (raw `AI.FORECAST`)
     3. De-Promoted TimesFM + Empirical Plan
     4. Plan-Aware Tabular Baseline (day-of-week × trend × empirical plan)
     5. Equal-Weight Ensemble (De-Promoted TimesFM+Plan & Plan-Aware Tabular)
   - Compare both **WAPE** and **Asymmetric Planning Cost** (lost gross margin on understock vs. holding/perishable spoilage cost on overstock).

## Forecasting Workflow

1. **Discover Schema & Scope:**
   - Pass `--schema-map path/to/schema_map.json` when table or column names differ from the canonical contract.
   - Choose `--grain` (`sku`, `cluster`, or `store`), `--horizon` (`14` default; `28` for long-lead/seasonal reviews), and optional `--category`, `--subcategory`, or `--sku` filters.
2. **Execute Forecast & Stockout Triage:**
   ```bash
   # Cluster-grain baseline-decomposed 14-day stockout triage
   python3 scripts/run_stockout_forecast.py --grain cluster --horizon 14 --top-skus 15

   # Multi-origin, velocity-stratified 5-model backtest at cluster grain
   python3 scripts/run_stockout_forecast.py --grain cluster --horizon 14 --origins 4 --top-skus 20 --backtest
   ```
3. **Evaluate Dual Shortfall & Lead-Time Urgency:**
   - **Immediate Shelf Risk (`Gross Shortfall`):** `plan_forecast_units - soh`
   - **Net Pipeline Risk (`Net Shortfall`):** `plan_forecast_units - (soh + on_order_qty)`
   - **Lead-Time Urgency:** Compare `days_of_cover = soh / (plan_forecast_units / horizon)` vs. `avg_lead_time_days`. Flag **`CRITICAL`** when `days_of_cover < lead_time_days`, and highlight **`UPCOMING PROMO`** when scheduled promotions drive surge demand.
4. **Present a Simple Buyer Action List First (Hide the Statistical Machinery Until Asked):**
   - Lead with a 2–3 sentence plain-English callout: which items will run out before the next delivery, whether an upcoming promo is driving the spike, total sales/profit at risk (valued at planned selling price), and which suppliers to call today.
   - Show the concise 7-column buyer table (`Product | Area | On Hand | Forecasted Demand | Days Left | Order Now (Cartons) | Action`).
   - Keep technical metrics (Empirical-Bayes alpha, P10–P90 intervals, WAPE, and 5-model rolling backtest tables) in a short **"Model Confidence Appendix"** only when the user asks how the forecast was built or verified.
   - Export `--format json` to feed forward demand directly into Altitude 4 (`range_optimizer.py --forecast-json`).

## Guardrails

- **Zero Fabricated Forecasts:** Never estimate demand in prose. Always cite forecast grain, horizon, decomposition status, and autocorrelation-adjusted P10–P90 bounds.
- **Separate `OOS`/`LOW` from `NR`/`D`:** Only aggregate `soh` and `on_order_qty` across ranged stores (`ranging_status IN ('RA', 'LOW', 'OOS')`).
- **Cold-Start Boundary:** `AI.FORECAST` requires POS history. For `CANDIDATE_NPD` items with zero sales history, hand off to `prospective-npd-analyser`.
