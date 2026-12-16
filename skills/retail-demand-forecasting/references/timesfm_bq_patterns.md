# BigQuery AI.FORECAST (TimesFM) Patterns for Retail

Replace `<YOUR_PROJECT_ID>.<YOUR_DATASET>` with the retailer's configured project/dataset (and substitute any mapped table/column names).

> **Read-Only MCP / Connector Rule:** Never use `DECLARE` scripting statements — read-only BigQuery MCP tools (`execute_sql_readonly`) reject multi-statement scripts. The SQL below is a pure single-statement `SELECT` using an `anchor` CTE (or use `scripts/run_stockout_forecast.py --data-dir /tmp/retail_forecast_data` to emit exact literal-date, schema-adapted SQL automatically).

## 1. Cluster-Grain De-Promoted Baseline + Empirical Plan Overlay

Forecasting at `sku_nbr × region_cluster` avoids pooling Metro stockouts with Regional overstock. De-promoting historical daily units before calling `AI.FORECAST` prevents double-counting historical promotions, while parameterizing promotional lift over continuous `promo_depth_pct` ($L_c(d) = 1 + \alpha_c \cdot d^{0.75}$ with Empirical-Bayes shrinkage) generalizes to any discount depth or retailer promo naming.

```sql
WITH anchor AS (
  SELECT
    MAX(DATE(transaction_dt)) AS end_date,
    DATE_SUB(MAX(DATE(transaction_dt)), INTERVAL 180 DAY) AS start_date
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales`
),
elast_daily AS (
  SELECT
    a.category_name,
    s.sku_nbr,
    st.region_cluster,
    DATE(s.transaction_dt) AS sales_date,
    SUM(s.sku_units_sold) AS daily_units,
    AVG(GREATEST(0.0, LEAST(0.75, SAFE_DIVIDE(COALESCE(s.regular_price, a.price) - s.sku_price, NULLIF(COALESCE(s.regular_price, a.price), 0))))) AS avg_depth
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales` s
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.stores` st USING (store_id)
  WHERE s.transaction_dt >= TIMESTAMP((SELECT start_date FROM anchor))
    AND s.transaction_dt < TIMESTAMP(DATE_ADD((SELECT end_date FROM anchor), INTERVAL 1 DAY))
  GROUP BY 1, 2, 3, 4
),
sku_base AS (
  SELECT category_name, sku_nbr, region_cluster, AVG(daily_units) AS base_units
  FROM elast_daily
  WHERE avg_depth < 0.03
  GROUP BY 1, 2, 3
  HAVING COUNT(*) >= 8 AND AVG(daily_units) > 0
),
cat_elasticity AS (
  SELECT
    e.category_name,
    -- Empirical-Bayes shrinkage of within-SKU depth response toward prior alpha=1.65
    ROUND((SUM(LEAST(4.5, GREATEST(0.2, (SAFE_DIVIDE(e.daily_units, b.base_units) - 1.0) / POW(e.avg_depth, 0.75)))) + 120.0 * 1.65)
          / (COUNT(*) + 120.0), 4) AS alpha_depth
  FROM elast_daily e
  JOIN sku_base b USING (category_name, sku_nbr, region_cluster)
  WHERE e.avg_depth >= 0.08
  GROUP BY 1
),
top_skus AS (
  SELECT s.sku_nbr
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales` s
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
  WHERE s.transaction_dt >= TIMESTAMP((SELECT start_date FROM anchor))
    AND s.transaction_dt < TIMESTAMP(DATE_ADD((SELECT end_date FROM anchor), INTERVAL 1 DAY))
    AND a.article_status = 'ACTIVE'
  GROUP BY s.sku_nbr
  ORDER BY SUM(s.sku_units_sold) DESC
  LIMIT 15
),
calendar_grid AS (
  SELECT DISTINCT r.sku_nbr, st.region_cluster, d AS sales_date
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.store_stock_ranging_current` r
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.stores` st USING (store_id)
  CROSS JOIN anchor anc
  CROSS JOIN UNNEST(GENERATE_DATE_ARRAY(anc.start_date, anc.end_date)) AS d
  WHERE r.sku_nbr IN (SELECT sku_nbr FROM top_skus)
    AND r.ranging_status IN ('RA', 'LOW', 'OOS')
),
daily_depromoted AS (
  SELECT
    g.sku_nbr,
    g.region_cluster,
    g.sales_date,
    -- De-promote historical sales before feeding to univariate AI.FORECAST
    SAFE_DIVIDE(
      COALESCE(ed.daily_units, 0.0),
      1.0 + COALESCE(ce.alpha_depth, 1.65) * POW(COALESCE(ed.avg_depth, 0.0), 0.75)
    ) AS clean_base_units
  FROM calendar_grid g
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
  LEFT JOIN cat_elasticity ce ON a.category_name = ce.category_name
  LEFT JOIN elast_daily ed
    ON g.sku_nbr = ed.sku_nbr AND g.region_cluster = ed.region_cluster AND g.sales_date = ed.sales_date
),
raw_forecast AS (
  SELECT
    sku_nbr,
    region_cluster,
    DATE(forecast_timestamp) AS plan_date,
    GREATEST(forecast_value, 0.0) AS base_units,
    GREATEST(prediction_interval_upper_bound - prediction_interval_lower_bound, 0.0) / 2.0 AS half_width
  FROM AI.FORECAST(
    TABLE daily_depromoted,
    data_col => 'clean_base_units',
    timestamp_col => 'sales_date',
    id_cols => ['sku_nbr', 'region_cluster'],
    horizon => 14,
    confidence_level => 0.8
  )
),
plan_adjusted AS (
  SELECT
    f.sku_nbr,
    f.region_cluster,
    ROUND(SUM(f.base_units), 1) AS baseline_14d_units,
    ROUND(SUM(f.base_units * (1.0 + COALESCE(ce.alpha_depth, 1.65) * POW(COALESCE(p.promo_depth_pct, 0.0), 0.75))), 1) AS plan_14d_units,
    -- Autocorrelation-adjusted (rho=0.25) and plan-scaled 14-day P10/P90 bounds
    ROUND(GREATEST(SUM(f.base_units * (1.0 + COALESCE(ce.alpha_depth, 1.65) * POW(COALESCE(p.promo_depth_pct, 0.0), 0.75)))
          - SQRT(1.5 * SUM(POW(f.half_width * (1.0 + COALESCE(ce.alpha_depth, 1.65) * POW(COALESCE(p.promo_depth_pct, 0.0), 0.75)), 2))), 0), 1) AS plan_14d_p10,
    ROUND(SUM(f.base_units * (1.0 + COALESCE(ce.alpha_depth, 1.65) * POW(COALESCE(p.promo_depth_pct, 0.0), 0.75)))
          + SQRT(1.5 * SUM(POW(f.half_width * (1.0 + COALESCE(ce.alpha_depth, 1.65) * POW(COALESCE(p.promo_depth_pct, 0.0), 0.75)), 2))), 1) AS plan_14d_p90,
    ROUND(SAFE_DIVIDE(SUM(f.base_units * COALESCE(p.planned_price, a.price)), NULLIF(SUM(f.base_units), 0)), 2) AS avg_planned_price,
    COUNTIF(COALESCE(p.is_promo, FALSE)) AS upcoming_promo_days
  FROM raw_forecast f
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
  LEFT JOIN cat_elasticity ce ON a.category_name = ce.category_name
  LEFT JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.commercial_plan` p
    ON f.sku_nbr = p.sku_nbr AND f.region_cluster = p.region_cluster AND f.plan_date = p.plan_date
  GROUP BY f.sku_nbr, f.region_cluster
),
inventory AS (
  SELECT
    r.sku_nbr,
    st.region_cluster,
    SUM(r.soh) AS cluster_soh,
    SUM(r.on_order_qty) AS cluster_on_order,
    AVG(r.lead_time_days) AS avg_lead_time_days
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.store_stock_ranging_current` r
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.stores` st USING (store_id)
  WHERE r.ranging_status IN ('RA', 'LOW', 'OOS')
  GROUP BY r.sku_nbr, st.region_cluster
)
SELECT
  a.sku_nbr,
  a.sku_name,
  f.region_cluster,
  inv.cluster_soh,
  inv.cluster_on_order,
  f.baseline_14d_units,
  f.plan_14d_units,
  f.plan_14d_p10,
  f.plan_14d_p90,
  f.upcoming_promo_days,
  ROUND(f.plan_14d_units - inv.cluster_soh, 1) AS gross_shortfall_units,
  ROUND(SAFE_DIVIDE(inv.cluster_soh, f.plan_14d_units / 14.0), 1) AS days_of_cover,
  ROUND(GREATEST(f.plan_14d_units - inv.cluster_soh, 0) * COALESCE(f.avg_planned_price, a.price), 2) AS revenue_at_risk_aud
FROM plan_adjusted f
JOIN inventory inv USING (sku_nbr, region_cluster)
JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
WHERE f.plan_14d_units > inv.cluster_soh
ORDER BY revenue_at_risk_aud DESC;
```

## 2. Multi-Origin Rolling Backtest (5 Models + Planning Cost)

Always benchmark `AI.FORECAST` across multiple rolling forecast origins, stratified by Fast vs. Mid/Slow movers, at the grain that matches your commercial decision:

```bash
# BigQuery MCP / sandbox mode (emits DECLARE-free SQL files and loads results from --data-dir)
python3 scripts/run_stockout_forecast.py --project <PROJECT> --dataset <DATASET> --grain cluster --horizon 14 --origins 4 --top-skus 20 --backtest --data-dir /tmp/retail_backtest_data

# Local CLI / authenticated SDK mode
python3 scripts/run_stockout_forecast.py --project <PROJECT> --dataset <DATASET> --grain cluster --horizon 14 --origins 4 --top-skus 20 --backtest
```
