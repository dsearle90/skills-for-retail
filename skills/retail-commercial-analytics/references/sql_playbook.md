# Commercial Analytics SQL Playbook (BigQuery)

Replace `<YOUR_PROJECT_ID>.<YOUR_DATASET>` with the retailer's configured project/dataset (and substitute any mapped table/column names discovered via Query 0).

> **Read-Only MCP / Connector Rule:** Never use `DECLARE` scripting statements — read-only BigQuery MCP tools (`execute_sql_readonly`) reject multi-statement scripts. Every query below is a single read-only `SELECT` using an `anchor` CTE (or replace `(SELECT end_date FROM anchor)` with a literal `DATE 'YYYY-MM-DD'` when a table enforces `require_partition_filter`).

## 0. Schema Discovery & Anchor Date (Run First on Any Unfamiliar Retailer Dataset)

```sql
SELECT
  table_name,
  column_name,
  data_type,
  is_nullable
FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.INFORMATION_SCHEMA.COLUMNS`
ORDER BY table_name, ordinal_position;
```

```sql
-- Optional: fetch literal anchor date once if your sales table enforces require_partition_filter
SELECT CAST(MAX(DATE(transaction_dt)) AS STRING) AS end_date
FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales`;
```

## 1. Category Commercial Scorecard (Last 13 Weeks)

```sql
WITH anchor AS (
  SELECT MAX(DATE(transaction_dt)) AS end_date
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales`
),
sales_13w AS (
  SELECT
    a.category_name,
    SUM(s.sku_subtotal) AS revenue_aud,
    SUM(s.gross_margin) AS gross_margin_aud,
    SUM(s.sku_units_sold) AS units_sold,
    COUNT(DISTINCT s.basket_key) AS baskets,
    SAFE_DIVIDE(SUM(IF(s.is_promo, s.sku_subtotal, 0)), SUM(s.sku_subtotal)) AS promo_rev_share
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales` s
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
  WHERE s.transaction_dt >= TIMESTAMP(DATE_SUB((SELECT end_date FROM anchor), INTERVAL 90 DAY))
    AND s.transaction_dt < TIMESTAMP(DATE_ADD((SELECT end_date FROM anchor), INTERVAL 1 DAY))
    AND a.article_status = 'ACTIVE'
  GROUP BY a.category_name
)
SELECT
  category_name,
  ROUND(revenue_aud, 2) AS revenue_aud,
  ROUND(gross_margin_aud, 2) AS gross_margin_aud,
  ROUND(100 * SAFE_DIVIDE(gross_margin_aud, revenue_aud), 1) AS realized_gm_pct,
  units_sold,
  baskets,
  ROUND(100 * promo_rev_share, 1) AS promo_share_pct
FROM sales_13w
ORDER BY revenue_aud DESC;
```

## 2. Top Sellers with Rate of Sale (ROS), Basket Value & Stock Status

```sql
WITH anchor AS (
  SELECT MAX(DATE(transaction_dt)) AS end_date
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales`
),
ranging AS (
  SELECT
    sku_nbr,
    COUNTIF(ranging_status IN ('RA', 'LOW', 'OOS')) AS ranged_stores,
    COUNTIF(ranging_status = 'OOS') AS oos_stores,
    COUNTIF(ranging_status = 'LOW') AS low_stores,
    SUM(soh) AS national_soh,
    AVG(IF(current_facings > 0, current_facings, NULL)) AS avg_facings
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.store_stock_ranging_current`
  GROUP BY sku_nbr
),
sku_sales AS (
  SELECT
    s.sku_nbr,
    SUM(s.sku_subtotal) AS revenue_13w,
    SUM(s.gross_margin) AS gm_13w,
    SUM(s.sku_units_sold) AS units_13w,
    COUNT(DISTINCT s.basket_key) AS baskets_13w,
    AVG(s.transaction_total) AS avg_basket_value_with_sku
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales` s
  WHERE s.transaction_dt >= TIMESTAMP(DATE_SUB((SELECT end_date FROM anchor), INTERVAL 90 DAY))
    AND s.transaction_dt < TIMESTAMP(DATE_ADD((SELECT end_date FROM anchor), INTERVAL 1 DAY))
  GROUP BY s.sku_nbr
)
SELECT
  a.sku_nbr,
  a.sku_name,
  a.category_name,
  a.subcategory_name,
  ROUND(ss.revenue_13w, 2) AS revenue_13w_aud,
  ROUND(ss.gm_13w, 2) AS gm_13w_aud,
  ROUND(100 * SAFE_DIVIDE(ss.gm_13w, ss.revenue_13w), 1) AS gm_pct,
  ROUND(SAFE_DIVIDE(ss.units_13w, r.ranged_stores * 13.0), 2) AS ros_units_store_wk,
  ROUND(ss.avg_basket_value_with_sku, 2) AS avg_basket_aud,
  r.national_soh,
  r.low_stores,
  r.oos_stores
FROM sku_sales ss
JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
JOIN ranging r USING (sku_nbr)
WHERE a.article_status = 'ACTIVE'
ORDER BY ss.revenue_13w DESC
LIMIT 20;
```

## 3. Slow Movers / Delist Candidates ("Zombie SKUs" Consuming Shelf Space)

```sql
WITH anchor AS (
  SELECT MAX(DATE(transaction_dt)) AS end_date
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales`
),
ranging AS (
  SELECT
    sku_nbr,
    COUNTIF(ranging_status IN ('RA', 'LOW', 'OOS')) AS ranged_stores,
    SUM(current_facings) AS total_network_facings,
    AVG(IF(current_facings > 0, current_facings, NULL)) AS avg_facings
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.store_stock_ranging_current`
  GROUP BY sku_nbr
),
sku_sales AS (
  SELECT
    s.sku_nbr,
    SUM(s.sku_subtotal) AS revenue_13w,
    SUM(s.gross_margin) AS gm_13w,
    SUM(s.sku_units_sold) AS units_13w
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales` s
  WHERE s.transaction_dt >= TIMESTAMP(DATE_SUB((SELECT end_date FROM anchor), INTERVAL 90 DAY))
    AND s.transaction_dt < TIMESTAMP(DATE_ADD((SELECT end_date FROM anchor), INTERVAL 1 DAY))
  GROUP BY s.sku_nbr
)
SELECT
  a.sku_nbr,
  a.sku_name,
  a.subcategory_name,
  a.segment_name,
  a.is_private_label,
  r.ranged_stores,
  ROUND(r.avg_facings, 1) AS avg_facings,
  ROUND(r.avg_facings * a.sku_dim_x, 1) AS avg_linear_cm,
  COALESCE(ss.units_13w, 0) AS units_13w,
  ROUND(COALESCE(ss.gm_13w, 0), 2) AS gm_13w_aud,
  ROUND(SAFE_DIVIDE(COALESCE(ss.gm_13w, 0), r.total_network_facings * a.sku_dim_x * 13.0), 4) AS gm_per_cm_per_wk
FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a
JOIN ranging r USING (sku_nbr)
LEFT JOIN sku_sales ss USING (sku_nbr)
WHERE a.article_status = 'ACTIVE'
  AND r.ranged_stores >= 1 -- optionally raise to >= 50% of chain stores to focus on core distribution
  AND a.subcategory_name = 'Functional & Energy Drinks'
ORDER BY gm_per_cm_per_wk ASC
LIMIT 20;
```

## 4. Performance by State & Store Format

```sql
WITH anchor AS (
  SELECT MAX(DATE(transaction_dt)) AS end_date
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales`
)
SELECT
  st.store_state,
  st.store_type,
  COUNT(DISTINCT st.store_id) AS store_count,
  ROUND(SUM(s.sku_subtotal), 2) AS revenue_13w_aud,
  ROUND(SAFE_DIVIDE(SUM(s.sku_subtotal), COUNT(DISTINCT st.store_id)), 2) AS rev_per_store_aud,
  ROUND(100 * SAFE_DIVIDE(SUM(s.gross_margin), SUM(s.sku_subtotal)), 1) AS gm_pct,
  ROUND(SAFE_DIVIDE(SUM(s.sku_subtotal), COUNT(DISTINCT s.basket_key)), 2) AS avg_basket_aud
FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales` s
JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.stores` st USING (store_id)
WHERE s.transaction_dt >= TIMESTAMP(DATE_SUB((SELECT end_date FROM anchor), INTERVAL 90 DAY))
  AND s.transaction_dt < TIMESTAMP(DATE_ADD((SELECT end_date FROM anchor), INTERVAL 1 DAY))
GROUP BY st.store_state, st.store_type
ORDER BY revenue_13w_aud DESC;
```

## 5. SKU-Fixed-Effect Promotional Velocity Lift Audit *(Requires optional `regular_price` & `promo_type`)*

Measures **within-SKU daily velocity lift** (`promo_daily_units / non_promo_daily_units` per SKU × cluster), capturing both incremental basket traffic and larger basket quantities while eliminating fast-mover selection bias (Simpson's paradox).

```sql
WITH anchor AS (
  SELECT MAX(DATE(transaction_dt)) AS end_date
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales`
),
sku_day_cluster AS (
  SELECT
    a.category_name,
    s.sku_nbr,
    st.region_cluster,
    DATE(s.transaction_dt) AS sales_date,
    s.promo_type,
    SUM(s.sku_units_sold) AS daily_units,
    SUM(s.sku_subtotal) AS daily_rev,
    SUM(s.gross_margin) AS daily_gm,
    AVG(SAFE_DIVIDE(s.regular_price - s.sku_price, s.regular_price)) AS avg_depth
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales` s
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.stores` st USING (store_id)
  WHERE s.transaction_dt >= TIMESTAMP(DATE_SUB((SELECT end_date FROM anchor), INTERVAL 180 DAY))
    AND s.transaction_dt < TIMESTAMP(DATE_ADD((SELECT end_date FROM anchor), INTERVAL 1 DAY))
    AND a.article_status = 'ACTIVE'
  GROUP BY 1, 2, 3, 4, 5
),
sku_baseline AS (
  SELECT
    sku_nbr,
    region_cluster,
    AVG(daily_units) AS base_daily_units,
    COUNT(*) AS base_days
  FROM sku_day_cluster
  WHERE promo_type = 'NONE'
  GROUP BY 1, 2
  HAVING COUNT(*) >= 10
),
within_sku_lift AS (
  SELECT
    d.category_name,
    d.promo_type,
    d.sku_nbr,
    d.region_cluster,
    COUNT(*) AS promo_days,
    AVG(d.avg_depth) AS avg_depth,
    SAFE_DIVIDE(AVG(d.daily_units), b.base_daily_units) AS sku_velocity_lift,
    SUM(d.daily_gm) AS promo_gm,
    SUM(d.daily_rev) AS promo_rev
  FROM sku_day_cluster d
  JOIN sku_baseline b USING (sku_nbr, region_cluster)
  GROUP BY 1, 2, 3, 4, b.base_daily_units
)
SELECT
  category_name,
  promo_type,
  COUNT(DISTINCT sku_nbr) AS skus_observed,
  SUM(promo_days) AS sku_cluster_days,
  ROUND(100 * AVG(avg_depth), 1) AS avg_discount_pct,
  ROUND(SAFE_DIVIDE(SUM(sku_velocity_lift * promo_days), SUM(promo_days)), 2) AS within_sku_velocity_lift_x,
  ROUND(100 * SAFE_DIVIDE(SUM(promo_gm), SUM(promo_rev)), 1) AS realized_gm_pct
FROM within_sku_lift
GROUP BY category_name, promo_type
ORDER BY category_name, avg_discount_pct;
```

## 6. Store-Cluster & Demographic Demand Affinity Index

Quantifies how each `region_cluster × store_type` over- or under-indexes relative to chain category mix (`100 = chain average`), alongside Private Label penetration and realized price tier.

```sql
WITH anchor AS (
  SELECT MAX(DATE(transaction_dt)) AS end_date
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales`
),
scoped AS (
  SELECT
    st.region_cluster,
    st.store_type,
    a.subcategory_name,
    a.is_private_label,
    s.sku_subtotal,
    s.sku_units_sold
  FROM `<YOUR_PROJECT_ID>.<YOUR_DATASET>.sales` s
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.articles` a USING (sku_nbr)
  JOIN `<YOUR_PROJECT_ID>.<YOUR_DATASET>.stores` st USING (store_id)
  WHERE s.transaction_dt >= TIMESTAMP(DATE_SUB((SELECT end_date FROM anchor), INTERVAL 90 DAY))
    AND s.transaction_dt < TIMESTAMP(DATE_ADD((SELECT end_date FROM anchor), INTERVAL 1 DAY))
    AND a.article_status = 'ACTIVE'
),
chain_mix AS (
  SELECT
    subcategory_name,
    SAFE_DIVIDE(SUM(sku_subtotal), (SELECT SUM(sku_subtotal) FROM scoped)) AS chain_share
  FROM scoped
  GROUP BY subcategory_name
),
cluster_totals AS (
  SELECT region_cluster, store_type, SUM(sku_subtotal) AS cluster_rev
  FROM scoped
  GROUP BY 1, 2
)
SELECT
  sc.region_cluster,
  sc.store_type,
  sc.subcategory_name,
  ROUND(SUM(sc.sku_subtotal), 2) AS rev_13w_aud,
  ROUND(100 * SAFE_DIVIDE(SAFE_DIVIDE(SUM(sc.sku_subtotal), ct.cluster_rev), cm.chain_share), 1) AS demand_affinity_index,
  ROUND(100 * SAFE_DIVIDE(SUM(IF(sc.is_private_label, sc.sku_subtotal, 0)), SUM(sc.sku_subtotal)), 1) AS pl_rev_share_pct,
  ROUND(SAFE_DIVIDE(SUM(sc.sku_subtotal), SUM(sc.sku_units_sold)), 2) AS avg_unit_price_aud
FROM scoped sc
JOIN cluster_totals ct USING (region_cluster, store_type)
JOIN chain_mix cm USING (subcategory_name)
WHERE sc.subcategory_name IN ('Functional & Energy Drinks', 'Better-For-You Snacks', 'Pasta, Rice & Grains', 'Laundry & Cleaning')
GROUP BY sc.region_cluster, sc.store_type, sc.subcategory_name, ct.cluster_rev, cm.chain_share
ORDER BY sc.subcategory_name, demand_affinity_index DESC;
```
