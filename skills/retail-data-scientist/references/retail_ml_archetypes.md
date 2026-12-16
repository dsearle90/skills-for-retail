# Retail Data Science Archetypes — Framing, Leakage & Missing-Data Playbook

Use this reference to frame any retail supervised ML request like an experienced retail data scientist before writing feature SQL.

---

## 1. Customer Churn / Lapsing (`--archetype churn`)

- **Critical Framing Fork (State Explicitly!):**
  - **Contractual Churn** (subscriptions, paid loyalty tiers like `Sealion+`): Target = `1` if `cancel_requested_date` (or `end_date`) falls in `(T0, T0 + H]` among subscriptions active at `T0`.
  - **Non-Contractual Retail Lapsing** (supermarket/convenience/apparel POS): Target = `1` if an **active shopper** (≥1 valid basket in `[T0 - 90d, T0]`) records **zero** baskets in `(T0, T0 + H]` (typical `H = 60d` for grocery/QSR, `90–180d` for specialty/apparel).
- **Mandatory Eligibility Filters:** Exclude voided transactions; require minimum tenure (`signup_date <= T0 - 30d`) to prevent cold-start confounding; exclude trial-only accounts or model trial conversion separately.
- **Classic Retail Leakage Traps (MUST Exclude or Reconstruct Point-in-Time):**
  - `members.lifetime_spend_aud`, `members.points_balance`, `members.account_status`, `members.loyalty_tier` (current snapshots — leak post-`T0` activity!).
  - `cancel_requested_date`, `cancellation_reason`, `cancel_channel`, `save_offers_accepted`.
  - Support tickets with `outcome = 'Cancelled'` or `category LIKE '%Cancel%'` inside a 3–7 day blackout before `T0`.
  - Exit-survey `future_intent` collected after cancellation.
- **High-Signal Point-in-Time Features:** Recency (`days_since_last_tx`), Frequency (`tx_30d`, `tx_90d`), Velocity ratio (`(tx_30d * 3) / tx_90d`), Spend & Avg Basket, Discount reliance (`discount / gross`), Margin %, Category/Channel breadth, Pre-`T0` support ticket count & avg CSAT, Offer open/redemption rate (fatigue), Subscription price-hike delta (`current_price - start_price` as of `T0`), Tenure.
- **Retail Biases to Audit:**
  - *Loyalty card non-scan bias:* Anonymous cash/card baskets (`member_id IS NULL`) make card-fatigued shoppers look churned.
  - *Right-censoring:* Never set `T0 > max_date - H`.
  - *Treatment confounding:* Past retention offers change churn rates unless held out.
- **Missing Tables Worth Flagging for Production Lift:** Digital/app clickstream & login decay (leads POS churn by 2–4 weeks), outbound retention holdout logs, payment card-token linkage for anonymous baskets, competitor store proximity/pricing.

### Single-Statement BigQuery Template (Non-Contractual 60-Day POS Churn)

```sql
WITH anchor AS (
  SELECT MAX(DATE(<tx_date>)) AS max_dt
  FROM `<PROJECT>.<TX_TABLE>`
),
cutoffs AS (
  SELECT DATE_SUB(max_dt, INTERVAL 150 DAY) AS cutoff_date FROM anchor
  UNION ALL
  SELECT DATE_SUB(max_dt, INTERVAL 60 DAY) AS cutoff_date FROM anchor
),
tx_clean AS (
  SELECT
    <member_id> AS member_id,
    DATE(<tx_date>) AS tx_date,
    <net_sales> AS net_sales,
    <discount> AS discount,
    <gross_margin> AS gross_margin
  FROM `<PROJECT>.<TX_TABLE>`
  WHERE <member_id> IS NOT NULL
    AND COALESCE(<is_voided>, FALSE) = FALSE
    AND MOD(ABS(FARM_FINGERPRINT(CAST(<member_id> AS STRING))), 100) < 20  -- deterministic sample cap
),
hist AS (
  SELECT
    c.cutoff_date,
    t.member_id,
    DATE_DIFF(c.cutoff_date, MAX(t.tx_date), DAY) AS recency_days,
    COUNT(*) AS freq_90d,
    COUNTIF(t.tx_date > DATE_SUB(c.cutoff_date, INTERVAL 30 DAY)) AS freq_30d,
    SUM(t.net_sales) AS spend_90d,
    SUM(IF(t.tx_date > DATE_SUB(c.cutoff_date, INTERVAL 30 DAY), t.net_sales, 0)) AS spend_30d,
    SAFE_DIVIDE(SUM(t.net_sales), COUNT(*)) AS avg_basket_90d,
    SAFE_DIVIDE(SUM(t.discount), NULLIF(SUM(t.net_sales + t.discount), 0)) AS discount_ratio_90d,
    SAFE_DIVIDE(SUM(t.gross_margin), NULLIF(SUM(t.net_sales), 0)) AS gm_ratio_90d,
    SAFE_DIVIDE(COUNTIF(t.tx_date > DATE_SUB(c.cutoff_date, INTERVAL 30 DAY)) * 3.0, COUNT(*)) AS velocity_ratio_30_vs_90
  FROM cutoffs c
  JOIN tx_clean t
    ON t.tx_date > DATE_SUB(c.cutoff_date, INTERVAL 90 DAY)
   AND t.tx_date <= c.cutoff_date
  GROUP BY 1, 2
),
fut AS (
  SELECT
    c.cutoff_date,
    t.member_id,
    COUNT(*) AS fut_tx_60d,
    SUM(t.net_sales) AS fut_spend_60d
  FROM cutoffs c
  JOIN tx_clean t
    ON t.tx_date > c.cutoff_date
   AND t.tx_date <= DATE_ADD(c.cutoff_date, INTERVAL 60 DAY)
  GROUP BY 1, 2
)
SELECT
  h.member_id,
  CAST(h.cutoff_date AS STRING) AS cutoff_date,
  DATE_DIFF(h.cutoff_date, DATE(m.<signup_date>), DAY) AS tenure_days,
  h.recency_days, h.freq_90d, h.freq_30d, h.spend_90d, h.spend_30d,
  h.avg_basket_90d, h.discount_ratio_90d, h.gm_ratio_90d, h.velocity_ratio_30_vs_90,
  m.<region_cluster> AS region_cluster,
  m.<age_band> AS age_band,
  IF(COALESCE(f.fut_tx_60d, 0) = 0, 1, 0) AS churn_60d
FROM hist h
JOIN `<PROJECT>.<MEMBERS_TABLE>` m ON h.member_id = m.<member_id>
LEFT JOIN fut f ON h.cutoff_date = f.cutoff_date AND h.member_id = f.member_id
WHERE DATE(m.<signup_date>) <= DATE_SUB(h.cutoff_date, INTERVAL 30 DAY)
LIMIT 15000;
```

---

## 2. Customer Lifetime Value (CLV) / Forward Spend (`--archetype clv`)

- **Target:** Forward `60d` or `90d` net spend (or gross margin `$`) in `(T0, T0 + H]`.
- **Statistical Nuances:** Heavy right-skew + zero-inflation (`30–70%` zeros) + severe **heteroscedasticity** (variance scales quadratically with spend). Always check **Breusch-Pagan** and benchmark **`log1p` target transform** (or Tweedie / two-stage hurdle: `P(active) * E[spend | active]`).
- **Leakage Traps:** Current `lifetime_spend_aud`, current `loyalty_tier`, unadjusted future returns.
- **Missing Tables:** Customer acquisition cost (CAC) & channel, net margin after delivery commissions/returns, household linkage.

---

## 3. Purchase Propensity / Next-Best-Offer / Promo Response (`--archetype propensity`)

- **Target:** Binary `1/0` redemption or category purchase in `(T0, T0 + H]`.
- **Statistical Nuances:** Strong **exposure/selection bias** (offers sent mostly to high-propensity loyalists). Distinguish **raw propensity** (`P(Y=1 | X)`) from **incremental uplift** (`P(Y=1 | T=1, X) - P(Y=1 | T=0, X)` — requires randomized holdouts).
- **Leakage Traps:** `redeemed_basket_id`, `discount_given_aud`, `incremental_spend_aud`, `opened_flag` if predicting *before* send.
- **Missing Tables:** Unredeemed digital impressions/views, randomized control/holdout flags, competitor promo calendars, store-level stock availability.

---

## 4. Demand / Price Elasticity / Markdown (`--archetype demand`)

- **Target:** Daily or weekly units sold (or `log1p(units)`) per `store × sku` or `cluster × sku`.
- **Statistical Nuances:** **OOS demand censoring** (days with `soh = 0` bias elasticity downward!), strong weekday/payday/holiday autocorrelation, heteroscedasticity across fast vs. slow movers, high VIF between `price`, `discount_pct`, and `is_promo`.
- **Leakage Traps:** Same-day `gross_sales_aud`, `gross_margin_aud`, end-of-day `soh` (after sales depleted stock!). Use start-of-day SOH or lag-1 SOH.
- **Missing Tables:** Historical daily OOS snapshots, competitor price scrapes, local weather, footfall/door counters, feature/endcap display logs.

---

## 5. Shrink / Waste / Perishable Spoilage (`--archetype shrink`)

- **Target:** Weekly waste units / `$` (regression) or high-waste alert `1/0` (classification) per `store × sku`.
- **Statistical Nuances:** Extreme zero-inflation, shelf-life truncation (`shelf_life_days <= 14`), case-pack minimum-order mismatch on low-ROS stores.
- **Missing Tables:** Cold-chain equipment temperature logs, batch-level expiry dates, delivery-receiving delay timestamps, markdown-sticker timing.

---

## 6. Returns / Refunds / Store Performance (`--archetype returns` / `general`)

- **Target:** Return/refund flag `1/0` (or store weekly net sales / margin).
- **Statistical Nuances:** Delayed return window (exclude last 14–30 days from training labels to avoid right-censoring false negatives!); group split by `store_id` or `cutoff_date`.
- **Missing Tables:** Product sizing/fit metadata, carrier/delivery damage logs, catchment demographics & competitor density.
