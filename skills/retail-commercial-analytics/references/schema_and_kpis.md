# Retail Schema & Canonical KPI Contract

## 1. Entity Relationship Map

```text
articles (sku_nbr PK) ──1:N──> store_stock_ranging_current (store_id, sku_nbr PK) <──N:1── stores (store_id PK)
articles (sku_nbr PK) ──1:N──> sales (basket_key, sku_nbr)                        <──N:1── stores (store_id PK)
articles (sku_nbr PK) ──1:N──> commercial_plan (plan_date, sku_nbr, region_cluster PK)  [Optional Enrichment]
```

## 2. Core vs. Optional Schema Contract (Extensibility Matrix)

Every skill in this suite is designed to work on **both** the bundled 5-table sandbox and custom enterprise retail schemas. Only **Core** columns are strictly required; **Optional** tables/columns automatically unlock richer modeling when present and degrade gracefully when absent.

| Entity | Core Required Columns | Optional Enrichments (Auto-Detected) |
| :--- | :--- | :--- |
| **`articles`** *(Product Master)* | `sku_nbr`, `sku_name`, `category_id`, `category_name`, `subcategory_id`, `subcategory_name`, `segment_id`, `segment_name`, `price`, `unit_cost`, `gross_margin_pct` | `brand_name`, `is_private_label`, `is_cold_chain`, `sku_dim_x/y/z`, `sku_volume`, `sku_weight`, `default_facings`, `case_pack_qty`, `supplier_id`, `supplier_name`, `article_status`, `shelf_life_days`, `vendor_funding_pct` |
| **`stores`** *(Store Master)* | `store_id`, `store_name`, `store_type`, `store_state` | `store_category`, `store_country`, `store_postcode`, `region_cluster`, `store_size_sqm`, `total_shelf_facings_capacity` |
| **`store_stock_ranging_current`** *(Inventory & Ranging)* | `store_id`, `sku_nbr`, `ranging_status`, `soh`, `current_facings` | `on_order_qty`, `reorder_point`, `lead_time_days`, `snapshot_date`, `oos_days_13w` |
| **`sales`** *(Item-Level POS)* | `transaction_dt`, `store_id`, `sku_nbr`, `sku_units_sold`, `sku_subtotal`, `gross_margin` | `basket_key`, `transaction_total` *(duplicated per basket — never sum directly)*, `sku_price`, `unit_cost`, `is_promo`, `regular_price`, `promo_type`, `loyalty_member_id` |
| **`commercial_plan`** *(Optional 5th Table)* | *(Entire table optional)* | `plan_date`, `sku_nbr`, `region_cluster` (or `store_id`), `regular_price`, `planned_price`, `is_promo`, `promo_type`, `promo_depth_pct` |

### Status Codes (`ranging_status`)
- `RA` — Ranged & Active (healthy stock on hand).
- `LOW` — Ranged, Low Stock (`0 < soh < reorder_point`, stockout risk).
- `OOS` — Ranged, Out of Stock (`soh = 0`, lost sales occurring now).
- `NR` — Not Ranged in this store format (`current_facings = 0`).
- `D` — Deleted / Discontinued (`current_facings = 0`).

### Custom Retailer Schema Mapping (`--schema-map`)
If a retailer uses different BigQuery table or column names, either expose lightweight SQL views matching the canonical names above **or** pass a JSON schema map to any bundled script (`--schema-map my_retailer.json`):

```json
{
  "tables": {
    "articles": "dim_product",
    "stores": "dim_store",
    "ranging": "fact_store_inventory_current",
    "sales": "fact_pos_line_items",
    "commercial_plan": "plan_promo_calendar"
  },
  "columns": {
    "sku_nbr": "item_id",
    "sku_name": "item_description",
    "sku_subtotal": "net_sales_amt",
    "sku_units_sold": "qty_sold",
    "transaction_dt": "txn_timestamp"
  }
}
```
Any unmapped table or column automatically defaults to its canonical name, and all scripts inspect `INFORMATION_SCHEMA.COLUMNS` at runtime to detect which optional columns exist before generating SQL.

---

## 3. Canonical Retail KPI Formulas

| KPI | Exact Formula / BigQuery Expression | Buyer Interpretation |
| :--- | :--- | :--- |
| **Net Sales ($)** | `SUM(s.sku_subtotal)` | Total item/category revenue |
| **Gross Margin ($)** | `SUM(s.gross_margin)` | Invoice profit contribution after COGS |
| **Net-Net Commercial Margin ($)** *(optional)* | `SUM(s.gross_margin + s.unit_cost * s.sku_units_sold * a.vendor_funding_pct)` | Profit including supplier co-op / scan-down funding |
| **Realized GM%** | `SAFE_DIVIDE(SUM(s.gross_margin), SUM(s.sku_subtotal))` | Effective margin after promotional markdowns |
| **Rate of Sale (ROS)** | `SAFE_DIVIDE(SUM(s.sku_units_sold), ranged_stores * weeks_in_window)` | Average units sold per ranged store per week |
| **Distribution % (Numeric)** | `SAFE_DIVIDE(COUNTIF(ranging_status IN ('RA','LOW','OOS')), COUNT(*))` | % of network stores ranging the SKU |
| **Snapshot OOS Rate %** | `SAFE_DIVIDE(COUNTIF(ranging_status = 'OOS'), COUNTIF(ranging_status IN ('RA','LOW','OOS')))` | Point-in-time % of ranged stores out of stock |
| **Trailing 13W OOS Rate %** *(optional)* | `SAFE_DIVIDE(SUM(oos_days_13w), COUNTIF(ranging_status IN ('RA','LOW','OOS')) * 91.0)` | De-censored historical availability loss (avoids single-day snapshot distortion) |
| **Promo Penetration %** | `SAFE_DIVIDE(SUM(IF(s.is_promo, s.sku_subtotal, 0)), SUM(s.sku_subtotal))` | Share of revenue sold on promotion |
| **Effective Promo Depth %** *(optional)* | `SAFE_DIVIDE(s.regular_price - s.sku_price, s.regular_price)` | True temporary discount off recorded regular shelf price |
| **Basket Penetration %** | `SAFE_DIVIDE(COUNT(DISTINCT s.basket_key), total_baskets_in_period)` | % of all shopper trips containing the SKU |
| **Linear Shelf Width (cm)** | `r.current_facings * a.sku_dim_x` | Physical horizontal shelf space consumed per store |
| **Space Productivity (GM$/cm/wk)** | `SAFE_DIVIDE(SUM(s.gross_margin), SUM_network_facings * a.sku_dim_x * weeks)` | Profit per linear cm per store per week |
| **Days of Cover (DOC)** | `SAFE_DIVIDE(soh, daily_avg_units_sold)` | Days until stockout at expected run rate |
| **Case-Pack Shrink Risk** *(optional)* | `(a.case_pack_qty / (ros / 7.0)) > a.shelf_life_days` | Flags slow-turning perishable SKUs where a single carton spoils before selling through |
| **ABC Velocity Tier** | Cumulative revenue share within category: `A` (top 80%), `B` (next 15%), `C/D` (bottom 5%) | Core range segmentation |
