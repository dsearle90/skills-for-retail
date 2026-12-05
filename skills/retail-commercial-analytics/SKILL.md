---
name: retail-commercial-analytics
license: Apache-2.0
description: >-
  Canonical retail commercial analytics and BigQuery/Knowledge Catalog business
  semantics for Retail Buyers and Category Managers. Use when answering
  plain-English retail sales, gross margin, Rate of Sale (ROS), sell-through,
  promotional lift, store-cluster, supplier performance, or current
  ranging/inventory queries against retail POS and master data (Altitude 1),
  or as the shared KPI and schema-mapping foundation for forecasting and
  range-review workflows. Don't use for future demand forecasting (use
  retail-demand-forecasting), single NPD swap evaluations (use
  prospective-npd-analyser), or constrained 50-SKU assortment optimization
  (use range-review-skill).
metadata:
  display_name: Retail Commercial Analytics
  display_description: Query live retail sales, margins, ROS, promo lift, and ranging status across any BigQuery retail schema.
  version: "1.2.0"
---

# Retail Commercial Analytics (Altitude 1)

This skill grounds AI retail assistants in canonical merchandising semantics over BigQuery (and Dataplex Knowledge Catalog). It adapts to any retailer's BigQuery table and column naming while enforcing audit-ready retail KPI math.

## Bundled References

| Reference | When to Read |
| :--- | :--- |
| [Schema & KPI Contract](references/schema_and_kpis.md) | Before writing SQL against any retail dataset, mapping a custom retailer schema via `INFORMATION_SCHEMA`, or computing ROS, margin, promo lift, space productivity, or OOS rates |
| [Commercial SQL Playbook](references/sql_playbook.md) | When running schema discovery or standard Altitude 1 buyer queries (category scorecard, top sellers, slow movers, state/format splits, SKU-fixed-effect promo lift, store-cluster affinity index) |

## Schema Extensibility (Adapting to Any Retailer's BigQuery Warehouse)

Never assume a retailer uses the exact sandbox table or column names. Before writing queries on an unfamiliar dataset:

1. **Discover the live schema first** via `INFORMATION_SCHEMA.COLUMNS` (see Query 0 in [references/sql_playbook.md](references/sql_playbook.md)).
2. **Map the retailer's physical tables & columns** to the canonical semantic entities in [references/schema_and_kpis.md](references/schema_and_kpis.md):
   - **Core (Required):** Product master (`articles`), Store master (`stores`), Inventory/Ranging (`store_stock_ranging_current`), and POS transactions (`sales`).
   - **Optional Enrichments (Graceful Degradation):** Future price/promo calendar (`commercial_plan`), `regular_price`, `promo_type`, `oos_days_13w`, `shelf_life_days`, `vendor_funding_pct`, `loyalty_member_id`, `basket_key`.
3. **Degrade gracefully when optional columns are absent:** Never fail or fabricate values if a retailer lacks `commercial_plan`, `regular_price`, `vendor_funding_pct`, or `oos_days_13w` — skip that enrichment and state clearly which capability was omitted.
4. For the bundled Python scripts in Altitudes 2–4, pass a custom JSON mapping file (`--schema-map path/to/schema_map.json`) when table or column names differ from the default canonical contract.

## Mandatory Commercial Guardrails (Anti-Hallucination & SQL Safety)

1. **NEVER `SUM(transaction_total)` across item rows in `sales`.** `transaction_total` is duplicated on every line item sharing a `basket_key`.
   - For **item/SKU/category revenue**, ALWAYS sum line-item sales (`sku_subtotal`).
   - For **total basket revenue or Average Basket Value (ABV)**, deduplicate by `basket_key` first (or compute `SUM(sku_subtotal) / COUNT(DISTINCT basket_key)`).
2. **Always filter `article_status = 'ACTIVE'`** (if a status column exists) when reporting current ranged portfolio metrics. Exclude `CANDIDATE_NPD` rows unless the buyer explicitly asks about prospective new products.
3. **Never confuse Ranged vs. All Stores in Rate of Sale (ROS).** ROS must divide weekly units sold by **active ranged stores** (`ranging_status IN ('RA', 'LOW', 'OOS')`), NOT total chain store count, otherwise small-format or regional items appear artificially weak.
4. **Separate In-Stock (`RA`), Low Stock (`LOW`), Out of Stock (`OOS`), Not Ranged (`NR`), and Deleted (`D`).** Never count `NR` or `D` stores (`soh = 0`) as stockouts (`OOS`).
5. **Anchor relative time windows to `MAX(DATE(transaction_dt))`** (not `CURRENT_DATE()`) so historical snapshots and demos produce reproducible windows (L4W = 28d, L13W = 91d, MAT = 364d).
6. **Partition pruning:** On large partitioned POS tables, bind `end_date` via `DECLARE` (or a literal date) and filter directly on the partition column (`s.transaction_dt >= TIMESTAMP(...)`) so BigQuery performs static partition pruning.
7. **Separate regular price from promotional depth — and control for SKU mix:** When `regular_price` and `promo_type` are present, report regular-price vs. promotional volume separately and compute promotional lift on a **within-SKU daily velocity basis** (never pooled category `AVG(units_per_basket)`, which misses basket traffic lift and suffers from fast-mover selection bias).
8. **Respect store-cluster heterogeneity:** Never assume national averages reflect local store formats or demographic clusters; check cluster/format affinity indices before making chain-wide cuts.

## Standard Buyer Workflow

1. **Discover & Clarify Grain/Window:** Confirm the dataset schema (if new), hierarchy grain (`category`, `subcategory`, `segment`, `brand`, or `sku`), geographic/format cut (`state`, `store_type`, `region_cluster`), and time window (default: L13W anchored to `MAX(DATE(transaction_dt))`).
2. **Execute Grounded BigQuery SQL:** Use [references/schema_and_kpis.md](references/schema_and_kpis.md) and [references/sql_playbook.md](references/sql_playbook.md). Never estimate sales or margin figures from memory.
3. **Present a Simple Buyer Answer First (Zero Data-Science Jargon):**
   - Lead with a 2–3 sentence commercial takeaway in plain buyer language (dollars, margin %, units/store/week, and what to do next).
   - Translate technical SQL metrics into natural merchandising English:
     - `demand_affinity_index = 142.1` → *"Metro Express sells **42% more** Better-For-You Snacks than our chain average."*
     - `within_sku_velocity_lift_x = 1.72` & `-22.6% GM` → *"Half-price promos lift daily sales **1.7×**, but lose **23% margin** before supplier funding."*
   - Keep tables crisp (max 6–7 columns, top 10–15 rows) and call out **one clear next action** (e.g., high-velocity SKUs running low before a promo → `retail-demand-forecasting`; slow movers hogging 2+ facings → `prospective-npd-analyser` or `range-review-skill`).
