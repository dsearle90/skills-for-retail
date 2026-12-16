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
  version: "1.3.0"
---

# Retail Commercial Analytics (Altitude 1)

This skill grounds AI retail assistants in canonical merchandising semantics over BigQuery (and Dataplex Knowledge Catalog). It adapts to any retailer's BigQuery table and column naming while enforcing audit-ready retail KPI math.

## Bundled References

| Reference | When to Read |
| :--- | :--- |
| [Schema & KPI Contract](references/schema_and_kpis.md) | Before writing SQL against any retail dataset, mapping a custom retailer schema via `INFORMATION_SCHEMA`, or computing ROS, margin, promo lift, space productivity, or OOS rates |
| [Commercial SQL Playbook](references/sql_playbook.md) | When running schema discovery or standard Altitude 1 buyer queries (category scorecard, top sellers, slow movers, state/format splits, SKU-fixed-effect promo lift, store-cluster affinity index) |

## BigQuery Execution Mode (Zero Shims, Zero `DECLARE`)

- **Never use `DECLARE` scripting statements.** Read-only BigQuery MCP/connector tools (`execute_sql_readonly`) reject multi-statement scripts. Always write a **single read-only `SELECT`** using `WITH anchor AS (SELECT MAX(DATE(transaction_dt)) AS end_date FROM ...)` (or substitute a literal `DATE 'YYYY-MM-DD'` if the table enforces `require_partition_filter`).
- **Use your native BigQuery tool directly** (`execute_sql_readonly`, BigQuery Connector, or `bq`). Never build custom `bq` CLI shims or wrap `remote_cli`.

## Schema Extensibility (Adapting to Any Retailer's BigQuery Warehouse)

1. **Discover the live schema first** via `INFORMATION_SCHEMA.COLUMNS` (Query 0 in [references/sql_playbook.md](references/sql_playbook.md)).
2. **Map physical tables & columns** to the canonical contract in [references/schema_and_kpis.md](references/schema_and_kpis.md):
   - **Core (Required):** Product master (`articles`), Store master (`stores`), Inventory/Ranging (`store_stock_ranging_current`), and POS transactions (`sales`).
   - **Optional Enrichments (Graceful Degradation):** `commercial_plan`, `regular_price`, `promo_type`, `oos_days_13w`, `shelf_life_days`, `vendor_funding_pct`, `loyalty_member_id`, `basket_key`.
3. **Degrade gracefully when optional columns are absent:** Never fail or fabricate values — skip unavailable enrichments and note what was omitted in the appendix.

## Mandatory Commercial Guardrails

1. **NEVER `SUM(transaction_total)` across item rows in `sales`.** Sum line-item `sku_subtotal` for SKU/category revenue; deduplicate `basket_key` (or use `SUM(sku_subtotal) / COUNT(DISTINCT basket_key)`) for basket totals / ABV.
2. **Filter `article_status = 'ACTIVE'`** (when present) for current ranged metrics; exclude `CANDIDATE_NPD` unless explicitly asked.
3. **Divide ROS by active ranged stores only** (`ranging_status IN ('RA', 'LOW', 'OOS')`), never total chain stores.
4. **Never count `NR` or `D` stores (`soh = 0`) as stockouts (`OOS`).**
5. **Anchor relative windows to `MAX(DATE(transaction_dt))`** (not `CURRENT_DATE()`): L4W = 28d, L13W = 91d, MAT = 364d.
6. **Compute promo lift on a within-SKU daily velocity basis** when `regular_price`/`promo_type` exist (never pooled category averages).
7. **Do not hardcode store-count minimums** (e.g., `ranged_stores >= 50` returns zero rows on smaller chains) — default to `ranged_stores >= 1` unless the buyer specifies a distribution floor.

## Mandatory Output Structure (3-Part Progressive Disclosure, Brevity & Charts)

- **Brevity is key.** No walls of text, no SQL/tool narration, no filler, and never repeat Part 1 inside Part 2 or Part 3. Translate technical KPIs into plain buyer English (e.g., `demand_affinity_index = 142.1` → *"Metro Express sells **42% more** BFY Snacks than chain average"*).
- **Charts policy:** **Do NOT render charts, plots, or visual widgets unless the user explicitly asks for a chart** (or a visual is strictly unavoidable). Default to crisp text and compact tables.
- **Always split your response into exactly 3 parts** (leave a blank line right after `</summary>` so Markdown tables/lists render properly):
  1. **Part 1 — Succinct Answer (Always Visible):** 2–3 sentence commercial takeaway + at most **one** compact summary table (≤6 columns, top 10 rows max) + 1 clear next action.
  2. **Part 2 — `<details><summary><b>Go Deeper</b></summary>` (Collapsed by default):** Concise in-depth reasoning (~10–15 lines max) — key category/format drivers, promo/margin trade-offs, and notable outliers or follow-up hooks (e.g., hand off low-cover heroes to `retail-demand-forecasting` or slow movers to `prospective-npd-analyser` / `range-review-skill`).
  3. **Part 3 — `<details><summary><b>Deep Dive & Appendix</b></summary>` (Collapsed by default):** Extended breakdown tables (if >10 rows or multiple cuts), KPI definitions/guardrails applied, and detected schema capabilities.
