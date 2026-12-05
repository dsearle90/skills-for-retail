---
name: range-review-skill
license: Apache-2.0
description: >-
  End-to-end Retail Category Range Review and integrated constrained assortment
  and shelf-space optimization across 10-50+ candidate products at national or
  store-cluster grain (Altitude 4). Orchestrates commercial baseline
  diagnostics, plan-conditioned TimesFM forward demand, local and overseas
  market whitespace research, stratified basket halo and MNL cannibalization
  modelling, and deterministic constrained optimization across any BigQuery
  retail schema (maximizing category sales and margin under fixed SKU count,
  fixed shelf facings, fixed linear width, and cold-chain constraints). Use
  when asked to run a complete range review, optimize a category assortment
  nationally or per store format (Hypermarket / Supermarket / Metro Express),
  rationalize SKUs, or rank 10+ candidate NPDs against an existing range. Don't
  use for single 1-for-1 SKU swaps (use prospective-npd-analyser), standalone
  TimesFM stockout checks (use retail-demand-forecasting), or ad-hoc sales
  lookups (use retail-commercial-analytics).
metadata:
  display_name: Retail Range Review Optimizer
  display_description: Schema-adaptive 50-candidate constrained assortment & shelf-space optimization (national or store-cluster grain).
  version: "1.2.0"
---

# Retail Range Review & Assortment Optimization (Altitude 4)

This is the highest-altitude retail merchandising skill: a Retail Buyer delegates a **complete, end-to-end category range review** (evaluating all incumbents alongside up to **50+ candidate NPDs**) at either national or **store-cluster grain** (`Hypermarket`, `Supermarket`, `Metro Express`, or `--region-cluster Metro|Suburban|Regional`).

It composes lower-altitude capabilities (`retail-commercial-analytics`, `retail-demand-forecasting` via `--forecast-json`, and `prospective-npd-analyser`) with a schema-adaptive, deterministic assortment + shelf-space optimizer grounded in retail operations research (Hübner & Schaal 2017; Kök & Fisher 2007; dynamic spend-normalized Nested MNL choice & portfolio robustness stress-testing).

## Bundled Resources

| Resource | Purpose |
| :--- | :--- |
| [Assortment Optimization Science](references/assortment_optimization_science.md) | Mathematical specification: integrated SKU + facing optimization, space elasticity, spend-normalized dynamic Nested MNL saturation, promo-controlled YoY trend, historical OOS de-censoring, perishable shrink penalty, and 4-regime robustness stress-testing |
| [Range Review & Supplier Brief Template](references/range_review_brief_template.md) | Board-ready output template covering No-Regret Core vs. Cluster-Trial actions, 3-scenario Pareto financial table, clearance cost & physical space audit, and supplier negotiation talking points |
| [range_optimizer.py](scripts/range_optimizer.py) | Schema-adaptive Python solver (`INFORMATION_SCHEMA` auto-discovery + `--schema-map` + `--forecast-json`) solving Pareto-consistent **Sales-Max**, **Margin-Max**, and **Balanced Optimum** portfolios + a **4-Regime Robustness Envelope** under hard SKU, facing, linear-cm, cold-chain, and Private Label constraints |

## 6-Stage End-to-End Range Review Workflow

### Stage 1: Schema Discovery & Baseline Category Diagnostics
*(Applies `retail-commercial-analytics` guardrails)*
- If running against an unfamiliar retailer warehouse, inspect `INFORMATION_SCHEMA.COLUMNS` and pass `--schema-map` if table/column names differ from the canonical schema.
- Pull baseline 52W / 13W sales, gross margin $, realized GM%, promo reliance, current SKU count, total facings, total linear shelf width (`cm`), and cold-chain facings.

### Stage 2: Plan-Conditioned Forward Demand & Stockout Audit
*(Applies `retail-demand-forecasting` / BigQuery `AI.FORECAST`)*
- Identify rising-velocity heroes where TimesFM + `commercial_plan` demand exceeds `soh` or trailing `oos_days_13w` is high — prime **Facing Expansion Candidates**.

### Stage 3: Hybrid Semantic Merchant Review (`--llm-priors-json`)
- **Do NOT leave the range review 100% blind to unstructured merchandising semantics.** Tabular BigQuery columns cannot tell whether a flavor is a commercial gimmick, whether 5 top candidates are all identical Berry flavors, whether a slow incumbent is the *only* gluten-free or entry-price anchor in the segment, or which products match a local demographic cluster (`Metro Express` vs. `Regional`).
- Combine brief local + overseas market research with a quick semantic audit of the candidate NPD titles and low-velocity incumbents, and write an auditable `llm_priors.json` file:
  ```json
  {
    "NPD900001": {"commercial_fit_mult": 1.18, "variety_tag": "citrus_botanical", "rationale": "Proven overseas functional soda growth + native AU flavour whitespace"},
    "NPD900018": {"reject_candidate": true, "rationale": "Polarising niche detox flavour — weak mainstream repeat appeal"},
    "SKU100118": {"protect_from_delist": true, "rationale": "Entry price-point Private Label anchor in Clean Energy"}
  }
  ```
- Pass `--llm-priors-json` to `range_optimizer.py` so the solver enforces variety diversity (`--max-per-variety 3`), honors merchant exclusions/protections, and outputs an exact **Pure-Quant vs. Hybrid (`llm_judgment_impact`)** financial reconciliation.

### Stage 4: De-Confounded Candidate Scoring, Stratified Halo & Transferable Demand
*(Applies `prospective-npd-analyser` methodology at portfolio scale)*
- `range_optimizer.py` computes:
  - Distribution-normalized ROS lookalike analog velocity and promo-parity NPD realized pricing (no artificial margin-to-velocity inflation or full-price NPD bias).
  - **Promo-controlled YoY same-13-week trend (`L13W_nonpromo / L13W_LY_nonpromo`)** when ≥15 months of history and `is_promo` exist (avoiding seasonal and promo-timing confounding).
  - **Trailing `oos_days_13w` de-censoring** when available (instead of extrapolating from a 1-day OOS snapshot).
  - **Deduplicated trip-mission stratified non-promo Basket Halo** (labelled explicitly as a correlational upper bound) and loyalty destination-anchor protection.
  - **Spend-Normalized Dynamic Nested MNL Segment Saturation** calibrating outside-option share $s_{0,g}$ from segment SKU depth, plus perishable shrink penalties and delist SOH clearance cost reporting.

### Stage 5: Deterministic Constrained Assortment & Shelf-Space Optimization + Robustness Envelope
- **ALWAYS run `scripts/range_optimizer.py`** — NEVER optimize 50+ SKUs or calculate facing-constrained totals manually in prose!
  ```bash
  # Optional: export Altitude 2 forward demand signals first
  python3 ../retail-demand-forecasting/scripts/run_stockout_forecast.py \
    --grain sku --horizon 14 --top-skus 20 --all-skus --format json > /tmp/alt2_forecast.json

  # National balanced review coupled with Altitude 2 forward demand + 4-regime robustness envelope
  python3 scripts/range_optimizer.py \
    --subcategories "Functional & Energy Drinks,Better-For-You Snacks" \
    --forecast-json /tmp/alt2_forecast.json \
    --max-new-listings 15

  # Store-cluster review (e.g., Small Format Metro Express or Regional demographic cluster)
  python3 scripts/range_optimizer.py \
    --subcategories "Functional & Energy Drinks,Better-For-You Snacks" \
    --store-type "Metro Express" \
    --max-new-listings 10
  ```
  *(Supports `--schema-map`, `--forecast-json`, `--category`, `--subcategories`, `--store-type`, `--region-cluster`, `--max-skus`, `--max-facings`, `--max-linear-cm`, `--min-pl-share`, `--max-new-listings`, `--npd-momentum-mult`, `--include-vendor-funding`, `--skip-robustness`, `--scenario all|sales|margin|balanced`.)*
- Hard constraints enforced by default:
  - `total_skus <= baseline_skus` · `total_facings <= baseline_facings` · `total_linear_cm <= baseline_linear_cm` · `cold_chain_facings <= baseline_cold_chain_facings` · `segment coverage >= 1 SKU` · `PL share >= baseline PL share`.
- Generates **3 Pareto-consistent portfolios** vs. Baseline (**Sales-Max**, **Margin-Max**, **Balanced Optimum**) AND a **4-Regime Robustness Envelope** (`Zero Halo`, `Higher Cannibalization`, `Low Space Elasticity β=0.10`, `Conservative NPD Momentum 0.95x`) tagging every action as **`NO_REGRET_CORE`** vs. **`CLUSTER_TRIAL_CANDIDATE`**.

### Stage 6: Store-Cluster Localization & 1-Page Buyer Action Plan
- For format-specific execution, run `range_optimizer.py` with `--store-type "Hypermarket"`, `"Supermarket"`, and `"Metro Express"` (or `--region-cluster`) rather than hand-waving format edits in prose.
- Deliver a **simple, jargon-free 1-page Buyer Action Plan** using [references/range_review_brief_template.md](references/range_review_brief_template.md) (3 buckets: **Do Now**, **Test First**, **Supplier Talking Points**). Keep Greek letters (`β`, `τ`), `v0`, and raw code labels out of Page 1—place the full scenario, space-audit, stress-test, and LLM-override reconciliation inside the collapsible Technical Appendix.

## Strict Anti-Hallucination & Constraint Guardrails

1. **Hard Space Conservation Proof:** Include a **Physical Space Audit Table** proving all SKU, facing, linear-cm, cold-chain, and Private Label constraints hold.
2. **Net-of-Cannibalization & Honest Scope Reporting:** Report net incremental Sales & GM (after Nested MNL cannibalization and transferable demand), explicitly note that prices/promos are held at historical/planned run-rates (2P optimization), and state which optional schema fields were present or degraded.
3. **Deterministic Tool Grounding:** Every SKU action, facing count, shelf width, and financial uplift figure must trace directly to BigQuery and `scripts/range_optimizer.py`.
