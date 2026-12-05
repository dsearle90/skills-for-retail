---
name: prospective-npd-analyser
license: Apache-2.0
description: >-
  Parallel retail data science, local and overseas market research, lookalike
  analog forecasting, stratified basket halo, cannibalization simulation,
  causal sensitivity stress-testing, and financial modelling to evaluate
  whether swapping an incumbent SKU (Product A) for a prospective New Product
  Development SKU (Product B) will deliver net category sales and margin uplift
  (Altitude 3). Use for 1-for-1 or small-batch (2-5) product swap and NPD
  listing evaluations across any BigQuery retail schema. Don't use for routine
  historical sales queries (use retail-commercial-analytics), short-term
  stockout forecasting on existing SKUs (use retail-demand-forecasting), or
  full constrained portfolio optimization across 10+ candidates (use
  range-review-skill).
metadata:
  display_name: Prospective NPD Swap Analyser
  display_description: Parallel market research, de-confounded basket halo, Monte Carlo & causal sensitivity stress-testing for Product A vs. Product B swaps.
  version: "1.2.0"
---

# Prospective NPD Swap Analyser (Altitude 3)

This skill elevates a Retail Buyer from gut-feel SKU swaps to rigorous, data-grounded **Net Incremental Category Uplift** analysis. Given an incumbent SKU (**Product A**) and a prospective candidate (**Product B**, e.g., `article_status = 'CANDIDATE_NPD'` or supplier pitch), it runs **5 parallel analytical workstreams** and synthesizes a board-ready **Go / Regional Trial / No-Go** recommendation—including an exact **Break-Even Causal Frontier** and a ready-to-execute **Matched-Pair Store A/B Trial Design** for hypotheses that observational POS data cannot prove on its own.

## Bundled Resources

| Resource | Purpose |
| :--- | :--- |
| [NPD Science & Market Research Framework](references/npd_science_and_research_framework.md) | Methodology for local + overseas trend triangulation, cold-start analog forecasting, trip-mission stratified halo, Kök-Fisher cannibalization & transferable demand, break-even causal frontiers, and matched-pair store trials |
| [Decision Scorecard Template](references/decision_scorecard_template.md) | Executive output format for presenting the Product A vs. Product B swap recommendation, break-even frontier, sensitivity grid, and store trial plan |
| [npd_swap_simulator.py](scripts/npd_swap_simulator.py) | Schema-adaptive Python Monte Carlo simulator (`INFORMATION_SCHEMA` auto-discovery + `--schema-map`) with Product A OOS de-censoring, promo-parity NPD pricing, correlated factor shocks, exact break-even causal frontier, net-net vendor funding, and 1-to-1 matched-pair store A/B trial design |

## Parallel Execution Protocol (5 Workstreams)

Execute these 5 workstreams in parallel before synthesizing:

### Workstream 1: Local Market & Competitive Intelligence
- Benchmark the **local retail market** (e.g., Coles, Woolworths, Aldi, IGA in ANZ, or the retailer's home market):
  - Does Product B fill a genuine **price-tier, pack-size, flavour, or dietary whitespace**?
  - How does shelf `price` compare against local competitors and promotional cadence?
  - Are there regional or seasonal launch catalysts?

### Workstream 2: Overseas Leading-Indicator Market Research
- Research **leading overseas retail markets** (UK: Waitrose/M&S/Tesco; US: Whole Foods/Target/Trader Joe's; EU/Japan) that often lead local mainstream adoption by **12–24 months**:
  - Look for **Stage-2 repeat proof** (expanding shelf space, mainstream rollout, private-label fast-followers), not short-lived social hype.
  - Derive a defensible **Market Momentum Multiplier** (`0.90x` saturated/fading, `1.00x` parity, `1.08x–1.22x` validated growth) with cited sources and pass it to `--momentum-mult`.

### Workstream 3: Empirical Incumbent Audit, Stratified Basket Halo & Lookalike Analog Forecasting
- Ground **Product A** in BigQuery (auto-adapting to the retailer's schema via `INFORMATION_SCHEMA` / `--schema-map`):
  - 52-week Sales `$`, Gross Margin `$` & `%`, ROS (units/ranged store/week), Promo share, OOS rate.
  - **Loyalty & Destination Risk (`loyalty_member_id`, if present):** Repeat purchase rate — flags destination SKUs where delisting triggers store switching.
  - **Stratified Basket Halo (`basket_key` + `store_type` + weekend/weekday, if present):** Compares non-item basket value within the **same store format and day-type stratum** to reduce trip-mission selection bias, and labels halo explicitly as a *correlational upper bound*.
- Solve **Product B's Cold-Start Problem** via multi-attribute lookalike matching against `ACTIVE` SKUs across segment, subcategory, price proximity, volume, cold-chain, and brand/private-label tier.

### Workstream 4: Hybrid Merchant Judgment + Quantitative Simulation
- **Combine your semantic/merchandising judgment with deterministic math (Hybrid Neuro-Symbolic Workflow):**
  - Tabular POS data cannot judge flavor appeal, dietary uniqueness (e.g., only gluten-free/caffeine-free item in a segment), brand fatigue, or local demographic fit.
  - Synthesize Workstreams 1 & 2 into a small structured JSON file (`llm_priors.json`) with auditable per-SKU adjustments (`commercial_fit_mult`, `differentiation_score` in `[0,1]`, `protect_from_delist`, `reject_candidate`, and a 1-sentence `rationale`), then pass `--llm-priors-json` into the simulator:
  ```bash
  python3 scripts/npd_swap_simulator.py \
    --sku-a <INCUMBENT_SKU> \
    --sku-b <CANDIDATE_SKU> \
    --llm-priors-json /tmp/llm_priors.json
  ```
- Inspect `buyer_plain_english`, Bear/Base/Bull financials, the Zero-Halo break-even thresholds, and the matched-pair store trial plan.

### Workstream 5: Physical Shelf-Fit, Perishable Shrink & Commercial Viability
- Audit physical and commercial parity:
  - **Facing & Width Compatibility (`sku_dim_x * facings`):** Does B fit A's footprint?
  - **Cold-Chain Constraint (`is_cold_chain`):** Blocker if A is ambient and B requires chilled/frozen cabinet space.
  - **Case-Pack Turn & Perishable Shrink (`case_pack_qty`, `shelf_life_days` if present):** Flag backroom drag if carton turn > 5 weeks, and flag **hard shrink risk** if carton turn days exceed `shelf_life_days`.
  - **Vendor Funding & Private-Label Mix (`vendor_funding_pct`, `supplier_id`, `is_private_label`):** Evaluate net-net commercial margin when supplier funding data exists.

## Decision Rules & Buyer-First Synthesis

Format the final answer using the **1-page plain-English template** in [references/decision_scorecard_template.md](references/decision_scorecard_template.md):
- **Speak Buyer, Not Data Scientist:** Never put Greek letters (`κ`, `τ`, `Δ`), statistical power jargon, or raw code enums on Page 1. Use the `buyer_plain_english` translations and tuck full technical diagnostics into the collapsible Appendix.
- **`GO (Swap Nationally)`:** Expected profit > 0, ≥7-in-10 win odds, stays positive without basket halo, no cold-chain/shrink blocker, and passes semantic/market review.
- **`TEST IN SELECT STORES FIRST`:** Positive expected profit with 5–6-in-10 win odds, OR sensitive to assumptions, OR strong Metro/Hypermarket fit with slow small-format carton turn — include the 1-to-1 matched-pair store trial cohort and Week-8 pass/fail sales pace.
- **`NO-GO (Keep Current Item or Pick Weaker Donor)`:** Negative expected profit, protected dietary/loyalty anchor, rejected on semantic/market fit, or unresolvable cold-chain blocker.

## Guardrails

- **No Hallucinated Numbers:** Every revenue, ROS, halo, waterfall, and stress-test figure MUST come from BigQuery and `scripts/npd_swap_simulator.py`.
- **Report Causal Limits Transparently:** Never present observational basket halo or Monte Carlo probabilities as causal proof; always include the `Zero Halo` and parameter-shock stress table.
- **Scale Boundary:** For 10+ candidates under total category shelf constraints, hand off to `range-review-skill`.
