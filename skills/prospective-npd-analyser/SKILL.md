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
  version: "1.3.0"
---

# Prospective NPD Swap Analyser (Altitude 3)

This skill evaluates whether swapping an incumbent SKU (**Product A**) for a prospective candidate (**Product B**, e.g. `CANDIDATE_NPD`) delivers **Net Incremental Category Profit & Sales**. It runs **5 parallel analytical workstreams** and outputs a board-ready **Go / Store Trial / No-Go** verdict with a Zero-Halo break-even frontier and matched-pair store A/B trial design.

## Bundled Resources

| Resource | Purpose |
| :--- | :--- |
| [NPD Science & Market Research Framework](references/npd_science_and_research_framework.md) | Methodology for local + overseas trend triangulation, cold-start analog forecasting, stratified halo, Kök-Fisher cannibalization & transferability, break-even frontiers, and matched-pair store trials |
| [Decision Scorecard Template](references/decision_scorecard_template.md) | Mandatory 3-part progressive disclosure template (Visible verdict → `Go Deeper` → `Deep Dive & Appendix`) |
| [npd_swap_simulator.py](scripts/npd_swap_simulator.py) | Schema-adaptive Monte Carlo simulator supporting **BigQuery MCP/connector `--data-dir` mode** (zero `bq` CLI needed), `bq` CLI, or `google-cloud-bigquery` SDK |

## BigQuery Execution Mode (Check First — Zero Shims, Zero `DECLARE`)

- **Never write a custom `bq` CLI shim, wrap `remote_cli`, or use `DECLARE` statements.**
- **In BigQuery MCP / Gemini Enterprise sandboxes** (where BigQuery runs via `execute_sql_readonly` and `bq` CLI isn't installed or authenticated), pass `--data-dir`:
  1. Run `python3 scripts/npd_swap_simulator.py --project <PROJECT> --dataset <DATASET> --sku-a <SKU_A> --sku-b <SKU_B> --llm-priors-json /tmp/llm_priors.json --data-dir /tmp/npd_swap_data`.
  2. When the script outputs `{"status": "NEED_DATA", ...}`, execute all emitted single-statement SQL queries in parallel via `execute_sql_readonly` and save each raw output (flat JSON dicts, BigQuery REST `schema`/`rows`, JSONL, or CSV) to its `save_result_to` path.
  3. Re-run the exact same command: Stage 1 discovery (`schema`, `date_bounds`, `meta`) → Stage 2 extract (`incumbent`, `analog_pool`, `halo_partners`, `trial_stores`) → Stage 3 deterministic simulation JSON in <1s.
- **In local CLI/ADK environments** with authenticated `bq` CLI or `google-cloud-bigquery`, omit `--data-dir` to run directly (if neither is authenticated, the script automatically emits `NEED_DATA` without crashing).

## Parallel Execution Protocol (5 Workstreams)

1. **Local Market Intelligence:** Check local retail peers (e.g., Coles, Woolworths, Aldi, IGA or the retailer's home market) for price-tier, flavour, pack-size, or dietary whitespace and seasonal catalysts.
2. **Overseas Leading-Indicator Research:** Check UK/US/EU/Japan leading grocers (12–24 month lead indicators) for **Stage-2 repeat proof** (expanding shelf space, mainstream rollout, private-label followers) to ground `--momentum-mult` (`0.90x`–`1.22x`).
3. **Empirical Incumbent Audit & Lookalike Analog Forecasting:** Ground Product A's 52W sales, GM, OOS-adjusted ROS, loyalty repeat, and trip-mission stratified halo (correlational upper bound); match Product B against active lookalikes via `npd_swap_simulator.py`.
4. **Hybrid Merchant Judgment + Simulation (`--llm-priors-json`):** Encode qualitative flavour/dietary differentiation or anchor protections into `/tmp/llm_priors.json` (`commercial_fit_mult`, `differentiation_score`, `protect_from_delist`, `reject_candidate`, `rationale`) and run `scripts/npd_swap_simulator.py`.
5. **Physical & Commercial Viability:** Audit shelf width (`sku_dim_x * facings`), cold-chain compatibility (`is_cold_chain`), perishable case-pack turn vs. `shelf_life_days`, and net-net `vendor_funding_pct`.

## Decision Rules

- **`GO (Swap Nationally)`:** Expected profit > 0, ≥7-in-10 win odds, stays positive with Zero Halo, no cold-chain/shrink blocker, passes market review.
- **`TEST IN SELECT STORES FIRST`:** Positive expected profit with 5–6-in-10 win odds, assumption-sensitive, OR strong Metro/Hypermarket fit with slow small-format carton turn — cite the matched-pair trial count and Week-8 sales-pace gate.
- **`NO-GO (Keep Current Item)`:** Negative expected profit, protected dietary/loyalty anchor, weak market fit, or unresolvable cold-chain blocker.

## Mandatory Output Structure (3-Part Progressive Disclosure, Brevity & Charts)

Follow [references/decision_scorecard_template.md](references/decision_scorecard_template.md) strictly:
- **Brevity is key.** No walls of text, no SQL/tool narration, no Greek letters (`κ`, `τ`, `Δ`) or stats jargon in Parts 1–2, and never repeat Part 1 verbatim inside Part 2 or Part 3.
- **Charts policy:** **Do NOT render charts, plots, or visual widgets unless the user explicitly asks for a chart** (or a visual is strictly unavoidable).
- **Always split your response into exactly 3 parts** (leave a blank line right after `</summary>`):
  1. **Part 1 — Succinct Outcome (Always Visible):** Verdict headline + 3 crisp bullets (Expected profit & win odds, main watch-out, recommended next step).
  2. **Part 2 — `<details><summary><b>Go Deeper</b></summary>` (Collapsed by default):** Compact side-by-side comparison table, 1–2 concise market-fit bullets, plain-English safety/break-even & Bear/Base/Bull range, and supplier ask.
  3. **Part 3 — `<details><summary><b>Deep Dive & Appendix</b></summary>` (Collapsed by default):** P50 profit waterfall, 5-case causal sensitivity table, matched lookalike peers, matched-pair store trial cohort, `--llm-priors-json` audit, and schema capabilities.

## Guardrails

- **No Hallucinated Numbers:** Every revenue, ROS, halo, waterfall, and stress-test figure must trace directly to BigQuery and `scripts/npd_swap_simulator.py`.
- **Report Causal Limits Transparently:** Label observational basket halo as a correlational upper bound; always include Zero-Halo stress results.
- **Scale Boundary:** For 10+ candidates under category shelf constraints, hand off to `range-review-skill`.
