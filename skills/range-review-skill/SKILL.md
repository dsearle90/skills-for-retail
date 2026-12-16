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
  version: "1.3.0"
---

# Retail Range Review & Assortment Optimization (Altitude 4)

This skill executes a **complete category range review** evaluating all active incumbents alongside 10–50+ candidate NPDs at national or store-cluster grain (`--store-type`, `--region-cluster`), solving Pareto-consistent **Sales-Max**, **Margin-Max**, and **Balanced Optimum** portfolios plus a **4-Regime Robustness Envelope** under hard SKU, facing, linear-cm, cold-chain, and Private Label constraints.

## Bundled Resources

| Resource | Purpose |
| :--- | :--- |
| [Assortment Optimization Science](references/assortment_optimization_science.md) | Mathematical specification: integrated SKU + facing optimization, space elasticity, spend-normalized dynamic Nested MNL, promo-controlled YoY trend, OOS de-censoring, shrink penalty, and 4-regime robustness |
| [Range Review Template](references/range_review_brief_template.md) | Mandatory 3-part progressive disclosure template (Visible verdict → `Go Deeper` → `Deep Dive & Appendix`) |
| [range_optimizer.py](scripts/range_optimizer.py) | Schema-adaptive solver supporting **BigQuery MCP/connector `--data-dir` mode** (zero `bq` CLI needed), `bq` CLI, or `google-cloud-bigquery` SDK |

## BigQuery Execution Mode (Check First — Zero Shims, Zero `DECLARE`)

- **Never write a custom `bq` CLI shim, wrap `remote_cli`, or use `DECLARE` statements.**
- **In BigQuery MCP / Gemini Enterprise sandboxes** (where BigQuery runs via `execute_sql_readonly` and `bq` CLI isn't installed or authenticated), pass `--data-dir`:
  1. Run `python3 scripts/range_optimizer.py --project <PROJECT> --dataset <DATASET> --subcategories "<SUBCATS>" --max-new-listings 15 --data-dir /tmp/range_review_data`.
  2. When the script outputs `{"status": "NEED_DATA", ...}`, execute each emitted single-statement SQL query directly via `execute_sql_readonly` (in parallel) and save each raw output (flat JSON dicts, BigQuery REST `schema`/`rows`, JSONL, or CSV) to its `save_result_to` path.
  3. Re-run the exact same command: Stage 1 discovery (`schema`, `date_bounds`) → Stage 2 extract (`scope_data`) → Stage 3 deterministic Pareto & 4-regime optimization in ~2–5s.
- **In local CLI/ADK environments** with authenticated `bq` CLI or `google-cloud-bigquery`, omit `--data-dir` to run directly (if neither is authenticated, the script automatically emits `NEED_DATA` without crashing).

## End-to-End Range Review Workflow

1. **Scope & Baseline:** Confirm target `--category` / `--subcategories` and optional `--store-type` / `--region-cluster`. Optionally feed Altitude 2 forward demand (`--forecast-json`) to guide hero facing expansion.
2. **Hybrid Semantic Merchant Review (`--llm-priors-json`):** Combine brief local + overseas market research with a semantic scan of candidate titles and slow incumbents to write `/tmp/llm_priors.json` (`commercial_fit_mult`, `variety_tag`, `reject_candidate`, `protect_from_delist`, `rationale`) so the solver enforces flavour diversity (`--max-per-variety 3`) and produces an exact **Pure-Quant vs. Hybrid** reconciliation.
3. **Deterministic Constrained Optimization (`scripts/range_optimizer.py`):**
   - **ALWAYS run `scripts/range_optimizer.py`** — never optimize 10–50+ SKUs or verify shelf-width conservation manually in prose.
   - Enforces hard constraints by default: `total_skus <= baseline`, `total_facings <= baseline`, `total_linear_cm <= baseline`, `cold_chain_facings <= baseline`, `segment coverage >= 1`, `PL share >= baseline`.
   - Runs 3 Pareto scenarios + 4-Regime Robustness Envelope (`Zero Halo`, `Higher Cannibalization`, `Low Space Elasticity β=0.10`, `Conservative NPD Momentum 0.95x`), separating **`NO_REGRET_CORE`** actions from **`CLUSTER_TRIAL_CANDIDATE`** items.

## Mandatory Output Structure (3-Part Progressive Disclosure, Brevity & Charts)

Follow [references/range_review_brief_template.md](references/range_review_brief_template.md) strictly:
- **Brevity is key.** No walls of text, no SQL/tool narration, no Greek letters (`β`, `τ`), choice-model parameters (`v0`), or raw enum codes in Parts 1–2, and never repeat Part 1 verbatim inside Part 2 or Part 3.
- **Charts policy:** **Do NOT render charts, plots, or visual widgets unless the user explicitly asks for a chart** (or a visual is strictly unavoidable).
- **Always split your response into exactly 3 parts** (leave a blank line right after `</summary>`):
  1. **Part 1 — Succinct Outcome (Always Visible):** 4 crisp bullets — Net Profit Δ & Net Sales Δ (with zero extra shelf/chiller space confirmation), 4-regime confidence status, headline action counts (Add X / Delist Y / Reallocate Z), and clearance sell-down watch-out.
  2. **Part 2 — `<details><summary><b>Go Deeper</b></summary>` (Collapsed by default):** Concise 3 buyer buckets — **Do Now** (top 5 additions, top 5 removals, top 5 facing changes), **Test First** (2–3 bullets on format/perishable trials), and **Supplier Priorities** (2–3 concise bullets).
  3. **Part 3 — `<details><summary><b>Deep Dive & Appendix</b></summary>` (Collapsed by default):** 3-Scenario Pareto & Physical Space Conservation Audit table, 4-Regime Stress-Test Envelope table, full SKU action lists, supplier negotiation brief, Pure-Quant vs. Hybrid LLM audit, and detected schema capabilities.

## Strict Guardrails

1. **Hard Space Conservation Proof:** Always include the Physical Space Audit table in Part 3 proving SKU, facing, linear-cm, cold-chain, and Private Label constraints hold.
2. **Net-of-Cannibalization & Honest Scope:** Report net incremental Sales & GM (holding prices/promos at historical/planned run-rates) and state which optional schema fields were detected or degraded.
3. **Deterministic Grounding:** Every SKU action, facing count, shelf width, and `$` uplift must trace directly to BigQuery and `scripts/range_optimizer.py`.
