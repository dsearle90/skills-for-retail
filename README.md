<div align="center">

<img src="assets/hero-banner.svg" alt="Skills for Retail" width="100%" />

<br/><br/>

[![Download All 5 Skills (.zip)](https://img.shields.io/badge/Download_All_5_Skills-.zip-4285F4?style=for-the-badge&logo=google-drive&logoColor=white)](https://github.com/dsearle90/skills-for-retail/raw/main/downloads/all-retail-skills.zip)
[![BigQuery + TimesFM](https://img.shields.io/badge/BigQuery-AI.FORECAST_(TimesFM)-34A853?style=for-the-badge&logo=googlecloud&logoColor=white)](#sample-dataset-component-0)
[![Python 3 Stdlib](https://img.shields.io/badge/Python_3-No_Dependencies-FBBC05?style=for-the-badge&logo=python&logoColor=black)](#2-how-they-work)
[![Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-EA4335?style=for-the-badge&logo=apache&logoColor=white)](LICENSE)

<br/>

[What the skills are](#1-what-the-skills-are) · [How they work](#2-how-they-work) · [Get started](#3-get-started-no-terminal-needed) · [Prompt examples](#prompt-examples) · [Your own schema](#adapting-to-your-own-bigquery-schema) · [Observational limits & store trials](#what-observational-pos-cannot-prove--how-this-repo-handles-it)

</div>

---

I work with retail teams across APAC on AI and data platforms, after spending several years inside retail organizations myself.

One thing I keep noticing is the gap between how software engineers use AI and how retail knowledge workers (buyers, category managers, merchandisers) use it. Engineers moved from line-by-line autocomplete to delegating whole features and apps. Most buyers still use Gemini to summarize a supplier email or look up a policy document, and assume that is roughly the ceiling.

This repo is a practical experiment in raising that ceiling for one core retail workflow: **doing a category range review**. Everything here is open source (Apache-2.0) and meant to be treated as a working starting point. Every retailer's table names, store hierarchy, demographic clusters, promo calendar, and margin rules differ, so all four skills introspect BigQuery schemas dynamically and degrade gracefully when optional fields are absent.

---

## 1. What the skills are

<div align="center">
  <img src="assets/altitude-ladder.svg" alt="4-Altitude Composable Retail Skills Architecture" width="100%" />
</div>

<br/>

The repo contains **5 modular Gemini Agent skills** — four buyer/merchandising skills organized across "altitudes" of a range review, plus a dedicated **Retail Data Scientist** rapid ML workbench:

1. [**`retail-commercial-analytics`**](skills/retail-commercial-analytics/SKILL.md) *(Altitude 1: Sales, Within-SKU Promo Lift & Cluster Affinity)*
   Gives Gemini a schema-adaptive semantic layer over your retail tables in BigQuery. It discovers your schema via `INFORMATION_SCHEMA`, prevents common SQL traps (double-counting `transaction_total` across basket items, dividing Rate of Sale by chain stores instead of *ranged* stores, conflating `OOS` with `NR`/`D`), computes **within-SKU daily velocity promo lift** (controlling for fast-mover mix confounding), and surfaces **store-cluster demographic demand affinity indices**.

2. [**`retail-demand-forecasting`**](skills/retail-demand-forecasting/SKILL.md) *(Altitude 2: Grain-Aware, Baseline-Decomposed Forecasting & Multi-Origin Backtest)*
   Estimates per-category diminishing-returns promo-depth elasticity ($L_c(d) = 1 + \alpha_c \cdot d^{0.75}$ with Empirical-Bayes shrinkage), separate regular-price elasticity, and post-deep-promo pantry-loading troughs directly from historical POS; **de-promotes historical daily sales before calling BigQuery `AI.FORECAST` (TimesFM)** so historical promos are not double-counted; re-applies scheduled `commercial_plan` depths at `sku`, `cluster`, or `store` grain; scales P10/P90 bounds with autocorrelation-adjusted variance; values stockout risk at **planned selling price**; and ships a **multi-origin, velocity-stratified 5-model `--backtest`** reporting both WAPE and **asymmetric planning cost**.

3. [**`prospective-npd-analyser`**](skills/prospective-npd-analyser/SKILL.md) *(Altitude 3: Single Product Swap, Break-Even Frontier & Store A/B Trial Designer)*
   Tests a buyer's gut feel on a 1-for-1 swap ("should I replace Product A with Product B?") before committing shelf space. It combines local and overseas leading-indicator research, Product A historical OOS de-censoring, promo-parity analog realized pricing, deduplicated trip-mission stratified basket halo, correlated-factor Monte Carlo simulation (no artificial variance shrinkage), net-net vendor funding, an **exact Zero-Halo Break-Even Causal Frontier** ($\kappa_B^*, \tau_A^*, \text{ROS}^*$), and an automated **1-to-1 Matched-Pair Store A/B Trial Designer** for hypotheses that require live in-store testing.

4. [**`range-review-skill`**](skills/range-review-skill/SKILL.md) *(Altitude 4: Full 50-SKU Range Review — National or Store-Cluster + Robustness Envelope)*
   Composes the first three skills (including optional `--forecast-json` forward demand signals from Altitude 2) to evaluate an entire category alongside 50 candidate NPDs nationally or per store format/cluster (`--store-type "Metro Express"`, `--region-cluster "Regional"`). It solves Pareto-consistent **Sales-Max**, **Margin-Max**, and **Balanced Optimum** portfolios using spend-normalized dynamic Nested MNL saturation, perishable shrink penalties, and one-time delist clearance exposure, then stress-tests the recommendation across a **4-Regime Portfolio Robustness Envelope** to separate **`NO_REGRET_CORE`** actions from **`CLUSTER_TRIAL_CANDIDATE`** items.

5. [**`retail-data-scientist`**](skills/retail-data-scientist/SKILL.md) *(Data Scientist Track: Rapid Warehouse Topology Audit, Statistical Diagnostics & Supervised ML Workbench)*
   Built for retail data scientists who want to go from a one-line prompt (*"I'm trying to build a churn prediction model"*) to a rigorous, leak-safe supervised ML baseline in minutes. Autonomously discovers multi-dataset BigQuery topology, flags within-table and missing-domain data gaps, audits statistical nuances (automatic target-leakage quarantine, VIF multicollinearity, train-vs-val PSI drift, class imbalance, calibration ECE, and exact **Breusch-Pagan heteroscedasticity**), benchmarks & optimizes supervised models on strict out-of-time splits (`scikit-learn` / `LightGBM` / `XGBoost` with zero-dependency Python stdlib fallback + BigQuery ML SQL), delivers a succinct 3-part readout, and exports a standalone reproducible `.py` training script artifact.

---

## 2. How they work

A skill is a folder with a `SKILL.md` file, optional reference docs, and optional Python scripts. Gemini reads a short summary of each skill first, and only loads the full instructions or runs a script when a buyer question actually calls for it.

```mermaid
flowchart LR
    Q["Buyer question in plain English"] --> L1["1. Skill router<br/>(short YAML description)"]
    L1 --> L2["2. SKILL.md<br/>(workflow & guardrails)"]
    L2 --> L3A["3. references/<br/>(KPIs, choice math, templates)"]
    L2 --> L3B["3. scripts/<br/>(schema discovery, BQ SQL, solver)"]
    L3B --> BQ[("BigQuery<br/>articles · stores · ranging · sales<br/>+ commercial_plan (optional)")]
    BQ --> OUT["Grounded readout,<br/>robustness audit & trial plan"]

    style Q fill:#E8F0FE,stroke:#4285F4,stroke-width:2px,color:#0F172A
    style L1 fill:#E6F4EA,stroke:#34A853,stroke-width:2px,color:#0F172A
    style L2 fill:#FEF7E0,stroke:#FBBC05,stroke-width:2px,color:#0F172A
    style L3B fill:#FCE8E6,stroke:#EA4335,stroke-width:2px,color:#0F172A
    style OUT fill:#0F172A,stroke:#4285F4,stroke-width:2px,color:#FFFFFF
```

The core design choice is **Hybrid Neuro-Symbolic Merchandising — combining LLM semantic judgment with deterministic retail math, while keeping the final output dead-simple for buyers**:

- **What the LLM owns (semantic & unstructured retail judgment):** Just as modern recommendation systems blend language models with constrained rankers, Gemini handles what tabular POS columns cannot see—judging flavor/dietary appeal, catching gimmicks or duplicate flavors, spotting single-option dietary/entry-price anchors worth protecting, tailoring picks to local demographic clusters, and writing a **zero-jargon 1-page Buyer Action Plan** (Do Now / Test First / Supplier Talking Points).
- **What BigQuery & Python own (exact math & hard constraints):** Gemini passes its structured, auditable per-SKU judgments via `--llm-priors-json` into the zero-dependency Python solvers, which handle single-statement `DECLARE`-free BigQuery SQL, Empirical-Bayes elasticity decomposition, TimesFM forecasts, correlated Monte Carlo, variety-diversity caps, physical shelf constraints (`cm`, facings, cold chain), and an exact **Pure-Quant vs. Hybrid `$` reconciliation**—so every semantic override is transparent and auditable for Finance.
- **Built for both BigQuery MCP sandboxes and local CLIs:** Every script supports `--data-dir` offline mode (emitting exact `DECLARE`-free read-only SQL for BigQuery MCP tools like `execute_sql_readonly` and parsing flat JSON dicts, BigQuery REST `schema`/`rows`, JSONL, or CSV directly — no `bq` binary or custom shims required), while still running live via `bq` CLI or `google-cloud-bigquery` locally.
- **3-part progressive disclosure output:** Every skill leads with a brief plain-English verdict upfront, tucking concise reasoning into a collapsed **`Go Deeper`** toggle and full tables/stress tests into **`Deep Dive & Appendix`** (with no unsolicited charts unless asked).

<details>
<summary><b>A quick look at the retail data science inside the decision skills</b></summary>
<br/>

- **Empirical baseline-lift decomposition (`retail-demand-forecasting`):** Instead of hardcoding promo multipliers on top of raw promo-spiked history, `scripts/run_stockout_forecast.py` estimates per-category diminishing-returns promo-depth response ($L_c(d) = 1 + \alpha_c \cdot d^{0.75}$ with Empirical-Bayes shrinkage), regular-price elasticity, and post-deep-promo troughs directly from `sales`. Historical sales are de-promoted *before* `AI.FORECAST` runs, then re-multiplied by scheduled `commercial_plan` depths and evaluated over 4 rolling origins on WAPE and asymmetric planning cost.
- **Break-even causal frontiers & matched-pair trials (`prospective-npd-analyser`):** Following Kök & Fisher (2007), dropping Product A transfers demand to Product A's surviving segment peers while listing Product B cannibalizes its competitive peers. `scripts/npd_swap_simulator.py` applies promo-parity realized pricing from analogs, de-censors Product A's historical `oos_days_13w`, uses correlated factor shocks, computes the exact break-even $(\kappa_B^*, \tau_A^*, \text{ROS}^*)$ boundary under `Zero Halo`, and generates a balanced 1-to-1 matched-pair Test vs. Control store trial plan.
- **Integrated assortment + space optimization & robustness (`range-review-skill`):** Following Hübner & Schaal (2017), `scripts/range_optimizer.py` couples diminishing facing elasticity ($D_i(f_i) \propto f_i^{\beta_i}$) with spend-normalized dynamic Nested MNL segment saturation ($R_g = M_g U_g / (v_{0,g} + U_g)$ where $s_{0,g}$ adapts to segment depth), promo-controlled YoY trends (`L13W_nonpromo / L13W_LY_nonpromo`), ROS-normalized analog scoring, chilled perishable shrink penalties, and a 4-regime robustness envelope classifying `NO_REGRET_CORE` vs. `CLUSTER_TRIAL_CANDIDATE` actions.

</details>

---

## 3. Get started (no terminal needed)

### Direct 1-click downloads

If you are not using `git` or a command line, click to download the `.zip` files directly:

| Altitude | Skill | 1-Click Download |
| :---: | :--- | :--- |
| 🔵 **Alt 1** | **Retail Commercial Analytics** | [![Download](https://img.shields.io/badge/Download-.zip-4285F4?style=flat-square)](https://github.com/dsearle90/skills-for-retail/raw/main/downloads/retail-commercial-analytics.zip) |
| 🟢 **Alt 2** | **Retail Demand Forecasting (TimesFM)** | [![Download](https://img.shields.io/badge/Download-.zip-34A853?style=flat-square)](https://github.com/dsearle90/skills-for-retail/raw/main/downloads/retail-demand-forecasting.zip) |
| 🟡 **Alt 3** | **Prospective NPD Swap Analyser** | [![Download](https://img.shields.io/badge/Download-.zip-FBBC05?style=flat-square)](https://github.com/dsearle90/skills-for-retail/raw/main/downloads/prospective-npd-analyser.zip) |
| 🔴 **Alt 4** | **Complete Range Review Optimizer** | [![Download](https://img.shields.io/badge/Download-.zip-EA4335?style=flat-square)](https://github.com/dsearle90/skills-for-retail/raw/main/downloads/range-review-skill.zip) |
| 🟣 **DS** | **Retail Data Scientist (Rapid ML Workbench)** | [![Download](https://img.shields.io/badge/Download-.zip-9333EA?style=flat-square)](https://github.com/dsearle90/skills-for-retail/raw/main/downloads/retail-data-scientist.zip) |
| 📦 **All 5** | **Complete Retail Skills Bundle** *(unzip first)* | [![Download](https://img.shields.io/badge/Download_All-.zip-1E293B?style=flat-square)](https://github.com/dsearle90/skills-for-retail/raw/main/downloads/all-retail-skills.zip) |

### How to import into Gemini Agent

1. **Download** the individual skill `.zip` files above *(Gemini Agent requires one `SKILL.md` per `.zip` — if you download `all-retail-skills.zip`, unzip it first instead of uploading the combined archive directly)*.
2. Open **Gemini Agent** (or your Gemini Skills workspace) and select **Skills → Import / Upload Skill**.
3. Upload each individual skill `.zip` (one at a time).
4. Connect your **BigQuery** data source (either your own retail tables or the synthetic sandbox below) and ask buyer questions in plain English.

<details>
<summary><b>For developers & data engineers: CLI / git / Google ADK setup</b></summary>
<br/>

**Clone and symlink for local Gemini CLI / Antigravity workspaces:**
```bash
git clone https://github.com/dsearle90/skills-for-retail.git
cd skills-for-retail

mkdir -p ~/.gemini/config/skills
for skill in retail-commercial-analytics retail-demand-forecasting prospective-npd-analyser range-review-skill retail-data-scientist; do
  ln -sfn "$(pwd)/skills/$skill" ~/.gemini/config/skills/$skill
done

export BQ_PROJECT_ID="your-gcp-project-id"
export BQ_DATASET="retail_range_review"
export BQ_LOCATION="us-central1"
```

**Load in Python with Google ADK (`SkillToolset` + code executor):**
```python
from pathlib import Path
from google.adk.agents import LlmAgent
from google.adk.code_executors.unsafe_local_code_executor import UnsafeLocalCodeExecutor
from google.adk.skills import load_skill_from_dir
from google.adk.tools.skill_toolset import SkillToolset

skills_dir = Path("skills")
retail_skills = [
    load_skill_from_dir(skills_dir / name)
    for name in [
        "retail-commercial-analytics",
        "retail-demand-forecasting",
        "prospective-npd-analyser",
        "range-review-skill",
        "retail-data-scientist",
    ]
]

buyer_agent = LlmAgent(
    name="retail_buyer_agent",
    model="gemini-2.5-pro",
    instruction="Assist retail buyers and category managers with grounded commercial analysis.",
    tools=[
        SkillToolset(
            skills=retail_skills,
            code_executor=UnsafeLocalCodeExecutor(),  # required to execute scripts/*.py
        )
        # Optionally also attach BigQueryToolset for ad-hoc Altitude 1 SQL
    ],
)
```

</details>

---

## Prompt examples

Click any altitude to see a sample buyer prompt and actual verified output from the synthetic dataset.

<details>
<summary>🔵 <b>Altitude 1 — Within-SKU promo lift & store-cluster demographic affinity</b></summary>
<br/>

> *"Audit Beverages promotional velocity lift controlling for SKU mix, check store-cluster demand affinity across Metro, Suburban, and Regional formats, and list our lowest space-productivity SKUs in Functional & Energy Drinks."*

Verified BigQuery outputs:
- **Within-SKU daily velocity lift (Beverages):** `NONE 1.00×` (`39.0%` GM) → `TPR_15 1.19×` (`28.7%` GM) → `FEATURE_25 1.43×` (`19.2%` GM) → `HALF_PRICE 1.72×` (`-22.6%` invoice GM before vendor scan-down funding).
- **Store-cluster demand affinity (`100 = chain average`):** `Metro Express` indexes at **`142.1`** on Better-For-You Snacks (`5.9%` PL) and **`134.9`** on Functional & Energy Drinks, whereas `Regional Supermarket` indexes at **`75.1`** on Better-For-You Snacks (`9.1%` PL) and **`114.3`** on Pasta, Rice & Grains (`11.9%` PL).

</details>

<details>
<summary>🟢 <b>Altitude 2 — De-promoted TimesFM forecast & 4-origin 5-model backtest</b></summary>
<br/>

> *"Run a 14-day cluster-grain demand forecast using baseline-decomposed BigQuery TimesFM overlaid with our upcoming `commercial_plan`, and benchmark 5 models across 4 rolling origins stratified by fast vs. mid/slow movers."*

Live buyer-ready output from `scripts/run_stockout_forecast.py --grain cluster --horizon 14 --top-skus 6` *(pass `--detailed` or `--format json` for P10–P90 intervals and elasticity diagnostics)*:

| Product | Area | On Hand | Forecasted Demand | Days Left | Order Now | Action |
| :--- | :--- | ---: | ---: | :---: | ---: | :--- |
| Byron Botanics Prebiotic Soda Blood Orange 330ml (`SKU100002`) | Suburban | 45 | **119** | 5.3d | Covered by PO | Expedite — runs out before 6d delivery (promo) |
| Apex Hydration Electrolyte Watermelon 500ml (`SKU100041`) | Metro | 36 | **95** | 5.3d | Covered by PO | Expedite — runs out before 6d delivery (promo) |
| Byron Wholefoods Chickpea Puffs Lime & Chilli 150g (`SKU100641`) | Suburban | 55 | **137** | 5.6d | Covered by PO | Monitor — incoming PO covers gap (promo) |

Live **4-Origin × 14-Day Velocity-Stratified Cluster Backtest** (`--grain cluster --horizon 14 --origins 4 --top-skus 16 --backtest`):

| Model | Daily WAPE | Horizon WAPE | Fast-Mover WAPE | Mid/Slow WAPE | Planning Cost ($) | Origin Wins |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| **Seasonal Naive (4-wk weekday avg)** | 57.12% | **19.69%** | **19.00%** | 95.52% | $2,152.69 | 0/4 |
| **TimesFM Univariate (raw `AI.FORECAST`)** | 51.71% | 22.87% | 22.18% | 99.16% | $3,661.93 | 0/4 |
| **De-Promoted TimesFM + Empirical Plan** | **51.52%** | 22.40% | 21.71% | 98.93% | $3,381.74 | 0/4 |
| **Plan-Aware Tabular (Dow × Trend × Plan)** | 59.47% | 26.72% | 26.04% | 102.04% | **$1,858.94** | **4/4** |
| **Equal-Weight Ensemble (TimesFM+Plan & Tabular)** | 53.53% | 21.25% | 20.64% | **88.44%** | $2,235.67 | 0/4 |

*De-promoting before `AI.FORECAST` beats raw TimesFM on every metric; the Ensemble delivers the lowest Mid/Slow-mover error (`88.44%`); and symmetric WAPE vs. asymmetric Planning Cost select different winners—demonstrating why benchmarking multiple model families against business cost matters.*

</details>

<details>
<summary>🟡 <b>Altitude 3 — Product A vs. B swap, break-even frontier & matched-pair store trial</b></summary>
<br/>

> *"Should I delist `SKU100118` and replace it with candidate NPD `NPD900001`? Factor in promo-parity pricing, OOS de-censoring, break-even cannibalization/transferability thresholds, perishable shelf life, and design a matched-pair store trial."*

Live hybrid output from `scripts/npd_swap_simulator.py --sku-a SKU100118 --sku-b NPD900001 --llm-priors-json priors.json`:
- **Buyer Plain-English Verdict:** *Test in Select Stores First — 8-in-10 chance of growing category profit (`+$1,137/yr`, or `+$1,426/yr` including supplier funding), and still profitable without counting extra basket items as long as no more than ~79% of sales switch from our existing range and at least ~18% of Product A's shoppers buy another item on our shelf.*
- **Operational Watch-Out:** *12-pack chilled cartons will expire in average stores — ask Southern Cross Beverages for a 6-pack shipper or run an 8-week trial in 15 Metro/Hypermarket stores (paired 1-to-1 against 15 lookalike control stores, `0.39%` pre-period balance gap) and expand nationally if sales pace clears `0.16` units/store/week.*

</details>

<details>
<summary>🔴 <b>Altitude 4 — 50-candidate range review (coupled with Altitude 2 + 4-regime robustness)</b></summary>
<br/>

> *"Run a complete range review across Functional & Energy Drinks and Better-For-You Snacks with all 50 candidate NPDs, ingesting Altitude 2 forward demand signals and stress-testing the portfolio across 4 structural uncertainty regimes."*

Live Pareto-verified hybrid output from `scripts/range_optimizer.py --max-new-listings 15 --forecast-json alt2_fcst.json --llm-priors-json priors.json`:

| Scenario | Net Sales Δ | Net GM Δ | Realized GM% | Est. Shrink | Constraints Held |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **Baseline** | — | — | `34.53%` | `$40,301` | `240` SKUs · `440` facings · `5,163.8 cm` · `220` cold · `10.0%` PL |
| **Sales-Max** | **`+$63,359 (+4.16%)`** | `+$35,181 (+6.68%)` | `35.37%` | `$38,928` | `238` SKUs · `440` facings · `5,002.4 cm` · `220` cold · `10.5%` PL |
| **Balanced (Rec.)** | **`+$59,619 (+3.91%)`** | **`+$41,009 (+7.79%)`** | **`35.82%`** | **`$37,390`** | `234` SKUs · `440` facings · `4,890.8 cm` · `220` cold · `10.7%` PL |
| **Margin-Max** | `+$51,016 (+3.35%)` | **`+$42,569 (+8.09%)`** | `36.11%` | `$36,314` | `223` SKUs · `440` facings · `4,921.8 cm` · `220` cold · `11.2%` PL |

- **Buyer 1-Page Action Plan:** *List 15 high-confidence new products, delist 19 consistent slow movers, adjust facings on 84 existing items, and phase delists via 6–8 weeks of natural sell-through (avoiding ~$83k in immediate clearance markdowns).*
- **Hybrid LLM Merchant Audit (`llm_judgment_impact`):** Excluding polarizing niche flavors and capping flavor duplication reconciles transparently against the pure-quantitative baseline (`+$41,009` Hybrid vs. `+$40,676` Quant-Only).
- **Store-Cluster Execution (`--store-type "Metro Express"`):** Solves natively at small-format grain (`+$4,551 / +3.28%` Net Sales, `+$3,458 / +7.42%` Net GM, positive across all 4 stress regimes).

</details>

<details>
<summary>🟣 <b>Retail Data Scientist — Rapid topology audit, leakage/statistical checks & supervised ML benchmark</b></summary>
<br/>

> *"I'm trying to build a churn prediction model."*

Automated end-to-end execution via `scripts/retail_ml_evaluator.py`:
- **Topology & Missing-Table Audit:** Maps all project datasets into retail domains (`transactions_pos`, `customers_loyalty`, `subscriptions`, `promotions_marketing`, `service_voice_of_customer`) and flags missing high-lift domains (e.g., `digital_clickstream`, `external_macro_competitor`).
- **Leakage & Statistical Diagnostics:** Auto-quarantines snapshot/post-outcome leakage columns (`lifetime_spend_aud`, `account_status`, `cancel_requested_date`), audits multicollinearity (`VIF > 10`), train-vs-val drift (`PSI`), class imbalance / calibration (`ECE`), and **Breusch-Pagan heteroscedasticity** for regression tasks.
- **Supervised Benchmark + Python Script Artifact:** Enforces chronological out-of-time splitting, tunes & compares Naive Baseline, Regularized Linear (+ `log1p`), and Gradient Boosted Trees / LightGBM / XGBoost (with zero-dependency Python stdlib fallback + BigQuery ML SQL), delivers a succinct 3-part readout, and exports a standalone reproducible `train_churn_model.py` script.

</details>

---

## Adapting to your own BigQuery schema

Not every retailer names tables `articles` or `sales`, or stores `commercial_plan`, `oos_days_13w`, `shelf_life_days`, or `vendor_funding_pct`. All four skills handle schema differences in two ways:

1. **Runtime `INFORMATION_SCHEMA` auto-discovery & graceful degradation:** Every Python script inspects `{project}.{dataset}.INFORMATION_SCHEMA.COLUMNS` before building SQL. Optional tables (`commercial_plan`) and optional columns (`regular_price`, `promo_type`, `oos_days_13w`, `shelf_life_days`, `vendor_funding_pct`, `loyalty_member_id`, `basket_key`) are used automatically when present and skipped cleanly with explicit `schema_capabilities` metadata when absent.
2. **Custom table/column remapping via `--schema-map`:** Copy [data/schema_map.example.json](data/schema_map.example.json), map only the table or column names that differ in your warehouse, and pass `--schema-map my_retailer.json` to any script (or expose thin BigQuery views matching [schema_and_kpis.md](skills/retail-commercial-analytics/references/schema_and_kpis.md)).

---

## Sample dataset (Component 0)

If you want to test everything without touching live POS data, `data/` includes a zero-dependency Python generator and BigQuery loader for a 5-table synthetic Australian grocery dataset (`6,050` articles including `50` candidate NPDs, `100` stores across `Metro` / `Suburban` / `Regional` demographic clusters, `600,000` capacity-valid stock/ranging rows with coupled `oos_days_13w` censoring, `1.15M+` POS rows across `18` months with symmetric regular-price elasticity and diminishing-returns additive promo lift, and `504,000` 28-day future `commercial_plan` rows).

```bash
gcloud auth login --update-adc
export BQ_PROJECT_ID="your-gcp-project-id"
export BQ_DATASET="retail_range_review"
export BQ_LOCATION="us-central1"   # or australia-southeast1 / US

bash data/load_to_bigquery.sh
```

Full table schemas are in [data/README.md](data/README.md).

---

## What observational POS cannot prove (and how this repo handles it)

This repo is a practical working framework, not a substitute for live merchandising experimentation. Some retail quantities **cannot be causally identified from historical POS data alone** without randomized store A/B or switchback tests—so rather than pretending observational models produce causal certainty, the skills use four practical safeguards:

| Unidentifiable From Observational POS Alone | Practical Safeguard Built Into This Repo |
| :--- | :--- |
| **Causal basket halo** *(co-purchase reflects trip mission and shopper wealth, not just item pull)* | Deduplicated non-promo stratification (`store_type × day_type × basket_size_tier`) labelled strictly as an upper bound; every approval must remain margin-positive under **`Zero Halo`**. |
| **Exact cannibalization ($\kappa_B$) & delist transferability ($\tau_A$)** *(unobserved until an item is actually added or removed)* | Attribute-density priors paired with an **exact Break-Even Causal Frontier** ($\kappa_B^*, \tau_A^*, \text{ROS}^*$) so buyers see how wrong priors would have to be before a decision flips. |
| **True facing elasticity ($\beta$) & unseen promo depths** *(facings suffer reverse causality; deep unseen cuts extrapolate outside support)* | Empirical-Bayes hierarchical shrinkage over continuous `promo_depth_pct` ($L_c(d)=1+\alpha_c d^{0.75}$) in Altitude 2, and a **4-Regime Portfolio Robustness Envelope** in Altitude 4 tagging **`NO_REGRET_CORE`** actions that win under *every* structural assumption. |
| **Local store-cluster & demographic adoption** *(national averages mask Metro vs. Suburban vs. Regional demand)* | Native cluster-grain forecasting & optimization (`--store-type`, `--region-cluster`) plus an automated **1-to-1 Matched-Pair Store A/B Trial Designer** (`npd_swap_simulator.py`) that pairs Test and Control stores within format × region strata with pre-period balance and 8-week power/MDE estimates. |

Additional practical scope boundaries:
- **2P static equilibrium in Altitudes 3–4 (Product + Placement):** Assortment and facings are optimized holding price architecture and promo depth at analog/historical run-rates over a steady-state annual period (while reporting one-time delist SOH clearance exposure separately).
- **Production ML benchmarking:** Altitude 2's `--backtest` includes TimesFM, Seasonal Naive, a Plan-Aware Tabular baseline, and an Equal-Weight Ensemble; on high-frequency promotional grocery categories, teams with existing gradient-boosted tree pipelines (LightGBM / BigQuery ML `BOOSTED_TREE_REGRESSOR`) should add them to the same rolling-origin benchmark.

---

## Repo layout

```text
skills-for-retail/
├── downloads/                         # 1-click .zip downloads (built cleanly via scripts/package_zips.sh)
├── scripts/                           # Deterministic skill .zip packaging helper
├── assets/                            # Hero banner & 4-altitude architecture SVGs
├── skills/
│   ├── retail-commercial-analytics/   # Altitude 1: Schema discovery, KPIs, within-SKU promo lift & cluster affinity
│   ├── retail-demand-forecasting/     # Altitude 2: Baseline-decomposed TimesFM & 4-origin 5-model backtest
│   ├── prospective-npd-analyser/      # Altitude 3: NPD swap, break-even frontier & matched-pair store trial designer
│   ├── range-review-skill/            # Altitude 4: 50-SKU national/cluster optimizer & 4-regime robustness envelope
│   └── retail-data-scientist/         # Data Scientist Track: Topology audit, statistical nuances, supervised ML benchmark & .py export
└── data/                              # Component 0: 5-table synthetic BigQuery sandbox & schema_map example
```
