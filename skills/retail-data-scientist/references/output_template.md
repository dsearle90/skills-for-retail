# Mandatory 3-Part Output Template (Brevity & Progressive Disclosure)

Follow this exact 3-part structure on every run.
- **Brevity is key:** No walls of text, no tool/SQL narration, no redundant restatements across Parts 1–3.
- **Charts policy:** **Do NOT render charts, plots, or visual widgets unless the user explicitly asks for a chart** (or a visual is strictly unavoidable).
- **Formatting rule:** Always leave a blank line immediately after `</summary>` so Markdown tables and lists render cleanly.
- **Artifact rule:** Always export and link/name the standalone reproducible Python training script (e.g., `train_<archetype>_model.py`).

---

## Part 1 — Always Visible (Target: ≤12 lines + 1 Compact Table)

### Verdict: `<READY FOR PILOT | VIABLE WITH CAVEATS | BLOCKED / NEEDS DATA>` — `<Best Model>` hits `<Primary Metric>` (`<Lift vs Baseline>`)

- **Framing & Split:** `<Target definition>` over `<N>` entities (`<n_train>` train / `<n_val>` out-of-time holdout via `<time_col>`).
- **Top Signal Drivers:** `<Feature 1>`, `<Feature 2>`, `<Feature 3>` (holdout permutation importance).
- **#1 Data Risk & #1 Missing Data Gap:** `<e.g., Quarantined 2 snapshot leakage cols; missing app clickstream (2–4w leading indicator)>`.
- **Python Artifact:** `[train_<archetype>_model.py](<path>)` *(standalone scikit-learn pipeline + BigQuery SQL, ready for Vertex AI / Colab)*.

| Model | Primary Metric (Holdout) | Secondary Metric | Lift / $R^2$ | Overfit Gap |
| :--- | :---: | :---: | :---: | :---: |
| Naive Baseline | `...` | `...` | `...` | `0.000` |
| Regularized Linear (tuned) | `...` | `...` | `...` | `...` |
| **Winning Model (tuned)** | **`...`** | **`...`** | **`...`** | **`...`** |

---

## Part 2 — Collapsed by Default (`Go Deeper` — Target: 12–18 lines)

<details>
<summary><b>Go Deeper</b></summary>

- **Data Landscape & Topology:** `<N>` tables scanned across `<datasets>`; model built at `<entity>` grain joining `<tables used>` (loyalty/join coverage: `<X%>`).
- **Data Gaps (Within-Table & Missing Domains):**
  - *Within-table:* `<Columns with >20% nulls, zero-inflation, or date truncation>`.
  - *Missing tables for next-stage lift:* `<Top 2–3 missing retail domains & why they add lift>`.
- **Statistical & Bias Nuances:**
  - *Leakage quarantined:* `<Exact columns auto-excluded & snapshot warnings>`.
  - *Distributional & error structure:* `<Class imbalance / target skew, Breusch-Pagan homoscedasticity p-value & Q4/Q1 variance ratio OR Calibration ECE/Brier, high-VIF pairs, PSI covariate shift>`.
  - *Retail biases:* `<Anonymous POS non-scan bias, OOS censoring, tenure/right-censoring, treatment confounding>`.
- **Modelling Rationale & Next Step:** `<Why the winner outperformed linear/baseline, whether log1p/class weights helped, and the single highest-ROI next iteration>`.

</details>

---

## Part 3 — Collapsed by Default (`Deep Dive & Appendix`)

<details>
<summary><b>Deep Dive & Appendix</b></summary>

- **Feature Quality & Diagnostics Table:** Top features with `% null`, `% zero`, skewness, VIF, train-vs-val PSI, univariate signal, and flags.
- **Model Calibration / Decile Lift (Classification) or Residual Diagnostics (Regression):** Decile capture table or Breusch-Pagan LM statistic, variance ratio, and residual skew.
- **Tuned Hyperparameters & Backend:** Winning params, execution backend (`sklearn_native` vs `python_stdlib_fallback`), and available ML stack.
- **BigQuery Feature-Extraction SQL** *(and ready-to-run BigQuery ML `CREATE OR REPLACE MODEL` SQL if scaling beyond local memory)*.

</details>
