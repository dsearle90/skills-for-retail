# NPD Swap Buyer Scorecard Template (1-Page Plain-English First)

Always lead with a **simple, jargon-free buyer decision**. Never put Greek letters (`κ`, `τ`, `Δ`), statistical power jargon (`MDE at 80% power`), or raw econometrics on Page 1. Keep the technical numbers in the compact appendix at the bottom (only expanded if Finance or Data Science asks *"show me the math"*).

```markdown
## Recommendation: [GO — SWAP NATIONALLY | TEST IN SELECT STORES FIRST | NO-GO — KEEP CURRENT ITEM]

**Proposed Swap:** Delist **[Product A Name]** (`SKU_A`) → List **[Product B Name]** (`SKU_B`)

### The Bottom Line (30-Second Read)
- **Expected Profit Impact:** `+$X,XXX/yr` category profit (`+$X,XXX/yr` including supplier funding) — roughly a **X-in-10 chance** of growing profit, and still profitable even without counting extra items in the basket.
- **How Safe Is the Bet?** This swap stays profitable as long as no more than **~XX%** of the new product's sales just switch from our existing range, and at least **~XX%** of Product A's shoppers pick another item on our shelf instead of walking out.
- **Key Watch-Out / Commercial Insight:** 1 crisp sentence (e.g., *12-pack chilled cartons will expire in slower stores — ask the supplier for a 6-pack shipper or test in Metro/Hypermarket stores first*; or *strong overseas/local whitespace in functional sodas*).

---

### Side-by-Side Comparison

| | Current Item (Product A) | New Item (Product B) | Buyer Takeaway |
| :--- | :--- | :--- | :--- |
| **Shelf Price (Avg Realized)** | `$X.XX` | `$X.XX` (`$X.XX` after promos) | Price ladder fit |
| **Margin %** | `XX.X%` | `XX.X%` | `+X.X pts` |
| **Sales Pace (Units/Store/Wk)** | `X.XX` *(adjusted for stockouts)* | `X.XX` *(est. from close peers)* | Velocity lift / gap |
| **Shelf & Chiller Fit** | `XX cm` · Ambient/Chilled | `XX cm` · Ambient/Chilled | Fits / Blocker |
| **Carton Turn vs. Shelf Life** | `X wks` | `X wks` *(vs. `XX wks` shelf life)* | Clean / Shrink risk |
| **Supplier** | `<Supplier A>` | `<Supplier B>` | Negotiation leverage |

---

### What Could Go Wrong? (Plain-English Stress Check)
- **Downside Case (1-in-10 bad outcome):** `$X,XXX/yr` profit · **Expected:** `+$X,XXX/yr` · **Upside:** `+$X,XXX/yr`.
- **Without basket-halo upside:** `+$X,XXX/yr` *(holds positive / flips negative)*.
- **If switching from our own range is 15% higher than expected:** `+$X,XXX/yr` *(holds positive / flips negative)*.

---

### Recommended Next Step
- **Rollout:** National swap OR **8-week trial in `15` Metro/Hypermarket test stores** (compared against `15` lookalike control stores).
- **Week-8 Pass/Fail Bar:** Expand nationally if Product B sells at least **`X.XX` units/store/week** (and repeat buyers hold up).
- **Supplier Ask:** *(e.g., smaller 6-pack shipper, introductory promo funding, or clean stock run-down of Product A).*

---

<details>
<summary><b>Appendix: Behind the Numbers (For Finance & Data Science)</b></summary>

- **P50 Profit Waterfall:** Gross B (`+$...`) − Switching from Peers (`-$...`) − Walk-Away Loss A (`-$...`) ± Basket Halo (`$...`) = `+$...`
- **Market & Semantic Judgment Applied:** Summary of local/overseas trend proof, flavor/dietary whitespace, and any `--llm-priors-json` adjustments.
- **Matched Lookalike Peers:** Top 3–5 active SKUs with similarity score, ROS, and realized-to-list price ratio.
- **Matched-Pair Store Trial Cohort:** Sample Test vs. Control store pairs, pre-period balance gap (`X.X%`), and 8-week detectable lift (`X.X%`).
- **Schema Capabilities Detected:** Optional fields present or degraded cleanly.

</details>
```
