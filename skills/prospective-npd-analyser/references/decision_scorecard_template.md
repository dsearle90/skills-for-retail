# NPD Swap Buyer Scorecard Template (3-Part Progressive Disclosure)

**Brevity & Chart Rules:**
- **Brevity is key.** Never write walls of text, tool/SQL narration, or repeat Part 1 inside Part 2 or Part 3.
- **No unsolicited charts.** Do not render plots, charts, or visual widgets unless the user explicitly asks for one.
- **Always split into exactly 3 parts:** (1) Visible ultra-succinct outcome, (2) Collapsed **`Go Deeper`** (concise reasoning), (3) Collapsed **`Deep Dive & Appendix`** (full report). Leave a blank line immediately after `</summary>` so Markdown tables/lists render cleanly.

```markdown
## [GO — SWAP NATIONALLY | TEST IN SELECT STORES FIRST | NO-GO — KEEP CURRENT ITEM]

**Swap:** Delist **[Product A]** (`SKU_A`) → List **[Product B]** (`SKU_B`)

- **Profit Impact:** **`+$X,XXX/yr`** category profit (`+$X,XXX/yr` with supplier funding) · **X-in-10** win odds · stays positive without basket halo.
- **Watch-Out:** 1 crisp sentence (e.g., *chilled carton turn exceeds shelf life in slower stores — request a smaller shipper or test in Metro/Hypermarket first*).
- **Next Step:** 1 crisp action (e.g., *Run an 8-week trial in 15 Metro/Hypermarket stores; roll out nationally if pace ≥ `X.XX` units/store/wk*).

<details>
<summary><b>Go Deeper</b></summary>

### Side-by-Side Comparison
| | Current Item (A) | New Item (B) | Takeaway |
| :--- | :--- | :--- | :--- |
| **Price (Realized)** | `$X.XX` | `$X.XX` (`$X.XX` avg) | Price ladder fit |
| **Margin %** | `XX.X%` | `XX.X%` | `+X.X pts` |
| **Sales Pace (u/st/wk)** | `X.XX` *(OOS-adj.)* | `X.XX` *(peer est.)* | Velocity lift/gap |
| **Shelf & Chiller** | `XX cm` · Ambient/Chilled | `XX cm` · Ambient/Chilled | Fits / Blocker |
| **Carton Turn vs. Life** | `X wks` | `X wks` *(life `XX wks`)* | Clean / Shrink risk |

### Key Drivers & Risk Check
- **Market Fit:** 1–2 concise bullets on local whitespace and overseas proof.
- **Safety Margin:** Profitable even with zero basket halo as long as switching from peers stays ≤ **~XX%** and at least **~XX%** of Product A buyers switch within our shelf.
- **Range of Outcomes:** Downside `$X,XXX/yr` · Expected `+$X,XXX/yr` · Upside `+$X,XXX/yr`.
- **Supplier Ask:** *(e.g., smaller shipper, launch promo funding, or clean sell-down of Product A).*

</details>

<details>
<summary><b>Deep Dive & Appendix</b></summary>

### P50 Profit Waterfall & Stress Tests
- **Waterfall:** Gross B (`+$...`) − Peer Switching (`-$...`) − Walk-Away A (`-$...`) ± Basket Halo (`$...`) = **`+$...`**
- **Causal Stress Grid:** Compact table covering Base, Zero Halo, +15% Cannibalization, Lower Transferability, and Bear Velocity.

### Lookalike Peers & Market Sources
- Top 3–5 matched active SKUs (`sku_name`, similarity, ROS, realized-to-list price ratio) and cited local/overseas trend sources.

### Matched-Pair Store Trial Cohort & Audit
- Test vs. Control store pairs (sample), pre-period balance gap (`X.X%`), 8-week detectable lift (`X.X%`).
- `--llm-priors-json` merchant adjustments applied and `schema_capabilities` detected.

</details>
```
