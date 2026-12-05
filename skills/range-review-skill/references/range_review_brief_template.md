# Buyer Range Review Action Plan Template (1-Page Plain-English First)

Always lead with a **simple, scannable 1-page buyer decision** organized into three clear buckets (**Do Now**, **Test First**, **Supplier Talking Points**). Keep Greek letters (`β`, `τ`), choice-model parameters (`v0`), and code enum strings (`NO_REGRET_CORE`, `CLUSTER_TRIAL_CANDIDATE`) out of Page 1—put full space-audit and stress-test details into the collapsible Technical Appendix at the bottom.

```markdown
# Range Review Action Plan: [Category / Subcategory Scope]

**Scope:** `[National | Metro Express | Regional | Hypermarket]` · **Reviewed:** `N` Current Items + `M` New Candidates

---

## 1. The Bottom Line (30-Second Summary)
- **Expected Annual Impact:** **`+$XX,XXX/yr` category profit (`+X.X%`)** and **`+$XX,XXX/yr` sales (`+X.X%`)** — using **zero extra shelf width** and **zero extra chiller space**.
- **Confidence Check:** Stays profitable across all 4 stress tests (including zero basket halo, higher switching, weaker facing lift, and slower new-product velocity).
- **One Operational Watch-Out:** Phase the `X` delists via natural stock sell-down over 6–8 weeks so you don't burn `~$XXXk` on immediate clearance markdowns.

---

## 2. Your 3 Simple Action Buckets

### ✅ Bucket 1: Do Now (High Confidence — Wins Under Every Stress Test)
- **Add these `X` new products** (top picks below):
| Product | Segment | Price | Margin % | Facings | Est. Annual Profit | Why It Earns Space |
| :--- | :--- | ---: | ---: | :---: | ---: | :--- |

- **Remove these `Y` consistent slow movers** (let stock run down naturally before relay):
| Product | Segment | Weekly Profit / cm | Freed Facings | On-Hand Stock | Why Safe to Remove |
| :--- | :--- | ---: | :---: | ---: | :--- |

- **Give more facings to these `Z` high-demand heroes** (to stop recurring shelf stockouts):
| Product | Current → New Facings | Why Expand |
| :--- | :---: | :--- |

### 🧪 Bucket 2: Test in Select Stores First (Format-Sensitive or Perishable)
- List borderline candidates or chilled 12-pack items that work in **Metro / Hypermarkets** but risk spoilage in smaller stores.
- Recommend an **8-week matched-pair store trial** (or ask the supplier for a 6-pack shipper) before rolling out nationally.

### 🤝 Bucket 3: Supplier Talking Points (Next 2 Weeks)
- **Suppliers losing items/facings:** Share low profit-per-cm and high promo reliance to negotiate lower cost, scan-down funding, or a clean stock run-down.
- **Winning new-product suppliers:** Trade awarded shelf space for smaller chilled shippers (where flagged), launch promo support, and a 12-week sales-pace review gate.

---

<details>
<summary><b>Technical Appendix: Scenarios, Space Audit, Stress Tests & Merchant Overrides (For Finance / Data Science)</b></summary>

### Scenario Trade-Off (Same Physical Shelf)
| Strategy | Net Sales Δ | Net Profit Δ | Realized GM% | SKUs | Facings | Width (cm) | Chilled Facings | Private Label % |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Current Baseline** | — | — | XX.X% | N | F | W | C | XX.X% |
| **Sales-Max** | +$... (+X%) | +$... (+X%) | XX.X% | <=N | <=F | <=W | <=C | >=Base |
| **Balanced (Rec.)** | **+$... (+X%)** | **+$... (+X%)** | **XX.X%** | <=N | <=F | <=W | <=C | >=Base |
| **Margin-Max** | +$... (+X%) | +$... (+X%) | XX.X% | <=N | <=F | <=W | <=C | >=Base |

### Stress-Test Envelope (Balanced Portfolio)
| Stress Case | Net Sales Δ | Net Profit Δ | Still Profitable? |
| :--- | ---: | ---: | :---: |
| Without basket-halo upside | $... | $... | Yes |
| Higher switching / cannibalization | $... | $... | Yes |
| Lower facing lift (`β = 0.10`) | $... | $... | Yes |
| Slower new-product launch (`0.95×` peers) | $... | $... | Yes |

### Semantic / Merchant Judgment Audit (`--llm-priors-json`, if applied)
- **Rejected candidates / Protected dietary or KVI anchors / Variety diversity caps** and exact `$` impact vs. pure-quantitative baseline.

</details>
```
