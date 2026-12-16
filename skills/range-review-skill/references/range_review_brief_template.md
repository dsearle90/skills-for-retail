# Buyer Range Review Template (3-Part Progressive Disclosure)

**Brevity & Chart Rules:**
- **Brevity is key.** Never write walls of text, tool/SQL narration, or repeat Part 1 inside Part 2 or Part 3.
- **No unsolicited charts.** Do not render plots, charts, or visual widgets unless the user explicitly asks for one.
- **Always split into exactly 3 parts:** (1) Visible ultra-succinct outcome, (2) Collapsed **`Go Deeper`** (concise action buckets), (3) Collapsed **`Deep Dive & Appendix`** (full SKU lists, Pareto scenarios, space audit, stress tests, and supplier brief). Leave a blank line immediately after `</summary>` so Markdown tables/lists render cleanly.

```markdown
## Range Review Verdict: [Category / Subcategory Scope]

**Scope:** `[National | Store Format | Cluster]` · `N` Active SKUs + `M` Candidate NPDs

- **Impact (Zero Extra Space):** **`+$XX,XXX/yr` profit (`+X.X%`)** and **`+$XX,XXX/yr` sales (`+X.X%`)** — same SKU cap, shelf width, and chilled space.
- **Confidence:** Profitable across all 4 stress tests (zero halo, higher switching, lower facing lift, slower NPD launch).
- **Headline Actions:** Add **`X`** new products · Delist **`Y`** slow movers · Reallocate facings on **`Z`** existing items.
- **Watch-Out:** Phase delists via 6–8 week natural sell-down to avoid `~$XXXk` in clearance markdowns.

<details>
<summary><b>Go Deeper</b></summary>

### Do Now (Wins Every Stress Test — Top Highlights)
**Top Additions (`X` total — showing top 5):**
| Product | Segment | Price | GM% | Facings | Est. Profit/yr |
| :--- | :--- | ---: | ---: | :---: | ---: |

**Top Removals (`Y` total — showing top 5):**
| Product | Segment | Profit / cm / wk | Freed Facings | On-Hand Stock |
| :--- | :--- | ---: | :---: | ---: |

**Top Facing Expansions (`Z` changes — showing top 5):**
| Product | Facings (Now → New) | Reason |
| :--- | :---: | :--- |

### Test First & Key Supplier Asks
- **Store Trials:** 2–3 concise bullets on format-sensitive or chilled/perishable items to trial in Metro/Hypermarkets (or request smaller shippers).
- **Supplier Priorities:** 2–3 concise bullets on cost/funding asks for delist-risk suppliers and launch support / 12-week review gates for winning NPD suppliers.

</details>

<details>
<summary><b>Deep Dive & Appendix</b></summary>

### Scenario Trade-Off & Physical Space Audit
| Strategy | Net Sales Δ | Net Profit Δ | GM% | SKUs | Facings | Width (cm) | Chilled | PL % |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Baseline** | — | — | XX.X% | N | F | W | C | XX.X% |
| **Sales-Max** | +$... (+X%) | +$... (+X%) | XX.X% | <=N | <=F | <=W | <=C | >=Base |
| **Balanced (Rec.)** | **+$... (+X%)** | **+$... (+X%)** | **XX.X%** | <=N | <=F | <=W | <=C | >=Base |
| **Margin-Max** | +$... (+X%) | +$... (+X%) | XX.X% | <=N | <=F | <=W | <=C | >=Base |

### 4-Regime Stress-Test Envelope (Balanced)
| Stress Case | Net Sales Δ | Net Profit Δ | Profitable? |
| :--- | ---: | ---: | :---: |
| Zero basket halo | $... | $... | Yes |
| Higher cannibalization | $... | $... | Yes |
| Lower facing lift (`β = 0.10`) | $... | $... | Yes |
| Slower NPD launch (`0.95×`) | $... | $... | Yes |

### Full Action Lists, Supplier Negotiation Brief & Merchant Audit
- Complete tables of all new listings, delists, facing changes, perishable shrink warnings, supplier negotiation talking points, `--llm-priors-json` reconciliation (`Quant-Only` vs. `Hybrid`), and `schema_capabilities` detected.

</details>
```
