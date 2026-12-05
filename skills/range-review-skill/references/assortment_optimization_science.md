# Best-in-Class Retail Assortment & Shelf-Space Optimization Science

This reference distills the academic operations research and marketing science principles embedded inside `range-review-skill` and `scripts/range_optimizer.py`.

---

## 1. Integrated Assortment + Shelf-Space Optimization (Hübner & Schaal 2017)

Traditional category reviews fail because they treat **assortment selection** ("which SKUs to list") and **shelf-space allocation** ("how many facings each SKU gets") as two separate sequential steps. Hübner & Schaal (*European Journal of Operational Research*, 2017) proved that solving both jointly unlocks significant incremental profit because of two coupled mechanics:

1. **Diminishing Space Elasticity per Facing:**
   A SKU's demand grows sub-linearly with its number of shelf facings $f_i \in \{1, \dots, f_{\max}\}$:
   $$D_i(f_i) = D_{i,\text{base}} \cdot \left(\frac{f_i}{f_{i,\text{ref}}}\right)^{\beta_i}$$
   where empirical retail space elasticity $\beta_i \in [0.12, 0.28]$ (typically $\approx 0.18$ for impulse/functional beverages & snacks, $\approx 0.14$ for staple pantry items).
   - *Implication:* Taking 1 facing away from a slow C-mover (going from 2 → 1 facing, or delisting it completely) and reallocating that facing to an under-faced A-mover hero (going from 2 → 3 facings) increases total shelf profit AND prevents stockouts!

2. **Case-Pack & Replenishment Floor:**
   Under-facing a high-velocity SKU causes mid-day shelf stockouts (`OOS`/`LOW`) before store replenishment runs. High-ROS hero SKUs (especially those flagged by TimesFM `AI.FORECAST`) earn a higher minimum/optimal facing allocation to hold at least `case_pack_qty` + safety cover on the shelf.

---

## 2. Choice Modelling, Cannibalization & Transferable Demand (MNL / Kök & Fisher 2007)

When optimizing across 50+ candidate products and hundreds of incumbents, linear "sum of standalone SKU sales" models severely **overestimate** uplift because they ignore substitution. We model choice competition at the **Segment (`segment_id`)** level using a Nested Multinomial Logit (MNL) saturation structure:

- Let $V_i(f_i) = p_i^{\text{realized}} \cdot D_i(f_i)$ be the **spend-normalized** standalone attractiveness of SKU $i$ at $f_i$ facings (denominating choice utility in spend prevents single-serve cans and multipacks from acting as 1:1 unit substitutes).
- Within each segment $g$, total segment spend exhibits **concave saturation** as combined utility $U_g = \sum_{i \in g} V_i(f_i)$ increases:
  $$R_g(U_g) = M_g \cdot \frac{U_g}{v_{0,g} + U_g}$$
  where the outside-option share $s_{0,g} \in [0.22, 0.48]$ is calibrated dynamically from segment SKU depth (crowded mainstream segments carry lower walk-away / higher transferability; sparse niche segments carry higher walk-away).
- **Operational Realism & Robustness Envelope:**
  - Perishable case-pack spoilage is penalized directly inside the objective whenever carton turn exceeds `shelf_life_days`, and one-time delist SOH clearance markdown cost is reported alongside Year-1 Net GM.
  - Because exact space elasticity ($\beta$), outside-option share ($v_{0,g}$), and halo cannot be proven without live store experiments, the solver re-evaluates and re-solves across **4 structural stress regimes** (`Zero Halo`, `Higher Cannibalization`, `Low Space Elasticity β=0.10`, `Conservative NPD Momentum 0.95x`) and classifies every action as **`NO_REGRET_CORE`** (survives ≥3/4 regimes) vs. **`CLUSTER_TRIAL_CANDIDATE`**.
- **Why this single equation is retail data science gold:**
  1. **Automatic Transferable Demand on Delist:** Dropping a weak SKU from a crowded segment reduces $U_g$ slightly, so most of its demand automatically redistributes to the remaining SKUs in segment $g$ (only a small fraction leaks to the outside option $v_{0,g}$).
  2. **Automatic Cannibalization on NPD Entry:** Adding a 15th me-too SKU to an already saturated segment yields tiny marginal growth in $Q_g$ (high cannibalization), whereas adding a differentiated, high-margin NPD into an under-spaced growth segment captures real share from the outside option $v_{0,g}$!
  3. **Trade-Up Margin Capture:** Even when segment unit volume is largely conserved, replacing a 28% GM incumbent with a 46% GM NPD lifts **total segment gross margin dollars**!

---

## 3. Portfolio Basket Halo & Destination Protection

Pure category-level P&L optimization can accidentally delist **low-margin trip drivers** ("Known Value Items" / KVIs or niche dietary anchors) that bring high-value shoppers into the store.

We protect range synergies by computing an empirical **Halo-Adjusted Value** for every SKU from `sales.basket_key` and `loyalty_member_id`:
- **Halo Margin Bonus:** Conservative attribution (`10%`) of positive incremental non-SKU basket gross margin (`(avg_other_basket_with_sku - avg_other_basket_cat) * cat_gm_pct`), weighted by walk-away probability $(1 - \tau_i)$.
- **Destination Flag:** SKUs in the top decile of loyalty repeat rate (`loyalty_member_id`) OR top decile of basket lift are tagged `DESTINATION_PROTECTED` so the optimizer warns before delisting them.

---

## 4. Hard Physical & Merchandising Constraints

Every valid optimized range MUST satisfy:

| Constraint | Mathematical Form | Schema Source |
| :--- | :--- | :--- |
| **Fixed SKU Count** | $\sum_i x_i \le K_{\max}$ | `COUNT(ACTIVE SKUs)` in target scope |
| **Fixed Total Facings** | $\sum_i f_i \le F_{\max}$ | `AVG(SUM(current_facings))` per store |
| **Fixed Linear Shelf Width** | $\sum_i (\text{sku\_dim\_x}_i \cdot f_i) \le W_{\max}$ | `AVG(SUM(current_facings * sku_dim_x))` |
| **Fixed Cold-Chain Capacity** | $\sum_{i:\,\text{cold}} f_i \le F_{\text{cold},\max}$ | `is_cold_chain = TRUE` facings |
| **Facing Bounds** | $x_i \cdot f_{\min} \le f_i \le x_i \cdot f_{\max}$ | $f_{\min}=1, f_{\max}=5$ |
| **Segment Coverage Floor** | $\sum_{i \in g} x_i \ge 1 \;\forall g$ | Prevents wiping out a customer-expected segment |
| **Private Label Guardrail** | $\sum_{i:\,\text{PL}} x_i / \sum_i x_i \ge \rho_{\text{PL}}$ | Preserves/grows `is_private_label` margin strategy |

---

## 5. Multi-Scenario Objective Functions

The optimizer evaluates 3 commercial strategies on the exact same physical shelf:
1. **Sales-Maximizing:** Maximize $\sum_i \text{Net Revenue}_i(x, f)$ — prioritizes top-line growth & shopper traffic.
2. **Margin-Maximizing:** Maximize $\sum_i \text{Net Gross Margin}_i(x, f)$ — favors private label, high-margin NPDs, and strict space productivity (`GM$/cm`).
3. **Balanced Commercial Optimum (Default):** Maximize $0.65 \cdot \text{Net GM}\$ + 0.35 \cdot (\text{Net Rev}\$ \cdot \overline{\text{GM\%}}_{\text{base}}) + \text{Net Halo GM}\$$ (using fixed baseline $\overline{\text{GM\%}}_{\text{base}}$ so the revenue term stays genuinely distinct from margin) — grows both top-line sales and bottom-line profit while protecting basket trips.

---

## 6. Store-Cluster Localization Strategy

After finding the optimal national/core category range, differentiate execution by `stores.store_type` & `region_cluster`:
- **Hypermarket (`Flagship Large`):** Carry 100% of optimized SKUs + full NPD wave; allocate +1 extra facing to TimesFM high-growth heroes.
- **Supermarket (`Standard Full-Line`):** Carry core Balanced Optimum range; phase top-ranked NPDs first.
- **Metro Express (`Small Format`):** Trim bottom 25–30% lowest-ROS items (retaining single-serve grab-and-go & highest `GM$/cm` winners) to respect smaller `total_shelf_facings_capacity`.
