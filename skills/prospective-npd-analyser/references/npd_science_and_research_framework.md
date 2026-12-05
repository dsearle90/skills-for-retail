# Best-in-Class NPD Science & Market Research Framework

## 1. Why Naive "Gross B > Gross A" Comparisons Fail in Retail

Replacing an incumbent SKU (Product A) with a new product (Product B) is never a simple subtraction of two standalone product P&Ls. Three structural retail dynamics govern true **Net Incremental Category Uplift**:

1. **Transferable Demand on Delist ($\tau_A$):**
   When Product A is removed, loyal buyers do not all leave the store. Per Kök & Fisher (2007), a fraction $\tau_A \in [0.40, 0.85]$ **transfers** to surviving substitutes in the same segment/brand (preserving margin inside the category), while $(1 - \tau_A)$ **walks away** (true lost sales).
   - *High transfer ($\tau_A \approx 0.70\text{--}0.85$):* Me-too mainstream flavour/pack size with many close substitutes in the same segment and low brand exclusivity.
   - *Low transfer ($\tau_A \approx 0.30\text{--}0.50$):* Distinct dietary niche (gluten-free, allergen-free, vegan), unique pack format, or high loyalty repeat rate — removing it causes store switching!

2. **Cannibalization on Introduction ($\kappa_B$):**
   When Product B enters the shelf, a fraction $\kappa_B \in [0.25, 0.75]$ of its gross sales is **cannibalized** from existing SKUs in the same segment/subcategory. Only $(1 - \kappa_B)$ represents genuine category expansion (new buyers or higher purchase frequency).
   - *Lower cannibalization ($\kappa_B \approx 0.25\text{--}0.40$):* True whitespace innovation (e.g., functional prebiotic soda or native botanical SKU entering a cluttered traditional soft-drink aisle).
   - *Higher cannibalization ($\kappa_B \approx 0.55\text{--}0.75$):* Line extension or copycat flavour within an already crowded segment.
   - **Trade-Up Effect:** Even when $\kappa_B$ is moderate (50%), if Product B carries a higher retail price and higher `gross_margin_pct` than cannibalized peers, **margin dollars still grow** (`(GM_B - GM_peer) * cannibalized_units > 0`).

3. **Basket Halo & Trip-Driver Effect ($H_A, H_B$):**
   Using POS `basket_key` co-occurrence data:
   - **Support:** $P(A \cap C) = \text{baskets with both } A \text{ and partner category } C / \text{total baskets}$.
   - **Lift:** $\text{Lift}(A \to C) = P(C \mid A) / P(C)$. Lift $> 1.25$ signals genuine basket synergy (e.g., Functional Drinks paired with Better-For-You Snacks).
   - **Incremental Basket Value (Halo):** Compare average non-item basket value (`transaction_total - sku_subtotal`) for baskets containing SKU $A$ vs. category-average baskets. Apply a conservative **attribution factor (8%–15%)** to avoid claiming 100% credit for a shopper's full weekly grocery shop, and apply walk-away rate $(1 - \tau_A)$ to estimate true Halo Margin at Risk.

---

## 2. Solving the NPD Cold-Start Problem (Lookalike Analog Forecasting)

Because `CANDIDATE_NPD` SKUs have zero historical rows in `sales`, estimate gross weekly Rate of Sale (ROS) via **multi-attribute analog matching**:

| Feature Dimension | Schema Columns Used | Similarity Weight |
| :--- | :--- | :---: |
| Hierarchy Match | `segment_id` (exact > `subcategory_id` > `category_id`) | 0.40 |
| Price Tier Proximity | `price` relative distance `1 - |p_B - p_i| / max(p_B, p_i)` | 0.20 |
| Pack Format / Size | `sku_volume`, `sku_weight` relative proximity | 0.15 |
| Cold-Chain & Mission | `is_cold_chain` exact match | 0.10 |
| Brand Tier / Positioning | `is_private_label`, `brand_name` match | 0.15 |

- Compute weighted mean and weighted standard deviation of empirical weekly ROS across the **top 8–15 closest analogs** (`article_status = 'ACTIVE'`, ranged in $\ge 30$ stores).
- Adjust for **Space Elasticity** (Hübner & Schaal 2017):
  $$\text{ROS}_B(f_B) = \text{ROS}_{\text{analog}} \cdot \left(\frac{f_B}{f_{\text{analog}}}\right)^{\beta}, \quad \beta \in [0.15, 0.22]$$
- Adjust for **NPD Trial-to-Repeat Maturity Curve:** Year-1 steady-state velocity is typically $0.85\times\text{--}1.05\times$ mature analog ROS (accounting for initial pipeline/trial spike followed by repeat settling), scaled by the **Market Momentum Multiplier** derived from external local + overseas research.

---

## 3. Local vs. Overseas Market Triangulation Protocol

To ground the **Market Momentum Multiplier** (`0.85x` to `1.30x`) without guesswork, triangulate two market lenses:

1. **Local Market Lens (e.g., Australia / ANZ):**
   - Check Coles, Woolworths, Aldi, and specialty grocers (Harris Farm, Health Food channels) for existing distribution of the segment/claim.
   - Assess price-point positioning relative to local cost-of-living sensitivity and Private Label vs. National Brand architecture.
   - Check local seasonal timing (e.g., launching chilled functional beverages in Oct–Nov captures the peak AU summer uplift).

2. **Overseas Leading-Indicator Lens (UK, US, EU, Japan):**
   - FMCG & supermarket trends in the US (Whole Foods, Target, Erewhon, Sprouts) and UK (Waitrose, M&S, Sainsbury's) historically lead ANZ mainstream grocery adoption by **12–24 months**.
   - Look for **Stage-2 Proof** (repeat velocity, expanding shelf space, mainstream national-chain rollout, rising private-label fast-followers) rather than Stage-1 social-media hype alone.
   - Score Momentum Multiplier:
     - `1.15x–1.25x`: Proven overseas mainstream expansion + clear local whitespace + rising local category velocity.
     - `1.00x–1.10x`: Healthy growing segment with moderate local competition.
     - `0.85x–0.95x`: Mature/declining overseas segment or overcrowded local shelf.

---

## 4. Store-Cluster Rollout & Trial Design

Never default blindly to a 100-store national rollout when cluster economics diverge:
- **Flagship / Hypermarket (`Hypermarket`) & Urban (`Metro`):** Highest early-adopter trial for premium functional/NPD SKUs and larger `total_shelf_facings_capacity`.
- **Standard Full-Line (`Supermarket`):** Core volume engine once repeat velocity is validated.
- **Small Format (`Metro Express`):** Strictest space elasticity & `case_pack_qty` scrutiny — only range top-velocity grab-and-go formats (e.g., single-serve 250ml–500ml chilled drinks, single-pack BFY snacks).
