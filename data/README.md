# Component 0: 3-Minute Synthetic Retail BigQuery Sandbox

Want to try all 4 altitudes immediately without touching production POS data? This folder generates and loads a **100% synthetic, realistic Australian grocery dataset** (~32 MB compressed) into your Google Cloud BigQuery project in under 2 minutes — using **zero external Python packages**.

## What Gets Created

| Table | Rows | Engineered Signals Inside |
| :--- | ---: | :--- |
| **`articles`** | **6,050** | 6,000 `ACTIVE` SKUs across 10 grocery categories + **50 `CANDIDATE_NPD`** SKUs (`NPD900001`–`NPD900050`) with category-appropriate pack sizes, pricing, margins, cold-chain flags, shelf dimensions (`cm`), `shelf_life_days`, `vendor_funding_pct`, and suppliers |
| **`stores`** | **100** | Realistic Australian footprint across `NSW`, `VIC`, `QLD`, `WA`, `SA`, `TAS`, `ACT`, `NT` (`Supermarket`, `Metro Express`, `Hypermarket`) with shelf facing capacities |
| **`store_stock_ranging_current`** | **600,000** | Full 100 stores × 6,000 SKUs snapshot (`RA`, `LOW`, `OOS`, `NR`, `D`) respecting `total_shelf_facings_capacity` in 100/100 stores, coupled trailing `oos_days_13w` censoring counts (matching actual suppressed OOS days in `sales`), and 6 hero SKUs calibrated to trigger immediate stockout alerts |
| **`sales`** | **~1,250,000** | 18 months of daily multi-item POS baskets with demographic/cluster demand heterogeneity (`Metro` functional/single-serve vs. `Regional` private-label/value vs. `Suburban` family), day-of-week & Australian summer seasonality, symmetric regular-price elasticity, diminishing-returns additive promo lift + post-promo dip, coupled OOS censoring, loyalty repeat rates, and cross-category basket affinities |
| **`commercial_plan`** | **504,000** | 28-day forward price & promotional calendar (`2026-11-23` to `2026-12-20`) across all 6,000 `ACTIVE` SKUs × 3 `region_cluster`s (`Metro`, `Suburban`, `Regional`) with planned `regular_price`, `planned_price`, `is_promo`, `promo_type`, and `promo_depth_pct` |

## Quick Run

```bash
# 1. Authenticate gcloud & pick your GCP project
gcloud auth login --update-adc
export BQ_PROJECT_ID="your-gcp-project-id"
export BQ_DATASET="retail_range_review"   # optional
export BQ_LOCATION="us-central1"          # or australia-southeast1 / US

# 2. Generate CSVs & load all 5 tables into BigQuery
bash data/load_to_bigquery.sh
```

> **Tip:** BigQuery `AI.FORECAST` (TimesFM) works natively in `us-central1`, `US`, `australia-southeast1`, and standard BigQuery ML regions — no Vertex AI endpoint provisioning required.
