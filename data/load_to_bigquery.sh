#!/usr/bin/env bash
# Component 0: Generate & load the synthetic 5-table Australian retail dataset into BigQuery.
# Usage:
#   export BQ_PROJECT_ID="your-gcp-project-id"
#   export BQ_DATASET="retail_range_review"   # optional
#   export BQ_LOCATION="us-central1"          # optional (e.g. australia-southeast1, US, us-central1)
#   bash data/load_to_bigquery.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJ="${BQ_PROJECT_ID:-}"
DS="${BQ_DATASET:-retail_range_review}"
LOC="${BQ_LOCATION:-us-central1}"

if [[ -z "$PROJ" ]]; then
  echo "ERROR: Please set BQ_PROJECT_ID first:"
  echo "  export BQ_PROJECT_ID=\"your-gcp-project-id\""
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required but was not found on PATH."
  exit 1
fi

BQ_BIN=""
for cand in "$(command -v bq 2>/dev/null || true)" "$HOME/google-cloud-sdk/bin/bq" "/usr/bin/bq"; do
  if [[ -n "$cand" && -x "$cand" ]]; then
    BQ_BIN="$cand"
    break
  fi
done
if [[ -z "$BQ_BIN" ]]; then
  echo "ERROR: Could not locate the BigQuery CLI (bq) on PATH or ~/google-cloud-sdk/bin/bq."
  exit 1
fi

echo "==> Step 1/3: Generating synthetic Australian retail dataset (Python 3 stdlib, ~25s)..."
python3 "$SCRIPT_DIR/generate_retail_data.py"

echo "==> Step 2/3: Creating BigQuery dataset $PROJ:$DS in $LOC..."
"$BQ_BIN" --project_id="$PROJ" mk --force --dataset --location="$LOC" \
  --description="Synthetic Australian retail dataset for Skills for Retail (6,050 articles, 100 stores, 600k stock/ranging rows, 1.25M+ POS item transactions, 504k 28-day future commercial plan rows)." \
  "$PROJ:$DS"

echo "==> Step 3/3: Loading 5 tables with explicit schemas, partitioning & clustering..."
"$BQ_BIN" --project_id="$PROJ" load --replace --source_format=CSV --skip_leading_rows=1 \
  --clustering_fields=category_id,subcategory_id,article_status \
  "$PROJ:$DS.articles" "$SCRIPT_DIR/bq_data/articles.csv.gz" "$SCRIPT_DIR/schemas/schema_articles.json"

"$BQ_BIN" --project_id="$PROJ" load --replace --source_format=CSV --skip_leading_rows=1 \
  --clustering_fields=store_state,store_type \
  "$PROJ:$DS.stores" "$SCRIPT_DIR/bq_data/stores.csv.gz" "$SCRIPT_DIR/schemas/schema_stores.json"

"$BQ_BIN" --project_id="$PROJ" load --replace --source_format=CSV --skip_leading_rows=1 \
  --clustering_fields=store_id,sku_nbr,ranging_status \
  "$PROJ:$DS.store_stock_ranging_current" "$SCRIPT_DIR/bq_data/store_stock_ranging_current.csv.gz" "$SCRIPT_DIR/schemas/schema_ranging.json"

"$BQ_BIN" --project_id="$PROJ" load --replace --source_format=CSV --skip_leading_rows=1 \
  --time_partitioning_field=transaction_dt --time_partitioning_type=DAY \
  --clustering_fields=store_id,sku_nbr \
  "$PROJ:$DS.sales" "$SCRIPT_DIR/bq_data/sales.csv.gz" "$SCRIPT_DIR/schemas/schema_sales.json"

"$BQ_BIN" --project_id="$PROJ" load --replace --source_format=CSV --skip_leading_rows=1 \
  --time_partitioning_field=plan_date --time_partitioning_type=DAY \
  --clustering_fields=region_cluster,sku_nbr \
  "$PROJ:$DS.commercial_plan" "$SCRIPT_DIR/bq_data/commercial_plan.csv.gz" "$SCRIPT_DIR/schemas/schema_commercial_plan.json"

"$BQ_BIN" --project_id="$PROJ" update --description="Product / SKU master: 6,000 ACTIVE retail SKUs + 50 CANDIDATE_NPD SKUs with pricing, cost, margins, cold-chain flag, shelf dimensions (cm), shelf life, vendor funding, and supplier metadata." "$PROJ:$DS.articles"
"$BQ_BIN" --project_id="$PROJ" update --description="100 Australian stores across all 8 states/territories (Supermarket, Metro Express, Hypermarket) with floor area and total shelf facing capacity." "$PROJ:$DS.stores"
"$BQ_BIN" --project_id="$PROJ" update --description="600,000 store x SKU current stock and ranging rows (RA, LOW, OOS, NR, D) with SOH, capacity-valid facings, on-order qty, reorder point, lead times, and trailing 13-week OOS days." "$PROJ:$DS.store_stock_ranging_current"
"$BQ_BIN" --project_id="$PROJ" update --description="1.25M+ synthetic item-level POS transactions across 356k+ multi-item baskets spanning 18 months with recorded regular_price, promo_type, causal promo lift, and regular-price elasticity. Partitioned by DAY(transaction_dt)." "$PROJ:$DS.sales"
"$BQ_BIN" --project_id="$PROJ" update --description="504,000-row 28-day future commercial plan (6,000 ACTIVE SKUs x 3 region clusters x 28 days) with planned regular_price, planned_price, is_promo, promo_type, and promo_depth_pct. Partitioned by DAY(plan_date)." "$PROJ:$DS.commercial_plan"

echo ""
echo "Done! Your 5-table retail sandbox is live at: $PROJ.$DS ($LOC)"
