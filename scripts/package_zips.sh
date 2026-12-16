#!/usr/bin/env bash
# Deterministically build clean 1-click skill .zip archives in downloads/
# without __pycache__, *.pyc, or OS metadata files.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SKILLS_DIR="$REPO_ROOT/skills"
OUT_DIR="$REPO_ROOT/downloads"

mkdir -p "$OUT_DIR"
rm -f "$OUT_DIR"/*.zip

# Remove any stale local bytecode caches before archiving
find "$SKILLS_DIR" -type d -name "__pycache__" -exec rm -rf {} +
find "$SKILLS_DIR" -type f -name "*.pyc" -delete

SKILLS=(
  "retail-commercial-analytics"
  "retail-demand-forecasting"
  "prospective-npd-analyser"
  "range-review-skill"
  "retail-data-scientist"
)

(
  cd "$SKILLS_DIR"
  for skill in "${SKILLS[@]}"; do
    zip -rqX "$OUT_DIR/$skill.zip" "$skill" \
      -x "*/__pycache__/*" "*.pyc" "*.DS_Store"
  done
  zip -rqX "$OUT_DIR/all-retail-skills.zip" "${SKILLS[@]}" \
    -x "*/__pycache__/*" "*.pyc" "*.DS_Store"
)

ls -lh "$OUT_DIR"/*.zip
