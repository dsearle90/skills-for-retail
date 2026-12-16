#!/usr/bin/env python3
"""Schema-Adaptive Deterministic NPD Swap Simulator & Matched-Pair Trial Designer (Altitude 3).

Key features (zero external dependencies — Python 3 stdlib; works with BigQuery MCP/connector `--data-dir`, `bq` CLI, or `google-cloud-bigquery` SDK):
  - Schema-extensible: auto-discovers optional columns via INFORMATION_SCHEMA.COLUMNS
    and supports --schema-map JSON overrides for custom retailer table/column names.
  - Partition-pruned BigQuery SQL (direct TIMESTAMP predicates on transaction_dt).
  - Product A historical OOS de-censoring (oos_days_13w) so stockout-starved SKUs
    are not misclassified as weak delist donors.
  - Deduplicated trip-mission stratified basket halo (store_type x day_type x
    basket_size_tier on non-promo baskets) explicitly tagged as a correlational
    upper bound — never relied upon as the sole hurdle-clearing driver.
  - Promo-parity realized pricing: derives NPD expected realized-to-list price ratio
    and units-per-basket from matched analogs rather than assuming near-full-price sales.
  - Density- & similarity-informed priors for cannibalization (kappa_B) and
    transferable demand (tau_A), correlated factor-model Monte Carlo shocks (no
    artificial variance shrinkage), and exact additive P50 median-trial waterfall.
  - Exact Break-Even Causal Frontier (max tolerable kappa_B*, min required tau_A*,
    and break-even ROS under Zero Halo) + 5-case Causal Sensitivity Grid.
  - Net-Net Vendor Funding Delta accounting for cannibalized & transferred peers.
  - Matched-Pair Store A/B Trial Designer: pairs Test and Control stores 1-to-1
    within store_type x region_cluster on trailing category sales to bridge
    observational modeling to legitimate in-store experimentation.
"""

import argparse
import csv
import datetime
import decimal
import io
import json
import math
import os
import random
import re
import shutil
import subprocess
import sys

DEFAULT_TABLES = {
    "articles": "articles",
    "stores": "stores",
    "ranging": "store_stock_ranging_current",
    "sales": "sales",
}

DEFAULT_COLUMNS = {
    "sku_nbr": "sku_nbr",
    "sku_name": "sku_name",
    "category_id": "category_id",
    "category_name": "category_name",
    "subcategory_id": "subcategory_id",
    "subcategory_name": "subcategory_name",
    "segment_id": "segment_id",
    "segment_name": "segment_name",
    "brand_name": "brand_name",
    "is_private_label": "is_private_label",
    "is_cold_chain": "is_cold_chain",
    "price": "price",
    "unit_cost": "unit_cost",
    "gross_margin_pct": "gross_margin_pct",
    "sku_dim_x": "sku_dim_x",
    "sku_volume": "sku_volume",
    "sku_weight": "sku_weight",
    "default_facings": "default_facings",
    "case_pack_qty": "case_pack_qty",
    "supplier_id": "supplier_id",
    "supplier_name": "supplier_name",
    "article_status": "article_status",
    "shelf_life_days": "shelf_life_days",
    "vendor_funding_pct": "vendor_funding_pct",
    "store_id": "store_id",
    "store_name": "store_name",
    "store_type": "store_type",
    "region_cluster": "region_cluster",
    "ranging_status": "ranging_status",
    "soh": "soh",
    "current_facings": "current_facings",
    "oos_days_13w": "oos_days_13w",
    "basket_key": "basket_key",
    "transaction_dt": "transaction_dt",
    "transaction_total": "transaction_total",
    "sku_units_sold": "sku_units_sold",
    "sku_subtotal": "sku_subtotal",
    "gross_margin": "gross_margin",
    "is_promo": "is_promo",
    "loyalty_member_id": "loyalty_member_id",
}

IDENT_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


def validate_ident(val: str, label: str) -> str:
    if not val or not IDENT_RE.match(val):
        raise ValueError(f"Invalid BigQuery identifier for {label}: {val!r}")
    return val


def load_schema_map(path):
    tables = dict(DEFAULT_TABLES)
    cols = dict(DEFAULT_COLUMNS)
    if path:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
        for k, v in raw.get("tables", {}).items():
            tables[k] = validate_ident(v, f"tables.{k}")
        for k, v in raw.get("columns", {}).items():
            cols[k] = validate_ident(v, f"columns.{k}")
    return tables, cols


class BqUnavailableError(RuntimeError):
    """Raised when neither local `bq` CLI nor authenticated `google-cloud-bigquery` SDK is available."""


_AUTH_ERR_MARKERS = (
    "reauthentication required",
    "reauthentication failed",
    "refreshing your current auth tokens",
    "gcloud auth login",
    "obtain new credentials",
    "cannot prompt during non-interactive execution",
    "could not find default credentials",
    "default credentials were not found",
    "no credentialed accounts",
    "not currently have an active account",
    "please run: gcloud auth",
    "unable to find credentials",
    "invalid_grant",
    "token has been expired or revoked",
    "unauthenticated",
)


def find_bq_binary():
    for cand in [
        shutil.which("bq"),
        os.path.expanduser("~/google-cloud-sdk/bin/bq"),
        "/usr/bin/bq",
    ]:
        if cand and os.path.exists(cand):
            return cand
    return None


def _run_bq_via_sdk(sql: str, project: str, location: str, max_rows: int = 5000):
    try:
        from google.cloud import bigquery  # type: ignore
    except Exception as exc:
        raise BqUnavailableError("Neither authenticated `bq` CLI nor `google-cloud-bigquery` Python SDK is available.") from exc

    try:
        client = bigquery.Client(project=project)
        job = client.query(sql, location=location)
        it = job.result(max_results=max_rows)
    except Exception as exc:
        msg = str(exc)
        if any(m in msg.lower() for m in _AUTH_ERR_MARKERS):
            raise BqUnavailableError(f"BigQuery Python SDK authentication unavailable: {msg}") from exc
        raise RuntimeError(f"BigQuery SDK query failed: {msg}") from exc

    rows = []
    for row in it:
        d = {}
        for k, v in row.items():
            if isinstance(v, decimal.Decimal):
                d[k] = float(v)
            elif isinstance(v, (datetime.date, datetime.datetime)):
                d[k] = v.isoformat()
            else:
                d[k] = v
        rows.append(d)
    return rows


def run_bq_query(sql: str, project: str, location: str, max_rows: int = 5000):
    bq_bin = find_bq_binary()
    if not bq_bin:
        return _run_bq_via_sdk(sql, project, location, max_rows=max_rows)

    cmd = [
        bq_bin,
        f"--project_id={project}",
        "query",
        "--use_legacy_sql=false",
        f"--location={location}",
        "--format=json",
        f"--max_rows={max_rows}",
    ]
    env = os.environ.copy()
    env["CLOUDSDK_CORE_DISABLE_PROMPTS"] = "1"
    if os.environ.get("BQ_DISABLE_CLIENT_CERT", "").lower() == "true":
        env["CLOUDSDK_CONTEXT_AWARE_USE_CLIENT_CERTIFICATE"] = "false"
    try:
        proc = subprocess.run(cmd, input=sql, text=True, capture_output=True, env=env, check=False, timeout=120)
        if proc.returncode != 0 and "cert_bytes" in (proc.stderr + proc.stdout):
            env["CLOUDSDK_CONTEXT_AWARE_USE_CLIENT_CERTIFICATE"] = "false"
            proc = subprocess.run(cmd, input=sql, text=True, capture_output=True, env=env, check=False, timeout=120)
    except subprocess.TimeoutExpired as exc:
        raise BqUnavailableError("`bq` CLI timed out (likely waiting on authentication or network).") from exc

    if proc.returncode != 0:
        combined = (proc.stderr + "\n" + proc.stdout).strip()
        if any(m in combined.lower() for m in _AUTH_ERR_MARKERS):
            return _run_bq_via_sdk(sql, project, location, max_rows=max_rows)
        raise RuntimeError(f"BigQuery query failed:\n{combined}")
    out = proc.stdout.strip()
    return json.loads(out) if out else []


def _decode_bq_cell(cell, field):
    if cell is None:
        return None
    val = cell.get("v") if isinstance(cell, dict) and "v" in cell else cell
    if val is None:
        return None
    mode = str(field.get("mode", "")).upper()
    ftype = str(field.get("type", "")).upper()
    if mode == "REPEATED" and isinstance(val, list):
        sub_field = dict(field)
        sub_field["mode"] = "NULLABLE"
        return [_decode_bq_cell(item, sub_field) for item in val]
    if ftype in ("RECORD", "STRUCT") and isinstance(val, dict) and "f" in val:
        sub_fields = field.get("fields", [])
        return {
            sf["name"]: _decode_bq_cell(sc, sf)
            for sf, sc in zip(sub_fields, val.get("f", []))
        }
    return val


def _extract_rows_from_obj(obj, inherited_fields=None):
    """Parse flat JSON dicts, BigQuery REST schema/rows (f/v), MCP envelopes, NDJSON, or CSV into list[dict]."""
    if obj is None:
        return []
    if isinstance(obj, str):
        text = obj.strip()
        if not text:
            return []
        try:
            return _extract_rows_from_obj(json.loads(text), inherited_fields)
        except json.JSONDecodeError:
            lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
            if lines and lines[0].startswith("{"):
                out = []
                for ln in lines:
                    out.extend(_extract_rows_from_obj(json.loads(ln), inherited_fields))
                return out
            if lines and "," in lines[0]:
                out = []
                for row in csv.DictReader(io.StringIO(text)):
                    out.append({k: (None if v in ("", "NULL", "null", "None") else v) for k, v in row.items()})
                return out
            raise ValueError(f"Unrecognized text format in BigQuery result file: {text[:120]!r}")

    if isinstance(obj, list):
        if not obj:
            return []
        if all(
            isinstance(x, dict)
            and any(k in x for k in ("rows", "schema", "content", "data", "results", "records"))
            for x in obj
        ):
            out = []
            fields = inherited_fields
            for page in obj:
                if isinstance(page.get("schema"), dict) and page["schema"].get("fields"):
                    fields = page["schema"]["fields"]
                out.extend(_extract_rows_from_obj(page, fields))
            return out
        if all(isinstance(x, dict) for x in obj):
            if inherited_fields and all("f" in x and isinstance(x["f"], list) for x in obj):
                return [
                    {
                        f["name"]: _decode_bq_cell(cell, f)
                        for f, cell in zip(inherited_fields, row["f"])
                    }
                    for row in obj
                ]
            return obj
        if inherited_fields and all(isinstance(x, list) for x in obj):
            names = [f["name"] if isinstance(f, dict) else str(f) for f in inherited_fields]
            return [dict(zip(names, row)) for row in obj]
        return []

    if isinstance(obj, dict):
        if isinstance(obj.get("content"), list):
            out = []
            for block in obj["content"]:
                if isinstance(block, dict):
                    if "text" in block:
                        out.extend(_extract_rows_from_obj(block["text"], inherited_fields))
                    elif "json" in block:
                        out.extend(_extract_rows_from_obj(block["json"], inherited_fields))
                else:
                    out.extend(_extract_rows_from_obj(block, inherited_fields))
            return out

        fields = inherited_fields
        if isinstance(obj.get("schema"), dict) and obj["schema"].get("fields"):
            fields = obj["schema"]["fields"]
        elif isinstance(obj.get("columns"), list):
            fields = [c if isinstance(c, dict) else {"name": str(c)} for c in obj["columns"]]
        elif isinstance(obj.get("headers"), list):
            fields = [{"name": str(c)} for c in obj["headers"]]

        for key in ("rows", "data", "results", "records"):
            if key in obj:
                return _extract_rows_from_obj(obj[key], fields)
        if "result" in obj:
            return _extract_rows_from_obj(obj["result"], fields)
        if any(k in obj for k in ("schema", "totalRows", "jobComplete", "jobReference")):
            return []
        return [obj]

    return []


def find_data_file(data_dir, name: str):
    if not data_dir:
        return None
    for ext in (".json", ".jsonl", ".ndjson", ".csv"):
        cand = os.path.join(data_dir, f"{name}{ext}")
        if os.path.isfile(cand):
            return cand
    return None


def load_table_rows(path: str):
    with open(path, "r", encoding="utf-8") as f:
        raw_text = f.read().strip()
    if not raw_text:
        return []
    if path.lower().endswith(".csv"):
        return [
            {k: (None if v in ("", "NULL", "null", "None") else v) for k, v in row.items()}
            for row in csv.DictReader(io.StringIO(raw_text))
        ]
    return _extract_rows_from_obj(raw_text)


def emit_need_data(data_dir: str, stage: str, queries, reason=None):
    """Write DECLARE-free SQL files and emit a structured NEED_DATA manifest for BigQuery MCP/connector execution."""
    sql_dir = os.path.join(data_dir, "sql")
    os.makedirs(sql_dir, exist_ok=True)
    manifest_queries = []
    for name, sql in queries:
        clean_sql = sql.strip()
        sql_path = os.path.join(sql_dir, f"{name}.sql")
        with open(sql_path, "w", encoding="utf-8") as f:
            f.write(clean_sql + "\n")
        manifest_queries.append({
            "name": name,
            "sql_file": sql_path,
            "save_result_to": os.path.join(data_dir, f"{name}.json"),
            "sql": clean_sql,
        })
    payload = {
        "status": "NEED_DATA",
        "stage": stage,
        "data_dir": data_dir,
        "instructions": (
            "Execute each read-only SQL query below via your BigQuery MCP/connector tool "
            "(e.g. execute_sql_readonly — single-statement, DECLARE-free SQL), save each raw output "
            "(flat JSON dicts, BigQuery REST schema/rows, JSONL, or CSV) to `save_result_to`, "
            f"then re-run this script with `--data-dir {data_dir}`. "
            "Do NOT write a custom `bq` CLI shim or wrap `remote_cli`."
        ),
        "queries": manifest_queries,
    }
    if reason:
        payload["note"] = reason
    print(json.dumps(payload, indent=2))
    sys.exit(0)


def parse_schema_rows(rows):
    schema = {}
    for r in rows:
        schema.setdefault(r["table_name"], set()).add(r["column_name"])
    return schema


def build_schema_sql(project: str, dataset: str) -> str:
    return (
        f"SELECT table_name, column_name\n"
        f"FROM `{project}.{dataset}.INFORMATION_SCHEMA.COLUMNS`"
    )


def build_date_bounds_sql(fq_sales: str, c) -> str:
    return f"SELECT CAST(MAX(DATE({c['transaction_dt']})) AS STRING) AS end_date FROM {fq_sales}"


def build_meta_sql(fq_articles: str, c, sku_a: str, sku_b: str) -> str:
    return f"SELECT * FROM {fq_articles} WHERE {c['sku_nbr']} IN ('{sku_a}', '{sku_b}')"


def normalize_article_meta(raw_row, c):
    """Map raw article row (supporting custom --schema-map column names and missing optional columns)."""
    def _g(canon, default):
        val = raw_row.get(c[canon], raw_row.get(canon))
        return default if val is None else val

    return {
        "sku_nbr": _g("sku_nbr", ""),
        "sku_name": _g("sku_name", ""),
        "category_id": _g("category_id", ""),
        "category_name": _g("category_name", ""),
        "subcategory_id": _g("subcategory_id", ""),
        "subcategory_name": _g("subcategory_name", ""),
        "segment_id": _g("segment_id", ""),
        "segment_name": _g("segment_name", ""),
        "brand_name": _g("brand_name", "Unknown"),
        "is_private_label": _g("is_private_label", False),
        "is_cold_chain": _g("is_cold_chain", False),
        "price": _g("price", 0.0),
        "unit_cost": _g("unit_cost", 0.0),
        "gross_margin_pct": _g("gross_margin_pct", 0.35),
        "sku_dim_x": _g("sku_dim_x", 10.0),
        "sku_volume": _g("sku_volume", 500.0),
        "default_facings": _g("default_facings", 2),
        "case_pack_qty": _g("case_pack_qty", 12),
        "supplier_id": _g("supplier_id", "SUP000"),
        "supplier_name": _g("supplier_name", "Unknown"),
        "shelf_life_days": raw_row.get(c["shelf_life_days"], raw_row.get("shelf_life_days")),
        "vendor_funding_pct": _g("vendor_funding_pct", 0.0),
    }


def introspect_schema(project: str, dataset: str, location: str):
    rows = run_bq_query(build_schema_sql(project, dataset), project, location, max_rows=5000)
    return parse_schema_rows(rows)


def sql_escape(val: str) -> str:
    return val.replace("\\", "\\\\").replace("'", "\\'")


def pct(vals, p):
    s = sorted(vals)
    idx = max(0, min(len(s) - 1, int(round((p / 100.0) * (len(s) - 1)))))
    return s[idx]


def deterministic_net_gm(
    annual_units_b, realized_price_b, cost_b,
    kappa_b, peer_b_gm_pct,
    rev_a_52w, gm_a_52w, tau_a, peer_a_gm_pct,
    baskets_a, halo_prem_a, halo_prem_b, attr, cat_gm_pct,
    units_per_basket_b=1.35,
):
    gross_rev_b = annual_units_b * realized_price_b
    gross_gm_b = annual_units_b * (realized_price_b - cost_b)
    cannib_gm = (gross_rev_b * kappa_b) * peer_b_gm_pct
    walkaway_share_a = 1.0 - tau_a
    net_loss_gm_a = gm_a_52w - (rev_a_52w * tau_a) * peer_a_gm_pct
    halo_gm_b = (annual_units_b / max(units_per_basket_b, 1.0)) * halo_prem_b * attr * (1.0 - kappa_b) * cat_gm_pct
    lost_halo_gm_a = baskets_a * halo_prem_a * attr * walkaway_share_a * cat_gm_pct
    return (gross_gm_b - cannib_gm + halo_gm_b) - (net_loss_gm_a + lost_halo_gm_a)


def build_trial_stores_sql(
    fq_sales, fq_stores, fq_articles, c, category_id, end_date_str, has_store_type, has_region_cluster
):
    st_type_col = f"st.{c['store_type']}" if has_store_type else "'ALL'"
    cl_col = f"st.{c['region_cluster']}" if has_region_cluster else "'ALL'"
    st_name_col = f"st.{c['store_name']}" if c.get("store_name") else f"st.{c['store_id']}"
    return f"""
    WITH weekly_store_cat AS (
      SELECT
        s.{c['store_id']} AS store_id,
        DATE_TRUNC(DATE(s.{c['transaction_dt']}), WEEK(MONDAY)) AS wk,
        SUM(s.{c['sku_subtotal']}) AS wk_cat_rev
      FROM {fq_sales} s
      JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
      WHERE s.{c['transaction_dt']} >= TIMESTAMP(DATE_SUB(DATE('{end_date_str}'), INTERVAL 364 DAY))
        AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD(DATE('{end_date_str}'), INTERVAL 1 DAY))
        AND a.{c['category_id']} = '{sql_escape(category_id)}'
      GROUP BY 1, 2
    )
    SELECT
      st.{c['store_id']} AS store_id,
      {st_name_col} AS store_name,
      {st_type_col} AS store_type,
      {cl_col} AS region_cluster,
      ROUND(SUM(w.wk_cat_rev), 2) AS cat_rev_52w,
      ROUND(AVG(w.wk_cat_rev), 2) AS avg_wk_cat_rev,
      ROUND(STDDEV_SAMP(w.wk_cat_rev), 2) AS std_wk_cat_rev
    FROM weekly_store_cat w
    JOIN {fq_stores} st ON w.store_id = st.{c['store_id']}
    GROUP BY 1, 2, 3, 4
    ORDER BY 3, 4, cat_rev_52w DESC
    """


def design_matched_pair_trial(
    project, dataset, location, fq_sales, fq_stores, fq_articles, c,
    category_id, end_date_str, has_store_type, has_region_cluster, n_pairs=15, seed=42,
    preloaded_rows=None,
):
    """Build a 1-to-1 matched-pair Test vs. Control store experiment for live A/B validation."""
    if not (has_store_type or has_region_cluster):
        return None
    if preloaded_rows is not None:
        rows = preloaded_rows
    else:
        sql = build_trial_stores_sql(
            fq_sales, fq_stores, fq_articles, c, category_id, end_date_str, has_store_type, has_region_cluster
        )
        rows = run_bq_query(sql, project, location, max_rows=500)
    if len(rows) < 6:
        return None

    # Group stores within (store_type, region_cluster) and form closest adjacent revenue pairs
    by_stratum = {}
    for r in rows:
        key = (r["store_type"], r["region_cluster"])
        by_stratum.setdefault(key, []).append({
            "store_id": r["store_id"],
            "store_name": r["store_name"],
            "store_type": r["store_type"],
            "region_cluster": r["region_cluster"],
            "cat_rev_52w": float(r["cat_rev_52w"] or 0.0),
            "avg_wk_cat_rev": float(r["avg_wk_cat_rev"] or 0.0),
            "std_wk_cat_rev": float(r["std_wk_cat_rev"] or 0.0),
        })

    # Prioritize Hypermarket & Metro strata first (highest early-adopter signal), then Supermarket
    stratum_priority = lambda k: (0 if k[0] == "Hypermarket" else (1 if k[1] == "Metro" else 2), k)
    rng = random.Random(seed)
    pairs = []
    for key in sorted(by_stratum.keys(), key=stratum_priority):
        grp = sorted(by_stratum[key], key=lambda x: x["cat_rev_52w"], reverse=True)
        for i in range(0, len(grp) - 1, 2):
            a_st, b_st = grp[i], grp[i + 1]
            if rng.random() < 0.5:
                test_st, ctrl_st = a_st, b_st
            else:
                test_st, ctrl_st = b_st, a_st
            pairs.append((test_st, ctrl_st))
            if len(pairs) >= n_pairs:
                break
        if len(pairs) >= n_pairs:
            break

    if not pairs:
        return None

    test_revs = [p[0]["cat_rev_52w"] for p in pairs]
    ctrl_revs = [p[1]["cat_rev_52w"] for p in pairs]
    mean_test = sum(test_revs) / len(test_revs)
    mean_ctrl = sum(ctrl_revs) / len(ctrl_revs)
    imbalance_pct = 100.0 * abs(mean_test - mean_ctrl) / max(0.5 * (mean_test + mean_ctrl), 1.0)

    # Approximate 8-week matched-pair Minimum Detectable Effect (80% power, alpha=0.05 two-sided)
    # Pairing removes ~60% of cross-store variance; 8-week average reduces weekly noise by sqrt(8)
    avg_wk_rev = sum(0.5 * (p[0]["avg_wk_cat_rev"] + p[1]["avg_wk_cat_rev"]) for p in pairs) / len(pairs)
    avg_wk_std = sum(0.5 * (p[0]["std_wk_cat_rev"] + p[1]["std_wk_cat_rev"]) for p in pairs) / len(pairs)
    pair_diff_se = (avg_wk_std * math.sqrt(2.0 * 0.40) / math.sqrt(8.0)) / math.sqrt(len(pairs))
    mde_8wk_pct = 100.0 * (2.8 * pair_diff_se) / max(avg_wk_rev, 1.0)

    return {
        "methodology": "1-to-1 matched-pair store cluster experiment (within store_type x region_cluster, balanced on 52W category sales)",
        "recommended_duration_weeks": 8,
        "paired_stores_per_arm": len(pairs),
        "test_arm_mean_52w_cat_rev_aud": round(mean_test, 2),
        "control_arm_mean_52w_cat_rev_aud": round(mean_ctrl, 2),
        "pre_period_balance_gap_pct": round(imbalance_pct, 2),
        "est_mde_8wk_category_lift_pct_80pct_power": round(mde_8wk_pct, 2),
        "sample_matched_pairs": [
            {
                "stratum": f"{t['store_type']} / {t['region_cluster']}",
                "test_store": f"{t['store_id']} ({t['store_name']})",
                "control_store": f"{ctrl['store_id']} ({ctrl['store_name']})",
                "test_52w_cat_rev_aud": t["cat_rev_52w"],
                "control_52w_cat_rev_aud": ctrl["cat_rev_52w"],
            }
            for t, ctrl in pairs[:8]
        ],
    }


def main():
    parser = argparse.ArgumentParser(description="Simulate swapping incumbent SKU A for candidate NPD SKU B")
    parser.add_argument("--project", default=os.environ.get("BQ_PROJECT_ID", "your-gcp-project-id"))
    parser.add_argument("--dataset", default=os.environ.get("BQ_DATASET", "retail_range_review"))
    parser.add_argument("--location", default=os.environ.get("BQ_LOCATION", "us-central1"))
    parser.add_argument("--schema-map", default=None, help="Optional JSON file mapping custom retailer table/column names")
    parser.add_argument("--sku-a", required=True, help="Incumbent ACTIVE sku_nbr (e.g. SKU100118)")
    parser.add_argument("--sku-b", required=True, help="Candidate NPD sku_nbr (e.g. NPD900001)")
    parser.add_argument("--facings-b", type=int, default=None, help="Planned facings for B (defaults to A's avg facings)")
    parser.add_argument("--momentum-mult", type=float, default=1.08, help="External local+overseas market momentum multiplier (e.g. 0.90-1.22)")
    parser.add_argument("--llm-priors-json", default=None, help="Optional JSON of structured LLM semantic/merchant judgments per SKU (commercial_fit_mult, differentiation_score, protect_from_delist, reject_candidate, rationale)")
    parser.add_argument("--data-dir", default=None, help="Offline MCP/connector mode: directory holding pre-fetched BigQuery result files. If files are missing, writes DECLARE-free SQL files and exits 0 with a NEED_DATA manifest.")
    parser.add_argument("--emit-sql", action="store_true", help="Force-emit DECLARE-free SQL files for the current stage into --data-dir (or /tmp/npd_swap_data) without executing BigQuery.")
    parser.add_argument("--trial-pairs", type=int, default=15, help="Matched store pairs per arm for A/B trial design")
    parser.add_argument("--trials", type=int, default=1000, help="Monte Carlo trials")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    validate_ident(args.project, "project")
    validate_ident(args.dataset, "dataset")
    tables, c = load_schema_map(args.schema_map)
    llm_priors = {}
    if args.llm_priors_json:
        with open(args.llm_priors_json, "r", encoding="utf-8") as f:
            raw_p = json.load(f)
        llm_priors = raw_p.get("skus", raw_p) if isinstance(raw_p, dict) else {}

    fq_articles = f"`{args.project}.{args.dataset}.{tables['articles']}`"
    fq_stores = f"`{args.project}.{args.dataset}.{tables['stores']}`"
    fq_ranging = f"`{args.project}.{args.dataset}.{tables['ranging']}`"
    fq_sales = f"`{args.project}.{args.dataset}.{tables['sales']}`"

    sku_a = sql_escape(args.sku_a)
    sku_b = sql_escape(args.sku_b)

    data_dir = args.data_dir or ("/tmp/npd_swap_data" if args.emit_sql else None)
    discovery_queries = [
        ("schema", build_schema_sql(args.project, args.dataset)),
        ("date_bounds", build_date_bounds_sql(fq_sales, c)),
        ("meta", build_meta_sql(fq_articles, c, sku_a, sku_b)),
    ]

    if data_dir:
        missing_disc = [(n, q) for n, q in discovery_queries if not find_data_file(data_dir, n)]
        if missing_disc:
            emit_need_data(data_dir, "discovery", missing_disc)
        schema = parse_schema_rows(load_table_rows(find_data_file(data_dir, "schema")))
        end_rows = load_table_rows(find_data_file(data_dir, "date_bounds"))
        raw_meta_rows = load_table_rows(find_data_file(data_dir, "meta"))
    else:
        try:
            schema = introspect_schema(args.project, args.dataset, args.location)
            end_rows = run_bq_query(build_date_bounds_sql(fq_sales, c), args.project, args.location, max_rows=5)
            raw_meta_rows = run_bq_query(build_meta_sql(fq_articles, c, sku_a, sku_b), args.project, args.location)
        except BqUnavailableError as exc:
            emit_need_data("/tmp/npd_swap_data", "discovery", discovery_queries, reason=str(exc))

    art_cols = schema.get(tables["articles"], set())
    store_cols = schema.get(tables["stores"], set())
    rng_cols = schema.get(tables["ranging"], set())
    sales_cols = schema.get(tables["sales"], set())
    if not art_cols or not sales_cols or not rng_cols:
        raise RuntimeError(
            f"Missing core tables in {args.project}.{args.dataset}. Found: {sorted(schema.keys())}. "
            "Use --schema-map for custom retailer table names."
        )

    has_basket = (c["basket_key"] in sales_cols) and (c["transaction_total"] in sales_cols)
    has_loyalty = c["loyalty_member_id"] in sales_cols
    has_is_promo = c["is_promo"] in sales_cols
    has_store_type = bool(store_cols) and (c["store_type"] in store_cols)
    has_region_cluster = bool(store_cols) and (c["region_cluster"] in store_cols)
    has_oos_days_13w = c["oos_days_13w"] in rng_cols
    has_article_status = c["article_status"] in art_cols
    has_shelf_life = c["shelf_life_days"] in art_cols
    has_vendor_funding = c["vendor_funding_pct"] in art_cols
    has_dim_x = c["sku_dim_x"] in art_cols
    has_volume = c["sku_volume"] in art_cols
    has_cold = c["is_cold_chain"] in art_cols
    has_pl = c["is_private_label"] in art_cols
    has_case_pack = c["case_pack_qty"] in art_cols
    has_default_facings = c["default_facings"] in art_cols
    has_supplier = (c["supplier_id"] in art_cols) and (c["supplier_name"] in art_cols)
    has_brand = c["brand_name"] in art_cols

    if not end_rows or not end_rows[0].get("end_date"):
        raise RuntimeError("No transaction rows found in sales table (missing end_date).")
    end_date_str = str(end_rows[0]["end_date"])[:10]
    ts_filter_52w = (
        f"s.{c['transaction_dt']} >= TIMESTAMP(DATE_SUB(DATE('{end_date_str}'), INTERVAL 364 DAY)) "
        f"AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD(DATE('{end_date_str}'), INTERVAL 1 DAY))"
    )

    meta_rows = {}
    for raw_r in raw_meta_rows:
        norm = normalize_article_meta(raw_r, c)
        if norm["sku_nbr"]:
            meta_rows[norm["sku_nbr"]] = norm
    if args.sku_a not in meta_rows:
        raise ValueError(f"Incumbent SKU '{args.sku_a}' not found in {tables['articles']}.")
    if args.sku_b not in meta_rows:
        raise ValueError(f"Candidate SKU '{args.sku_b}' not found in {tables['articles']}.")

    art_a = meta_rows[args.sku_a]
    art_b = meta_rows[args.sku_b]

    # 2. Fetch Product A empirical performance, OOS history, loyalty repeat,
    #    deduplicated trip-mission stratified halo, and surviving segment peer margin & vendor funding
    baskets_expr = f"COUNT(DISTINCT s.{c['basket_key']})" if has_basket else "COUNT(*)"
    promo_expr = f"SAFE_DIVIDE(SUM(IF(s.{c['is_promo']}, s.{c['sku_subtotal']}, 0)), SUM(s.{c['sku_subtotal']}))" if has_is_promo else "0.0"
    other_bask_expr = f"(s.{c['transaction_total']} - s.{c['sku_subtotal']})" if has_basket else "0.0"
    stratum_join = f"LEFT JOIN {fq_stores} st ON s.{c['store_id']} = st.{c['store_id']}" if has_store_type else ""
    base_stratum_prefix = f"CONCAT(COALESCE(st.{c['store_type']}, 'ALL'), '_', IF(EXTRACT(DAYOFWEEK FROM s.{c['transaction_dt']}) IN (1, 7), 'WKND', 'WKDAY'))" if has_store_type else "IF(EXTRACT(DAYOFWEEK FROM s.{c['transaction_dt']}) IN (1, 7), 'WKND', 'WKDAY')"
    active_filter = f"AND a.{c['article_status']} = 'ACTIVE'" if has_article_status else ""
    oos_13w_expr = (
        f"AVG(IF({c['ranging_status']} IN ('RA', 'LOW', 'OOS'), CAST({c['oos_days_13w']} AS FLOAT64), NULL))"
        if has_oos_days_13w else "CAST(NULL AS FLOAT64)"
    )
    non_promo_halo_filter = f"AND NOT COALESCE(s.{c['is_promo']}, FALSE)" if has_is_promo else ""
    vf_col_expr = f"COALESCE(a.{c['vendor_funding_pct']}, 0.0)" if has_vendor_funding else "0.0"

    if has_loyalty:
        loyalty_cte = f"""
        loyalty_a AS (
          SELECT
            COUNT(DISTINCT loyalty_member_id) AS unique_members,
            COUNTIF(trips >= 2) AS repeat_members
          FROM (
            SELECT s.{c['loyalty_member_id']} AS loyalty_member_id, {baskets_expr} AS trips
            FROM sales_window s
            WHERE s.{c['sku_nbr']} = '{sku_a}'
              AND s.{c['loyalty_member_id']} IS NOT NULL AND s.{c['loyalty_member_id']} != ''
            GROUP BY 1
          )
        ),"""
    else:
        loyalty_cte = "loyalty_a AS (SELECT 0 AS unique_members, 0 AS repeat_members),"

    if has_basket:
        basket_size_cte = f"""
        basket_tiers AS (
          SELECT
            s.{c['basket_key']} AS basket_key,
            CASE
              WHEN COUNT(*) <= 2 THEN 'TOP_UP'
              WHEN COUNT(*) <= 4 THEN 'MEDIUM'
              ELSE 'WEEKLY_SHOP'
            END AS trip_tier
          FROM {fq_sales} s
          WHERE {ts_filter_52w}
          GROUP BY 1
        ),"""
        bt_join = f"LEFT JOIN basket_tiers bt ON s.{c['basket_key']} = bt.basket_key"
        stratum_key_expr = f"CONCAT({base_stratum_prefix}, '_', COALESCE(bt.trip_tier, 'MEDIUM'))"
    else:
        basket_size_cte = ""
        bt_join = ""
        stratum_key_expr = base_stratum_prefix

    incumbent_sql = f"""
    WITH
    {basket_size_cte}
    ranging_a AS (
      SELECT
        COUNTIF({c['ranging_status']} IN ('RA', 'LOW', 'OOS')) AS ranged_stores,
        COUNTIF({c['ranging_status']} = 'OOS') AS oos_stores,
        AVG(IF({c['current_facings']} > 0, {c['current_facings']}, NULL)) AS avg_facings,
        SUM({c['soh']}) AS total_soh,
        {oos_13w_expr} AS avg_oos_days_13w
      FROM {fq_ranging}
      WHERE {c['sku_nbr']} = '{sku_a}'
    ),
    sales_window AS (
      SELECT s.*, {stratum_key_expr} AS stratum_key, {other_bask_expr} AS other_basket_val
      FROM {fq_sales} s
      {stratum_join}
      {bt_join}
      WHERE {ts_filter_52w}
    ),
    -- Deduplicate to 1 row per (basket_key, stratum_key) for category baseline so large baskets are not overweighted
    stratum_cat_baskets AS (
      SELECT
        {f"s.{c['basket_key']}" if has_basket else "CAST(ROW_NUMBER() OVER() AS STRING)"} AS bkey,
        ANY_VALUE(s.stratum_key) AS stratum_key,
        AVG(s.other_basket_val) AS basket_other_val
      FROM sales_window s
      JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
      WHERE a.{c['category_id']} = '{sql_escape(art_a['category_id'])}'
        {non_promo_halo_filter}
      GROUP BY 1
    ),
    stratum_cat_base AS (
      SELECT stratum_key, AVG(basket_other_val) AS stratum_cat_other_basket
      FROM stratum_cat_baskets
      GROUP BY stratum_key
    ),
    sku_a_sales AS (
      SELECT
        SUM(s.{c['sku_subtotal']}) AS rev_52w,
        SUM(s.{c['gross_margin']}) AS gm_52w,
        SUM(s.{c['sku_units_sold']}) AS units_52w,
        {baskets_expr} AS baskets_52w,
        AVG(s.other_basket_val) AS avg_other_basket_with_a,
        AVG(IF({f"NOT COALESCE(s.{c['is_promo']}, FALSE)" if has_is_promo else "TRUE"},
               s.other_basket_val - COALESCE(scb.stratum_cat_other_basket, s.other_basket_val),
               NULL)) AS stratified_halo_prem_a,
        {promo_expr} AS promo_share
      FROM sales_window s
      LEFT JOIN stratum_cat_base scb USING (stratum_key)
      WHERE s.{c['sku_nbr']} = '{sku_a}'
    ),
    {loyalty_cte}
    cat_baseline AS (
      SELECT
        AVG(s.other_basket_val) AS avg_other_basket_cat,
        SAFE_DIVIDE(SUM(s.{c['gross_margin']}), SUM(s.{c['sku_subtotal']})) AS cat_avg_gm_pct
      FROM sales_window s
      JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
      WHERE a.{c['category_id']} = '{sql_escape(art_a['category_id'])}'
    ),
    seg_peers_a AS (
      SELECT
        COUNT(DISTINCT a.{c['sku_nbr']}) AS seg_peer_count_a,
        SAFE_DIVIDE(SUM(s.{c['gross_margin']}), SUM(s.{c['sku_subtotal']})) AS peer_a_gm_pct,
        SAFE_DIVIDE(SUM(s.{c['sku_units_sold']} * a.{c['unit_cost']} * {vf_col_expr}), SUM(s.{c['sku_subtotal']})) AS peer_a_vf_rev_ratio
      FROM sales_window s
      JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
      WHERE a.{c['segment_id']} = '{sql_escape(art_a['segment_id'])}'
        {active_filter}
        AND a.{c['sku_nbr']} != '{sku_a}'
    )
    SELECT
      r.ranged_stores, r.oos_stores, r.avg_facings, r.total_soh, r.avg_oos_days_13w,
      COALESCE(sa.rev_52w, 0) AS rev_52w,
      COALESCE(sa.gm_52w, 0) AS gm_52w,
      COALESCE(sa.units_52w, 0) AS units_52w,
      COALESCE(sa.baskets_52w, 0) AS baskets_52w,
      COALESCE(sa.avg_other_basket_with_a, 0) AS avg_other_basket_with_a,
      COALESCE(sa.stratified_halo_prem_a, 0) AS stratified_halo_prem_a,
      COALESCE(sa.promo_share, 0) AS promo_share,
      COALESCE(la.unique_members, 0) AS unique_members,
      COALESCE(la.repeat_members, 0) AS repeat_members,
      cb.avg_other_basket_cat,
      cb.cat_avg_gm_pct,
      COALESCE(sp.seg_peer_count_a, 10) AS seg_peer_count_a,
      COALESCE(sp.peer_a_gm_pct, cb.cat_avg_gm_pct) AS peer_a_gm_pct,
      COALESCE(sp.peer_a_vf_rev_ratio, 0.0) AS peer_a_vf_rev_ratio
    FROM ranging_a r
    CROSS JOIN sku_a_sales sa
    CROSS JOIN loyalty_a la
    CROSS JOIN cat_baseline cb
    CROSS JOIN seg_peers_a sp
    """

    # 3. Build Top Basket Halo Co-Purchased Partner Categories SQL
    halo_sql = None
    if has_basket:
        halo_sql = f"""
        WITH sales_52w AS (
          SELECT s.{c['basket_key']} AS basket_key, s.{c['sku_nbr']} AS sku_nbr,
                 s.{c['gross_margin']} AS gross_margin, a.{c['category_name']} AS category_name
          FROM {fq_sales} s
          JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
          WHERE {ts_filter_52w}
        ),
        tot AS (SELECT COUNT(DISTINCT basket_key) AS n_baskets FROM sales_52w),
        a_baskets AS (SELECT DISTINCT basket_key FROM sales_52w WHERE sku_nbr = '{sku_a}'),
        n_a AS (SELECT COUNT(*) AS cnt FROM a_baskets),
        cat_prob AS (
          SELECT category_name, COUNT(DISTINCT basket_key) AS cat_baskets
          FROM sales_52w
          GROUP BY category_name
        ),
        co AS (
          SELECT s.category_name, COUNT(DISTINCT s.basket_key) AS co_baskets, SUM(s.gross_margin) AS co_gm
          FROM sales_52w s
          JOIN a_baskets ab USING (basket_key)
          WHERE s.sku_nbr != '{sku_a}'
          GROUP BY s.category_name
        )
        SELECT
          co.category_name,
          co.co_baskets,
          ROUND(SAFE_DIVIDE(co.co_baskets, n_a.cnt), 3) AS confidence,
          ROUND(SAFE_DIVIDE(SAFE_DIVIDE(co.co_baskets, n_a.cnt), SAFE_DIVIDE(cp.cat_baskets, tot.n_baskets)), 2) AS lift,
          ROUND(co.co_gm, 2) AS co_gm_aud
        FROM co
        JOIN cat_prob cp USING (category_name)
        CROSS JOIN n_a CROSS JOIN tot
        ORDER BY lift DESC, co_baskets DESC
        LIMIT 5
        """

    # 4. Build Active Analog Candidates SQL for Product B (auto-scales ranged_stores floor for any chain size)
    analogs_sql = f"""
    WITH
    {basket_size_cte}
    ranging AS (
      SELECT
        {c['sku_nbr']} AS sku_nbr,
        COUNTIF({c['ranging_status']} IN ('RA', 'LOW', 'OOS')) AS ranged_stores,
        AVG(IF({c['current_facings']} > 0, {c['current_facings']}, NULL)) AS avg_facings
      FROM {fq_ranging}
      GROUP BY 1
    ),
    sales_win AS (
      SELECT s.{c['sku_nbr']} AS sku_nbr, s.{c['sku_units_sold']} AS units,
             s.{c['sku_subtotal']} AS rev, s.{c['gross_margin']} AS gm,
             {f"s.{c['basket_key']}" if has_basket else "CAST(ROW_NUMBER() OVER() AS STRING)"} AS basket_key,
             {f"COALESCE(s.{c['is_promo']}, FALSE)" if has_is_promo else "FALSE"} AS is_promo,
             {stratum_key_expr} AS stratum_key, {other_bask_expr} AS other_basket_val
      FROM {fq_sales} s
      {stratum_join}
      {bt_join}
      WHERE {ts_filter_52w}
    ),
    stratum_cat_baskets AS (
      SELECT sw.basket_key, ANY_VALUE(sw.stratum_key) AS stratum_key, AVG(sw.other_basket_val) AS basket_other_val
      FROM sales_win sw
      JOIN {fq_articles} a ON sw.sku_nbr = a.{c['sku_nbr']}
      WHERE a.{c['category_id']} = '{sql_escape(art_b['category_id'])}'
        AND NOT sw.is_promo
      GROUP BY 1
    ),
    stratum_cat AS (
      SELECT stratum_key, AVG(basket_other_val) AS stratum_cat_other
      FROM stratum_cat_baskets
      GROUP BY stratum_key
    ),
    s52 AS (
      SELECT
        sw.sku_nbr,
        SUM(sw.units) AS units_52w,
        SUM(sw.rev) AS rev_52w,
        SUM(sw.gm) AS gm_52w,
        COUNT(DISTINCT sw.basket_key) AS baskets_52w,
        AVG(IF(NOT sw.is_promo, sw.other_basket_val - COALESCE(sc.stratum_cat_other, sw.other_basket_val), NULL)) AS stratified_halo_prem
      FROM sales_win sw
      LEFT JOIN stratum_cat sc USING (stratum_key)
      GROUP BY sw.sku_nbr
    )
    SELECT
      a.{c['sku_nbr']} AS sku_nbr,
      a.{c['sku_name']} AS sku_name,
      a.{c['subcategory_id']} AS subcategory_id,
      a.{c['segment_id']} AS segment_id,
      {f"a.{c['brand_name']}" if has_brand else "'Unknown'"} AS brand_name,
      {f"a.{c['is_private_label']}" if has_pl else "FALSE"} AS is_private_label,
      {f"a.{c['is_cold_chain']}" if has_cold else "FALSE"} AS is_cold_chain,
      a.{c['price']} AS price,
      a.{c['unit_cost']} AS unit_cost,
      a.{c['gross_margin_pct']} AS gross_margin_pct,
      {vf_col_expr} AS vendor_funding_pct,
      {f"a.{c['sku_volume']}" if has_volume else "500.0"} AS sku_volume,
      r.ranged_stores,
      r.avg_facings,
      COALESCE(s52.units_52w, 0) AS units_52w,
      COALESCE(s52.rev_52w, 0) AS rev_52w,
      COALESCE(s52.gm_52w, 0) AS gm_52w,
      COALESCE(s52.baskets_52w, 0) AS baskets_52w,
      COALESCE(s52.stratified_halo_prem, 0) AS stratified_halo_prem
    FROM {fq_articles} a
    JOIN ranging r ON a.{c['sku_nbr']} = r.sku_nbr
    LEFT JOIN s52 ON a.{c['sku_nbr']} = s52.sku_nbr
    WHERE a.{c['category_id']} = '{sql_escape(art_b['category_id'])}'
      {active_filter}
      AND r.ranged_stores >= GREATEST(1, LEAST(20, CAST(FLOOR(0.25 * (SELECT MAX(ranged_stores) FROM ranging)) AS INT64)))
      AND a.{c['sku_nbr']} != '{sku_a}'
    """

    # 5. Build Matched-Pair Store Trial SQL (optional when store_type or region_cluster exists)
    trial_sql = None
    if has_store_type or has_region_cluster:
        trial_sql = build_trial_stores_sql(
            fq_sales, fq_stores, fq_articles, c, art_b["category_id"], end_date_str, has_store_type, has_region_cluster
        )

    # Execute or load Stage 2 queries together (all run in parallel in MCP mode)
    trial_preloaded = None
    if data_dir:
        extract_queries = [("incumbent", incumbent_sql), ("analog_pool", analogs_sql)]
        if halo_sql:
            extract_queries.append(("halo_partners", halo_sql))
        if trial_sql:
            extract_queries.append(("trial_stores", trial_sql))
        missing_ext = (
            extract_queries if args.emit_sql
            else [(n, q) for n, q in extract_queries if not find_data_file(data_dir, n)]
        )
        if missing_ext:
            emit_need_data(data_dir, "extract", missing_ext)
        inc_rows = load_table_rows(find_data_file(data_dir, "incumbent"))
        if not inc_rows:
            raise RuntimeError(f"Empty incumbent result for SKU '{args.sku_a}'.")
        inc = inc_rows[0]
        halo_partners = load_table_rows(find_data_file(data_dir, "halo_partners")) if halo_sql else []
        analog_pool = load_table_rows(find_data_file(data_dir, "analog_pool"))
        trial_preloaded = load_table_rows(find_data_file(data_dir, "trial_stores")) if trial_sql else None
    else:
        inc_rows = run_bq_query(incumbent_sql, args.project, args.location)
        if not inc_rows:
            raise RuntimeError(f"Empty incumbent result for SKU '{args.sku_a}'.")
        inc = inc_rows[0]
        halo_partners = run_bq_query(halo_sql, args.project, args.location) if halo_sql else []
        analog_pool = run_bq_query(analogs_sql, args.project, args.location)

    price_b = float(art_b["price"])
    cost_b = float(art_b["unit_cost"])
    vol_b = float(art_b["sku_volume"])
    pl_b = str(art_b["is_private_label"]).lower() == "true"
    cold_b = str(art_b["is_cold_chain"]).lower() == "true"

    seg_peer_count_b = sum(1 for row in analog_pool if row["segment_id"] == art_b["segment_id"])

    scored = []
    for row in analog_pool:
        sim = 0.0
        if row["segment_id"] == art_b["segment_id"]:
            sim += 0.40
        elif row["subcategory_id"] == art_b["subcategory_id"]:
            sim += 0.25
        else:
            sim += 0.05
        p_i = float(row["price"])
        sim += 0.20 * max(0.0, 1.0 - abs(price_b - p_i) / max(price_b, p_i, 0.01))
        v_i = float(row["sku_volume"])
        sim += 0.15 * max(0.0, 1.0 - abs(vol_b - v_i) / max(vol_b, v_i, 1.0))
        cold_i = str(row["is_cold_chain"]).lower() == "true"
        sim += 0.10 if cold_i == cold_b else 0.0
        pl_i = str(row["is_private_label"]).lower() == "true"
        if row["brand_name"] == art_b["brand_name"]:
            sim += 0.15
        elif pl_i == pl_b:
            sim += 0.10
        ranged_i = max(1, int(float(row["ranged_stores"] or 1)))
        units_i = float(row["units_52w"])
        rev_i = float(row["rev_52w"])
        gm_i = float(row["gm_52w"])
        bask_i = max(1.0, float(row["baskets_52w"]))
        ros_i = units_i / (ranged_i * 52.0)
        realized_ratio_i = (rev_i / (units_i * p_i)) if (units_i > 0 and p_i > 0) else 0.94
        realized_ratio_i = min(1.00, max(0.75, realized_ratio_i))
        realized_gm_pct_i = (gm_i / rev_i) if rev_i > 0 else float(row["gross_margin_pct"])
        vf_rev_ratio_i = (units_i * float(row["unit_cost"]) * float(row["vendor_funding_pct"]) / rev_i) if rev_i > 0 else 0.0
        scored.append({
            "sku_nbr": row["sku_nbr"],
            "sku_name": row["sku_name"],
            "similarity": round(sim, 3),
            "ros_units_store_wk": ros_i,
            "avg_facings": float(row["avg_facings"] or 1.5),
            "stratified_halo_prem": float(row["stratified_halo_prem"] or 0.0),
            "gm_pct": realized_gm_pct_i,
            "realized_price_ratio": realized_ratio_i,
            "units_per_basket": min(4.0, max(1.0, units_i / bask_i)),
            "vf_rev_ratio": vf_rev_ratio_i,
        })

    scored.sort(key=lambda x: x["similarity"], reverse=True)
    top_analogs = scored[:12]
    if not top_analogs:
        raise ValueError(f"No ACTIVE analog SKUs found in category '{art_b['category_id']}' for '{args.sku_b}'.")

    w_sum = sum(x["similarity"] for x in top_analogs)
    analog_ros_mean = sum(x["similarity"] * x["ros_units_store_wk"] for x in top_analogs) / max(w_sum, 1e-9)
    analog_ros_var = sum(x["similarity"] * ((x["ros_units_store_wk"] - analog_ros_mean) ** 2) for x in top_analogs) / max(w_sum, 1e-9)
    # Honest empirical dispersion across analogs (no arbitrary downward shrinkage)
    analog_ros_std = min(analog_ros_mean * 0.65, max(math.sqrt(analog_ros_var), analog_ros_mean * 0.22))
    analog_avg_facings = sum(x["similarity"] * x["avg_facings"] for x in top_analogs) / max(w_sum, 1e-9)
    analog_halo_prem = max(0.0, sum(x["similarity"] * x["stratified_halo_prem"] for x in top_analogs) / max(w_sum, 1e-9))
    peer_b_gm_pct = sum(x["similarity"] * x["gm_pct"] for x in top_analogs) / max(w_sum, 1e-9)
    peer_b_vf_rev_ratio = sum(x["similarity"] * x["vf_rev_ratio"] for x in top_analogs) / max(w_sum, 1e-9)
    analog_realized_ratio = sum(x["similarity"] * x["realized_price_ratio"] for x in top_analogs) / max(w_sum, 1e-9)
    analog_units_per_basket = sum(x["similarity"] * x["units_per_basket"] for x in top_analogs) / max(w_sum, 1e-9)
    top3_sim = sum(x["similarity"] for x in top_analogs[:3]) / max(len(top_analogs[:3]), 1)

    ranged_a = max(1, int(float(inc["ranged_stores"] or 80)))
    facings_a = float(inc["avg_facings"] or float(art_a["default_facings"]))
    facings_b = float(args.facings_b) if args.facings_b is not None else facings_a

    # Product A historical OOS de-censoring so stockout-starved SKUs are not unfairly delisted
    avg_oos_13w_a = float(inc["avg_oos_days_13w"]) if inc.get("avg_oos_days_13w") is not None else None
    if avg_oos_13w_a is not None and avg_oos_13w_a > 0:
        oos_recovery_a = min(1.25, 91.0 / max(55.0, 91.0 - avg_oos_13w_a))
    else:
        oos_recovery_a = 1.0

    rev_a_52w = float(inc["rev_52w"]) * oos_recovery_a
    gm_a_52w = float(inc["gm_52w"]) * oos_recovery_a
    units_a_52w = float(inc["units_52w"]) * oos_recovery_a
    promo_share_a = float(inc["promo_share"] or 0.0)
    ros_a = units_a_52w / (ranged_a * 52.0)
    baskets_a = float(inc["baskets_52w"]) * oos_recovery_a
    unique_mem_a = int(float(inc.get("unique_members") or 0))
    repeat_mem_a = int(float(inc.get("repeat_members") or 0))
    repeat_rate_a = repeat_mem_a / unique_mem_a if unique_mem_a > 0 else 0.15

    other_bask_a = float(inc["avg_other_basket_with_a"])
    other_bask_cat = float(inc["avg_other_basket_cat"] or 0.0)
    cat_gm_pct = float(inc["cat_avg_gm_pct"] or 0.35)
    peer_a_gm_pct = float(inc.get("peer_a_gm_pct") or cat_gm_pct)
    peer_a_vf_rev_ratio = float(inc.get("peer_a_vf_rev_ratio") or 0.0)
    seg_peer_count_a = max(1, int(float(inc.get("seg_peer_count_a") or 10)))

    halo_prem_a = max(0.0, float(inc["stratified_halo_prem_a"])) if has_basket else 0.0
    halo_prem_b = analog_halo_prem if has_basket else 0.0

    # Density- & similarity-informed structural priors (Kök & Fisher 2007),
    # optionally refined by structured LLM semantic/merchant judgment (--llm-priors-json)
    prior_a = llm_priors.get(args.sku_a, {}) if isinstance(llm_priors, dict) else {}
    prior_b = llm_priors.get(args.sku_b, {}) if isinstance(llm_priors, dict) else {}

    crowd_bonus_a = min(0.10, 0.04 * math.log1p(seg_peer_count_a / 8.0))
    base_transfer_a = max(0.32, min(0.84, 0.72 + crowd_bonus_a - 0.50 * repeat_rate_a))
    if prior_a.get("transferability_override") is not None:
        base_transfer_a = max(0.20, min(0.88, float(prior_a["transferability_override"])))

    crowd_cannib_b = min(0.14, 0.05 * math.log1p(seg_peer_count_b / 8.0))
    sim_cannib_b = 0.22 * max(0.0, top3_sim - 0.50)
    same_seg_bump = 0.05 if art_b["segment_id"] == art_a["segment_id"] else 0.0
    base_cannib_b = max(0.28, min(0.76, 0.34 + crowd_cannib_b + sim_cannib_b + same_seg_bump))
    if prior_b.get("differentiation_score") is not None:
        # differentiation_score in [0, 1]: 1.0 = genuine whitespace (-14 pts cannib), 0.0 = me-too (+12 pts)
        diff_s = max(0.0, min(1.0, float(prior_b["differentiation_score"])))
        base_cannib_b = max(0.22, min(0.80, base_cannib_b + (0.5 - diff_s) * 0.26))
    if prior_b.get("cannibalization_override") is not None:
        base_cannib_b = max(0.20, min(0.85, float(prior_b["cannibalization_override"])))

    eff_momentum_mult = args.momentum_mult
    if prior_b.get("commercial_fit_mult") is not None:
        eff_momentum_mult = max(0.40, min(1.40, float(prior_b["commercial_fit_mult"])))

    llm_reject_b = bool(prior_b.get("reject_candidate", False))
    llm_protect_a = bool(prior_a.get("protect_from_delist", False))

    # 5. Run 1,000-trial Correlated-Factor Monte Carlo simulation
    #    Latent commercial-fit shock z couples velocity, realized promo price, and cannibalization
    rng = random.Random(args.seed)
    net_rev_trials, net_gm_trials, gross_rev_b_trials, gross_gm_b_trials, units_b_trials = [], [], [], [], []
    gm_trial_records = []

    for _ in range(args.trials):
        z_fit = rng.gauss(0.0, 1.0)
        ros_shock = 0.70 * z_fit + 0.714 * rng.gauss(0.0, 1.0)
        ros_draw = max(0.05, analog_ros_mean + analog_ros_std * ros_shock)
        mom_draw = rng.triangular(eff_momentum_mult * 0.88, eff_momentum_mult * 1.12, eff_momentum_mult)
        beta = rng.uniform(0.14, 0.22)
        space_mult = (facings_b / max(analog_avg_facings, 0.5)) ** beta
        maturity_mult = rng.uniform(0.86, 1.04)

        annual_units_b = ros_draw * mom_draw * space_mult * maturity_mult * ranged_a * 52.0
        # Promo-parity realized pricing correlated with commercial fit (slower turn => heavier promo support)
        price_ratio_draw = min(0.995, max(0.76, analog_realized_ratio + 0.025 * z_fit + rng.gauss(0.0, 0.02)))
        realized_price_b = price_b * price_ratio_draw
        gross_rev_b = annual_units_b * realized_price_b
        gross_gm_b = annual_units_b * (realized_price_b - cost_b)

        # Lower differentiation (negative z_fit) correlates with higher cannibalization
        kappa_b = min(0.84, max(0.20, base_cannib_b - 0.04 * z_fit + rng.gauss(0.0, 0.08)))
        cannib_rev = gross_rev_b * kappa_b
        cannib_gm = cannib_rev * peer_b_gm_pct

        tau_a = min(0.88, max(0.22, rng.gauss(base_transfer_a, 0.09)))
        walkaway_share_a = 1.0 - tau_a
        walkaway_rev_a = rev_a_52w * walkaway_share_a
        transferred_gm_saved = (rev_a_52w * tau_a) * peer_a_gm_pct
        net_loss_gm_a = gm_a_52w - transferred_gm_saved

        attr = rng.uniform(0.06, 0.12)
        est_baskets_b = annual_units_b / analog_units_per_basket
        halo_rev_b = est_baskets_b * halo_prem_b * attr * (1.0 - kappa_b)
        halo_gm_b = halo_rev_b * cat_gm_pct
        lost_halo_rev_a = baskets_a * halo_prem_a * attr * walkaway_share_a
        lost_halo_gm_a = lost_halo_rev_a * cat_gm_pct

        net_rev = (gross_rev_b - cannib_rev + halo_rev_b) - (walkaway_rev_a + lost_halo_rev_a)
        net_gm = (gross_gm_b - cannib_gm + halo_gm_b) - (net_loss_gm_a + lost_halo_gm_a)

        units_b_trials.append(annual_units_b)
        gross_rev_b_trials.append(gross_rev_b)
        gross_gm_b_trials.append(gross_gm_b)
        net_rev_trials.append(net_rev)
        net_gm_trials.append(net_gm)
        gm_trial_records.append((
            net_gm,
            {
                "gross_gm_b": gross_gm_b,
                "cannib_peer_gm": -cannib_gm,
                "halo_gm_b": halo_gm_b,
                "walkaway_gm_a": -net_loss_gm_a,
                "lost_halo_gm_a": -lost_halo_gm_a,
            },
        ))

    gm_trial_records.sort(key=lambda item: item[0])
    median_idx = max(0, min(len(gm_trial_records) - 1, int(round(0.50 * (len(gm_trial_records) - 1)))))
    median_waterfall = gm_trial_records[median_idx][1]

    prob_pos_gm = sum(1 for x in net_gm_trials if x > 0) / len(net_gm_trials)
    prob_pos_rev = sum(1 for x in net_rev_trials if x > 0) / len(net_rev_trials)

    # 6. Causal Sensitivity Stress Grid + Exact Break-Even Causal Frontier (Zero Halo)
    det_units_b = analog_ros_mean * eff_momentum_mult * ((facings_b / max(analog_avg_facings, 0.5)) ** 0.18) * 0.95 * ranged_a * 52.0
    det_price_b = price_b * analog_realized_ratio
    det_gross_rev_b = det_units_b * det_price_b
    det_gross_gm_b = det_units_b * (det_price_b - cost_b)
    det_net_loss_a = gm_a_52w - (rev_a_52w * base_transfer_a) * peer_a_gm_pct

    # Break-even kappa_B* (under Zero Halo, holding tau_A at base)
    if det_gross_rev_b * peer_b_gm_pct > 1e-6:
        breakeven_kappa_b = (det_gross_gm_b - det_net_loss_a) / (det_gross_rev_b * peer_b_gm_pct)
    else:
        breakeven_kappa_b = 0.0

    # Break-even tau_A* (under Zero Halo, holding kappa_B at base)
    det_net_b_gm = det_gross_gm_b - det_gross_rev_b * base_cannib_b * peer_b_gm_pct
    if rev_a_52w * peer_a_gm_pct > 1e-6:
        breakeven_tau_a = (gm_a_52w - det_net_b_gm) / (rev_a_52w * peer_a_gm_pct)
    else:
        breakeven_tau_a = 0.0

    # Break-even Year-1 ROS (units/store/wk) under Zero Halo at base kappa_B & tau_A
    unit_net_contrib_b = (det_price_b - cost_b) - (det_price_b * base_cannib_b * peer_b_gm_pct)
    if unit_net_contrib_b > 1e-6:
        breakeven_ros_b = max(0.0, det_net_loss_a / (unit_net_contrib_b * ranged_a * 52.0))
    else:
        breakeven_ros_b = None

    stress_grid = {
        "base_assumptions": round(deterministic_net_gm(
            det_units_b, det_price_b, cost_b, base_cannib_b, peer_b_gm_pct,
            rev_a_52w, gm_a_52w, base_transfer_a, peer_a_gm_pct,
            baskets_a, halo_prem_a, halo_prem_b, 0.09, cat_gm_pct, analog_units_per_basket
        ), 2),
        "zero_halo": round(deterministic_net_gm(
            det_units_b, det_price_b, cost_b, base_cannib_b, peer_b_gm_pct,
            rev_a_52w, gm_a_52w, base_transfer_a, peer_a_gm_pct,
            baskets_a, 0.0, 0.0, 0.0, cat_gm_pct, analog_units_per_basket
        ), 2),
        "high_cannibalization_plus_15pts": round(deterministic_net_gm(
            det_units_b, det_price_b, cost_b, min(0.88, base_cannib_b + 0.15), peer_b_gm_pct,
            rev_a_52w, gm_a_52w, base_transfer_a, peer_a_gm_pct,
            baskets_a, halo_prem_a, halo_prem_b, 0.09, cat_gm_pct, analog_units_per_basket
        ), 2),
        "low_transfer_minus_15pts": round(deterministic_net_gm(
            det_units_b, det_price_b, cost_b, base_cannib_b, peer_b_gm_pct,
            rev_a_52w, gm_a_52w, max(0.18, base_transfer_a - 0.15), peer_a_gm_pct,
            baskets_a, halo_prem_a, halo_prem_b, 0.09, cat_gm_pct, analog_units_per_basket
        ), 2),
        "pessimistic_combined": round(deterministic_net_gm(
            det_units_b, det_price_b, cost_b, min(0.88, base_cannib_b + 0.10), peer_b_gm_pct,
            rev_a_52w, gm_a_52w, max(0.18, base_transfer_a - 0.10), peer_a_gm_pct,
            baskets_a, 0.0, 0.0, 0.0, cat_gm_pct, analog_units_per_basket
        ), 2),
    }
    robust_under_stress = (
        stress_grid["zero_halo"] > 0
        and stress_grid["high_cannibalization_plus_15pts"] > 0
        and stress_grid["low_transfer_minus_15pts"] > 0
    )

    # Physical, perishable shrink & net-net vendor funding checks (adjusted for cannibalization & transfer)
    width_a = round(float(art_a["sku_dim_x"]) * facings_a, 1)
    width_b = round(float(art_b["sku_dim_x"]) * facings_b, 1)
    cold_a = str(art_a["is_cold_chain"]).lower() == "true"
    cold_blocker = (not cold_a) and cold_b
    base_store_wk_units_b = pct(units_b_trials, 50) / max(ranged_a * 52.0, 1e-6)
    case_turn_wks_b = float(art_b["case_pack_qty"]) / max(base_store_wk_units_b, 0.01)
    shelf_life_b = int(float(art_b["shelf_life_days"])) if art_b.get("shelf_life_days") is not None else None
    shrink_risk_b = (shelf_life_b is not None) and ((case_turn_wks_b * 7.0) > shelf_life_b)

    vf_a = float(art_a.get("vendor_funding_pct") or 0.0)
    vf_b = float(art_b.get("vendor_funding_pct") or 0.0)
    net_vf_b = (det_units_b * cost_b * vf_b) - (det_gross_rev_b * base_cannib_b * peer_b_vf_rev_ratio)
    net_vf_loss_a = (units_a_52w * float(art_a["unit_cost"]) * vf_a) - (rev_a_52w * base_transfer_a * peer_a_vf_rev_ratio)
    net_vendor_funding_delta = round(net_vf_b - net_vf_loss_a, 2)

    base_net_gm = pct(net_gm_trials, 50)
    net_net_commercial_gm = round(base_net_gm + (net_vendor_funding_delta if has_vendor_funding else 0.0), 2)

    if llm_reject_b:
        verdict = "NO-GO — EXCLUDED BY MERCHANT / SEMANTIC REVIEW"
    elif llm_protect_a:
        verdict = "NO-GO — RETAIN PRODUCT A (STRATEGIC / DIETARY ANCHOR PROTECTED)"
    elif cold_blocker:
        verdict = "NO-GO / SPACE BLOCKER (Requires Chilled Cabinet Reallocation)"
    elif shrink_risk_b:
        verdict = "REGIONAL / CLUSTER TRIAL (Perishable Case-Pack Turn Exceeds Shelf Life in Avg Store)"
    elif base_net_gm > 0 and prob_pos_gm >= 0.70 and robust_under_stress:
        verdict = "GO — NATIONAL SWAP"
    elif base_net_gm > 0 and prob_pos_gm >= 0.45:
        verdict = "REGIONAL / CLUSTER TRIAL (Matched-Pair Store Experiment Recommended)"
    else:
        verdict = "NO-GO — RETAIN PRODUCT A (OR SELECT WEAKER DONOR SKU)"

    # Build a legitimate Matched-Pair Store A/B Trial plan whenever trial or causal verification is warranted
    trial_design = design_matched_pair_trial(
        args.project, args.dataset, args.location, fq_sales, fq_stores, fq_articles, c,
        art_b["category_id"], end_date_str, has_store_type, has_region_cluster,
        n_pairs=args.trial_pairs, seed=args.seed, preloaded_rows=trial_preloaded,
    )

    gm_per_cm_wk_a = gm_a_52w / max(ranged_a * width_a * 52.0, 1e-6)
    gm_per_cm_wk_b = pct(gross_gm_b_trials, 50) / max(ranged_a * width_b * 52.0, 1e-6)

    # Zero-jargon buyer summary translating underlying statistics into plain merchandising English
    bk_pct = int(round(100.0 * max(0.0, min(1.0, breakeven_kappa_b))))
    bt_pct = int(round(100.0 * max(0.0, min(1.0, breakeven_tau_a))))
    win_out_of_10 = max(1, min(10, int(round(prob_pos_gm * 10.0))))
    buyer_plain_english = {
        "decision": verdict,
        "profit_outlook": (
            f"{win_out_of_10}-in-10 chance of growing category profit: expected "
            f"{'+' if base_net_gm >= 0 else ''}${base_net_gm:,.0f}/yr "
            + (f"({'+' if net_net_commercial_gm >= 0 else ''}${net_net_commercial_gm:,.0f}/yr including supplier funding)" if has_vendor_funding else "")
        ).strip(),
        "how_safe_is_the_bet": (
            f"Even without counting extra items in the basket, this swap still makes money as long as "
            f"no more than ~{bk_pct}% of the new product's sales come from switching off our existing range "
            f"and at least ~{bt_pct}% of Product A's shoppers pick another item on our shelf instead of walking out."
        ),
        "operational_watchout": (
            f"{int(float(art_b['case_pack_qty']))}-pack chilled cartons will expire before selling through in average stores "
            f"(~{case_turn_wks_b:.0f} weeks per carton vs. {shelf_life_b // 7} weeks shelf life) — "
            f"ask {art_b['supplier_name']} for a smaller shipper or trial in high-volume Metro/Hypermarket stores first."
            if shrink_risk_b
            else ("Needs chilled cabinet space (Product A is ambient)." if cold_blocker else "Fits existing shelf width and cold-chain footprint cleanly.")
        ),
        "recommended_next_step": (
            f"Run an 8-week trial in {trial_design['paired_stores_per_arm']} Metro/Hypermarket test stores "
            f"(measured against {trial_design['paired_stores_per_arm']} lookalike control stores) and expand nationally "
            f"if it sells at least {breakeven_ros_b:.2f} units/store/week."
            if (trial_design and breakeven_ros_b is not None)
            else "Proceed to supplier confirmation and planogram relay."
        ),
    }

    result = {
        "verdict": verdict,
        "buyer_plain_english": buyer_plain_english,
        "llm_merchant_judgment": {
            "priors_applied": bool(prior_a or prior_b),
            "product_a_prior": prior_a or None,
            "product_b_prior": prior_b or None,
            "effective_momentum_mult": round(eff_momentum_mult, 3),
        },
        "schema_capabilities": {
            "basket_halo_available": has_basket,
            "halo_methodology": "deduplicated_store_type_day_and_trip_tier_non_promo_upper_bound" if has_basket else "unavailable",
            "loyalty_repeat_available": has_loyalty,
            "oos_decensoring_applied_to_a": avg_oos_13w_a is not None,
            "promo_parity_pricing_applied_to_b": True,
            "shelf_life_available": has_shelf_life,
            "vendor_funding_available": has_vendor_funding,
            "custom_schema_map": bool(args.schema_map),
        },
        "swap": {
            "product_a_incumbent": {
                "sku_nbr": args.sku_a,
                "sku_name": art_a["sku_name"],
                "category": art_a["category_name"],
                "subcategory": art_a["subcategory_name"],
                "segment": art_a["segment_name"],
                "price_aud": float(art_a["price"]),
                "unit_cost_aud": float(art_a["unit_cost"]),
                "gross_margin_pct": float(art_a["gross_margin_pct"]),
                "is_cold_chain": cold_a,
                "is_private_label": str(art_a["is_private_label"]).lower() == "true",
                "supplier_name": art_a["supplier_name"],
                "ranged_stores": ranged_a,
                "avg_facings": round(facings_a, 2),
                "linear_width_cm": width_a,
                "avg_oos_days_13w": round(avg_oos_13w_a, 1) if avg_oos_13w_a is not None else None,
                "oos_recovery_mult": round(oos_recovery_a, 3),
                "promo_rev_share_pct": round(promo_share_a * 100.0, 1),
                "rev_52w_aud": round(rev_a_52w, 2),
                "gm_52w_aud": round(gm_a_52w, 2),
                "ros_units_store_wk": round(ros_a, 3),
                "loyalty_repeat_rate": round(repeat_rate_a, 3),
                "stratified_halo_premium_aud": round(halo_prem_a, 2),
                "avg_other_basket_aud": round(other_bask_a, 2),
                "category_avg_other_basket_aud": round(other_bask_cat, 2),
                "gm_per_cm_per_wk_aud": round(gm_per_cm_wk_a, 4),
            },
            "product_b_candidate": {
                "sku_nbr": args.sku_b,
                "sku_name": art_b["sku_name"],
                "category": art_b["category_name"],
                "subcategory": art_b["subcategory_name"],
                "segment": art_b["segment_name"],
                "price_aud": price_b,
                "expected_realized_price_aud": round(det_price_b, 2),
                "analog_realized_to_list_ratio": round(analog_realized_ratio, 3),
                "unit_cost_aud": cost_b,
                "gross_margin_pct": float(art_b["gross_margin_pct"]),
                "is_cold_chain": cold_b,
                "is_private_label": pl_b,
                "supplier_name": art_b["supplier_name"],
                "planned_facings": round(facings_b, 2),
                "linear_width_cm": width_b,
                "case_pack_qty": int(float(art_b["case_pack_qty"] or 12)),
                "shelf_life_days": shelf_life_b,
                "est_case_turn_weeks": round(case_turn_wks_b, 1),
                "est_gm_per_cm_per_wk_aud": round(gm_per_cm_wk_b, 4),
            },
        },
        "simulation_assumptions": {
            "trials": args.trials,
            "correlated_factor_shocks": True,
            "market_momentum_multiplier": args.momentum_mult,
            "base_transferable_demand_a": round(base_transfer_a, 3),
            "peer_a_segment_substitutes": seg_peer_count_a,
            "peer_a_transfer_gm_pct": round(peer_a_gm_pct, 4),
            "base_cannibalization_rate_b": round(base_cannib_b, 3),
            "peer_b_segment_substitutes": seg_peer_count_b,
            "peer_b_cannib_gm_pct": round(peer_b_gm_pct, 4),
            "analog_ros_mean_units_store_wk": round(analog_ros_mean, 3),
            "analog_ros_empirical_std": round(analog_ros_std, 3),
            "analog_units_per_basket": round(analog_units_per_basket, 2),
        },
        "monte_carlo_annualized_aud": {
            "gross_sales_b": {
                "bear_p10": round(pct(gross_rev_b_trials, 10), 2),
                "base_p50": round(pct(gross_rev_b_trials, 50), 2),
                "bull_p90": round(pct(gross_rev_b_trials, 90), 2),
            },
            "net_incremental_category_sales_delta": {
                "bear_p10": round(pct(net_rev_trials, 10), 2),
                "base_p50": round(pct(net_rev_trials, 50), 2),
                "bull_p90": round(pct(net_rev_trials, 90), 2),
            },
            "net_incremental_category_gm_delta": {
                "bear_p10": round(pct(net_gm_trials, 10), 2),
                "base_p50": round(pct(net_gm_trials, 50), 2),
                "bull_p90": round(pct(net_gm_trials, 90), 2),
            },
            "prob_positive_sales_uplift": round(prob_pos_rev, 3),
            "prob_positive_gm_uplift": round(prob_pos_gm, 3),
            "base_p50_gm_waterfall_aud": {
                k: round(v, 2) for k, v in median_waterfall.items()
            },
            "net_vendor_funding_delta_aud": net_vendor_funding_delta if has_vendor_funding else None,
            "net_net_commercial_gm_delta_aud": net_net_commercial_gm if has_vendor_funding else None,
        },
        "breakeven_causal_frontier_zero_halo": {
            "max_tolerable_cannibalization_kappa_b": round(max(0.0, min(1.0, breakeven_kappa_b)), 3),
            "min_required_transferability_tau_a": round(max(0.0, min(1.0, breakeven_tau_a)), 3),
            "min_required_ros_b_units_store_wk": round(breakeven_ros_b, 3) if breakeven_ros_b is not None else None,
            "interpretation": (
                f"Even with Zero Halo, the swap stays GM-positive as long as cannibalization <= "
                f"{100.0 * max(0.0, min(1.0, breakeven_kappa_b)):.1f}% (base {100.0 * base_cannib_b:.1f}%) "
                f"and transferability >= {100.0 * max(0.0, min(1.0, breakeven_tau_a)):.1f}% (base {100.0 * base_transfer_a:.1f}%)."
            ),
        },
        "causal_sensitivity_stress_test_gm_aud": stress_grid,
        "verdict_robust_under_causal_stress": robust_under_stress,
        "physical_and_commercial_checks": {
            "linear_width_delta_cm": round(width_b - width_a, 1),
            "cold_chain_conflict": cold_blocker,
            "case_pack_turn_warning": case_turn_wks_b > 5.0,
            "perishable_shrink_risk": shrink_risk_b,
            "same_supplier_synergy": art_a["supplier_id"] == art_b["supplier_id"],
            "gm_pct_delta_pts": round((float(art_b["gross_margin_pct"]) - float(art_a["gross_margin_pct"])) * 100.0, 1),
        },
        "matched_pair_store_trial_design": trial_design,
        "top_lookalike_analogs": [
            {
                "sku_nbr": x["sku_nbr"],
                "sku_name": x["sku_name"],
                "similarity": x["similarity"],
                "ros_units_store_wk": round(x["ros_units_store_wk"], 3),
                "realized_price_ratio": round(x["realized_price_ratio"], 3),
            }
            for x in top_analogs[:5]
        ],
        "product_a_basket_halo_partners": halo_partners,
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
