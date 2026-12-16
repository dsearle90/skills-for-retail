#!/usr/bin/env python3
"""Grain-aware, baseline-decomposed BigQuery AI.FORECAST (TimesFM) demand forecasting & rolling backtest.

Key capabilities (zero external dependencies — Python 3 stdlib; works with BigQuery MCP/connector `--data-dir`, `bq` CLI, or `google-cloud-bigquery` SDK):
  - Schema-adaptive: inspects INFORMATION_SCHEMA.COLUMNS at runtime and supports
    --schema-map JSON overrides for custom retailer table/column names.
  - Partition-pruned BigQuery SQL (direct TIMESTAMP bounds on transaction_dt).
  - Grain-aware: forecasts at national SKU (--grain sku), SKU x region_cluster
    (--grain cluster), or SKU x store_id (--grain store) grain.
  - Empirical baseline-lift decomposition (when promo/price history exists):
      * Estimates per-category diminishing-returns promo-depth response
        L_c(d) = 1 + alpha_c * d^0.75 with Empirical-Bayes shrinkage toward a
        category prior — generalizing to any discount depth or promo label.
      * Separately estimates regular-price elasticity and post-deep-promo
        pantry-loading trough directly from historical sales.
      * De-promotes historical daily sales BEFORE calling AI.FORECAST so TimesFM
        predicts a clean non-promotional baseline, then re-applies scheduled
        commercial_plan lift, regular-price shifts, and carryover troughs.
      * Scales P10/P90 uncertainty bounds by the plan multiplier with
        autocorrelation-adjusted horizon variance and prices stockout risk at
        planned selling price (plus optional vendor scan-down funding).
  - Rigorous multi-origin --backtest: evaluates 5 models (Seasonal Naive,
    Univariate TimesFM, De-Promoted TimesFM + Plan, Plan-Aware Tabular
    Baseline, and Equal-Weight Ensemble) across multiple rolling origins,
    stratified by Fast vs. Mid/Slow movers, reporting WAPE and asymmetric
    planning cost (lost margin vs. holding/perishable shrink cost).
"""

import argparse
import csv
import datetime
import decimal
import io
import json
import math
import os
import re
import shutil
import subprocess
import sys

DEFAULT_TABLES = {
    "articles": "articles",
    "stores": "stores",
    "ranging": "store_stock_ranging_current",
    "sales": "sales",
    "commercial_plan": "commercial_plan",
}

DEFAULT_COLUMNS = {
    "sku_nbr": "sku_nbr",
    "sku_name": "sku_name",
    "category_name": "category_name",
    "subcategory_name": "subcategory_name",
    "supplier_name": "supplier_name",
    "article_status": "article_status",
    "price": "price",
    "unit_cost": "unit_cost",
    "case_pack_qty": "case_pack_qty",
    "shelf_life_days": "shelf_life_days",
    "vendor_funding_pct": "vendor_funding_pct",
    "store_id": "store_id",
    "region_cluster": "region_cluster",
    "ranging_status": "ranging_status",
    "soh": "soh",
    "on_order_qty": "on_order_qty",
    "lead_time_days": "lead_time_days",
    "transaction_dt": "transaction_dt",
    "sku_units_sold": "sku_units_sold",
    "sku_price": "sku_price",
    "regular_price": "regular_price",
    "promo_type": "promo_type",
    "is_promo": "is_promo",
    "plan_date": "plan_date",
    "planned_price": "planned_price",
    "promo_depth_pct": "promo_depth_pct",
}

IDENT_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
DEPTH_GAMMA = 0.75        # Smooth diminishing-returns exponent for continuous promo depth
PRIOR_ALPHA = 1.65        # Empirical-Bayes prior slope for L(d) = 1 + alpha * d^0.75
PRIOR_WEIGHT_DAYS = 120.0 # Shrinkage strength (sku-cluster-days) toward category/global prior
PRIOR_TROUGH = 0.88       # Prior post-deep-promo (depth >= 0.35) pantry-loading dip
PRIOR_REG_ELAST = -1.35   # Prior regular-price elasticity when regular_price shifts
DAILY_ERR_RHO = 0.25      # Day-to-day forecast error autocorrelation for horizon interval scaling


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
        # Fallback only for the known bq CLI Python 3.14 mtls cert_bytes NoneType crash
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


def build_date_bounds_sql(project: str, dataset: str, tables, c) -> str:
    fq_sales = f"`{project}.{dataset}.{tables['sales']}`"
    return f"SELECT CAST(MAX(DATE({c['transaction_dt']})) AS STRING) AS max_date FROM {fq_sales}"


def introspect_schema(project: str, dataset: str, location: str):
    rows = run_bq_query(build_schema_sql(project, dataset), project, location, max_rows=5000)
    return parse_schema_rows(rows)


def sql_escape(val: str) -> str:
    return val.replace("\\", "\\\\").replace("'", "\\'")


def fetch_date_bounds(project, dataset, location, tables, c):
    rows = run_bq_query(build_date_bounds_sql(project, dataset, tables, c), project, location, max_rows=5)
    if not rows or not rows[0].get("max_date"):
        raise RuntimeError("No transaction rows found in sales table.")
    return str(rows[0]["max_date"])[:10]


def build_elasticity_ctes(fq_sales, fq_articles, fq_stores, c, caps, train_start_expr, train_end_expr):
    """Build SQL CTEs estimating per-category promo depth alpha, post-promo trough, and regular-price elasticity.

    Uses within-SKU daily velocity comparisons with Empirical-Bayes shrinkage toward
    domain priors so sparse categories remain stable and lift generalizes smoothly
    to any discount depth d in [0, 0.75].
    """
    if not (caps["has_sales_price"] and (caps["has_sales_reg_price"] or caps["has_sales_is_promo"])):
        return f"""
        cat_elasticity AS (
          SELECT DISTINCT
            {c['category_name']} AS category_name,
            {PRIOR_ALPHA} AS alpha_depth,
            {PRIOR_TROUGH} AS trough_mult,
            {PRIOR_REG_ELAST} AS reg_price_elast
          FROM {fq_articles}
        ),"""

    reg_expr = f"COALESCE(s.{c['regular_price']}, a.{c['price']})" if caps["has_sales_reg_price"] else f"a.{c['price']}"
    depth_expr = f"GREATEST(0.0, LEAST(0.75, SAFE_DIVIDE({reg_expr} - s.{c['sku_price']}, NULLIF({reg_expr}, 0))))"
    cl_join = f"JOIN {fq_stores} st ON s.{c['store_id']} = st.{c['store_id']}" if caps["has_region_cluster"] else ""
    cl_sel = f"st.{c['region_cluster']}" if caps["has_region_cluster"] else "'ALL'"

    return f"""
    elast_daily AS (
      SELECT
        a.{c['category_name']} AS category_name,
        s.{c['sku_nbr']} AS sku_nbr,
        {cl_sel} AS cl_key,
        DATE(s.{c['transaction_dt']}) AS sales_date,
        SUM(s.{c['sku_units_sold']}) AS daily_units,
        AVG({depth_expr}) AS avg_depth,
        AVG({reg_expr}) AS avg_reg_price
      FROM {fq_sales} s
      JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
      {cl_join}
      WHERE s.{c['transaction_dt']} >= TIMESTAMP({train_start_expr})
        AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD({train_end_expr}, INTERVAL 1 DAY))
      GROUP BY 1, 2, 3, 4
    ),
    elast_with_lag AS (
      SELECT
        *,
        MAX(IF(avg_depth >= 0.35, 1, 0)) OVER (
          PARTITION BY sku_nbr, cl_key
          ORDER BY UNIX_DATE(sales_date)
          RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING
        ) AS had_recent_deep_promo
      FROM elast_daily
    ),
    elast_sku_base AS (
      SELECT
        category_name,
        sku_nbr,
        cl_key,
        AVG(daily_units) AS base_units,
        AVG(avg_reg_price) AS base_reg_price,
        COUNT(*) AS base_days
      FROM elast_with_lag
      WHERE avg_depth < 0.03 AND COALESCE(had_recent_deep_promo, 0) = 0
      GROUP BY 1, 2, 3
      HAVING COUNT(*) >= 8 AND AVG(daily_units) > 0
    ),
    elast_promo_obs AS (
      SELECT
        e.category_name,
        -- Implied alpha from L = 1 + alpha * d^gamma => alpha = (L - 1) / d^gamma
        LEAST(4.5, GREATEST(0.2, (SAFE_DIVIDE(e.daily_units, b.base_units) - 1.0) / POW(e.avg_depth, {DEPTH_GAMMA}))) AS obs_alpha
      FROM elast_with_lag e
      JOIN elast_sku_base b USING (category_name, sku_nbr, cl_key)
      WHERE e.avg_depth >= 0.08
    ),
    elast_trough_obs AS (
      SELECT
        e.category_name,
        LEAST(1.05, GREATEST(0.60, SAFE_DIVIDE(e.daily_units, b.base_units))) AS obs_trough
      FROM elast_with_lag e
      JOIN elast_sku_base b USING (category_name, sku_nbr, cl_key)
      WHERE e.avg_depth < 0.03 AND COALESCE(e.had_recent_deep_promo, 0) = 1
    ),
    elast_reg_obs AS (
      SELECT
        e.category_name,
        LEAST(-0.2, GREATEST(-2.8, SAFE_DIVIDE(LN(SAFE_DIVIDE(e.daily_units, b.base_units)), LN(SAFE_DIVIDE(e.avg_reg_price, b.base_reg_price))))) AS obs_eta
      FROM elast_with_lag e
      JOIN elast_sku_base b USING (category_name, sku_nbr, cl_key)
      WHERE e.avg_depth < 0.03
        AND ABS(SAFE_DIVIDE(e.avg_reg_price - b.base_reg_price, b.base_reg_price)) >= 0.05
        AND e.daily_units > 0
    ),
    cat_list AS (
      SELECT DISTINCT {c['category_name']} AS category_name FROM {fq_articles}
    ),
    cat_alpha AS (
      SELECT category_name, COUNT(*) AS n_obs, AVG(obs_alpha) AS mean_alpha
      FROM elast_promo_obs GROUP BY 1
    ),
    cat_trough AS (
      SELECT category_name, COUNT(*) AS n_obs, AVG(obs_trough) AS mean_trough
      FROM elast_trough_obs GROUP BY 1
    ),
    cat_eta AS (
      SELECT category_name, COUNT(*) AS n_obs, AVG(obs_eta) AS mean_eta
      FROM elast_reg_obs WHERE obs_eta IS NOT NULL GROUP BY 1
    ),
    cat_elasticity AS (
      SELECT
        cl.category_name,
        -- Empirical-Bayes shrinkage toward prior
        ROUND((COALESCE(ca.n_obs * ca.mean_alpha, 0.0) + {PRIOR_WEIGHT_DAYS} * {PRIOR_ALPHA})
              / (COALESCE(ca.n_obs, 0.0) + {PRIOR_WEIGHT_DAYS}), 4) AS alpha_depth,
        ROUND(LEAST(1.00, GREATEST(0.75,
              (COALESCE(ct.n_obs * ct.mean_trough, 0.0) + {PRIOR_WEIGHT_DAYS} * {PRIOR_TROUGH})
              / (COALESCE(ct.n_obs, 0.0) + {PRIOR_WEIGHT_DAYS}))), 4) AS trough_mult,
        ROUND((COALESCE(ce.n_obs * ce.mean_eta, 0.0) + {PRIOR_WEIGHT_DAYS} * {PRIOR_REG_ELAST})
              / (COALESCE(ce.n_obs, 0.0) + {PRIOR_WEIGHT_DAYS}), 4) AS reg_price_elast
      FROM cat_list cl
      LEFT JOIN cat_alpha ca USING (category_name)
      LEFT JOIN cat_trough ct USING (category_name)
      LEFT JOIN cat_eta ce USING (category_name)
    ),"""


def run_backtest(args, tables, c, caps, max_date_str, data_dir=None, emit_sql=False):
    """Multi-origin, grain-aware, velocity-stratified benchmark of 5 models + asymmetric planning cost."""
    fq_sales = f"`{args.project}.{args.dataset}.{tables['sales']}`"
    fq_articles = f"`{args.project}.{args.dataset}.{tables['articles']}`"
    fq_stores = f"`{args.project}.{args.dataset}.{tables['stores']}`"
    fq_ranging = f"`{args.project}.{args.dataset}.{tables['ranging']}`"

    grain = args.grain
    if grain == "cluster" and not caps["has_region_cluster"]:
        grain = "sku"

    filters = []
    if caps["has_article_status"]:
        filters.append(f"a.{c['article_status']} = 'ACTIVE'")
    if args.category:
        filters.append(f"a.{c['category_name']} = '{sql_escape(args.category)}'")
    if args.subcategory:
        filters.append(f"a.{c['subcategory_name']} = '{sql_escape(args.subcategory)}'")
    if args.sku:
        filters.append(f"a.{c['sku_nbr']} = '{sql_escape(args.sku)}'")
    where_articles = " AND ".join(filters) if filters else "1=1"

    n_fast = max(4, args.top_skus // 2) if not args.sku else 1
    n_mid = max(4, args.top_skus - n_fast) if not args.sku else 0
    if grain == "store" and not args.sku:
        n_fast = min(n_fast, 3)
        n_mid = min(n_mid, 2)

    reg_expr = f"COALESCE(s.{c['regular_price']}, a.{c['price']})" if caps["has_sales_reg_price"] else f"a.{c['price']}"
    depth_expr = (
        f"GREATEST(0.0, LEAST(0.75, SAFE_DIVIDE({reg_expr} - s.{c['sku_price']}, NULLIF({reg_expr}, 0))))"
        if caps["has_sales_price"] else "0.0"
    )
    shelf_life_sel = f"a.{c['shelf_life_days']}" if caps["has_shelf_life"] else "120"

    origins = max(1, min(6, args.origins))
    origin_sqls = []
    for k_idx in range(origins):
        # Rolling origin offset: k=0 is trailing horizon, k=1 is shifted back by 1*horizon, etc.
        end_offset = k_idx * args.horizon
        cutoff_expr = f"DATE_SUB(DATE('{max_date_str}'), INTERVAL {end_offset + args.horizon} DAY)"
        test_end_expr = f"DATE_SUB(DATE('{max_date_str}'), INTERVAL {end_offset} DAY)"
        train_start_expr = f"DATE_SUB({cutoff_expr}, INTERVAL 180 DAY)"

        elast_ctes = build_elasticity_ctes(fq_sales, fq_articles, fq_stores, c, caps, train_start_expr, cutoff_expr)

        # Stratified SKU selection (Fast Movers + Mid/Slow Movers) strictly inside training window (no lookahead)
        if args.sku:
            sku_pool_cte = f"""
            selected_skus AS (
              SELECT a.{c['sku_nbr']} AS sku_nbr, a.{c['category_name']} AS category_name,
                     a.{c['price']} AS price, a.{c['unit_cost']} AS unit_cost,
                     {shelf_life_sel} AS shelf_life_days, 'FAST' AS vel_tier
              FROM {fq_articles} a
              WHERE {where_articles}
            ),"""
        else:
            sku_pool_cte = f"""
            sku_vel AS (
              SELECT
                s.{c['sku_nbr']} AS sku_nbr,
                a.{c['category_name']} AS category_name,
                a.{c['price']} AS price,
                a.{c['unit_cost']} AS unit_cost,
                {shelf_life_sel} AS shelf_life_days,
                SUM(s.{c['sku_units_sold']}) AS train_units,
                ROW_NUMBER() OVER (ORDER BY SUM(s.{c['sku_units_sold']}) DESC) AS rn,
                NTILE(4) OVER (ORDER BY SUM(s.{c['sku_units_sold']}) DESC) AS qtile
              FROM {fq_sales} s
              JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
              WHERE s.{c['transaction_dt']} >= TIMESTAMP({train_start_expr})
                AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD({cutoff_expr}, INTERVAL 1 DAY))
                AND {where_articles}
              GROUP BY 1, 2, 3, 4, 5
            ),
            selected_skus AS (
              SELECT sku_nbr, category_name, price, unit_cost, shelf_life_days, 'FAST' AS vel_tier
              FROM sku_vel WHERE rn <= {n_fast}
              UNION ALL
              SELECT sku_nbr, category_name, price, unit_cost, shelf_life_days, 'SLOW_MID' AS vel_tier
              FROM (
                SELECT *, ROW_NUMBER() OVER (ORDER BY ABS(rn - 200), sku_nbr) AS mid_rn
                FROM sku_vel WHERE qtile IN (2, 3) AND train_units >= 15
              ) WHERE mid_rn <= {n_mid}
            ),"""

        if grain == "cluster":
            grain_dims_cte = f"""
            grain_dims AS (
              SELECT s.sku_nbr, c.region_cluster AS grain_key
              FROM selected_skus s
              CROSS JOIN (SELECT DISTINCT {c['region_cluster']} AS region_cluster FROM {fq_stores}) c
            ),"""
            sales_grain_join = f"JOIN {fq_stores} st ON s.{c['store_id']} = st.{c['store_id']}"
            sales_grain_key = f"st.{c['region_cluster']}"
        elif grain == "store":
            grain_dims_cte = f"""
            grain_dims AS (
              SELECT sku_nbr, store_id AS grain_key
              FROM (
                SELECT r.{c['sku_nbr']} AS sku_nbr, r.{c['store_id']} AS store_id,
                       ROW_NUMBER() OVER (PARTITION BY r.{c['sku_nbr']} ORDER BY r.{c['store_id']}) AS st_rn
                FROM {fq_ranging} r
                WHERE r.{c['sku_nbr']} IN (SELECT sku_nbr FROM selected_skus)
                  AND r.{c['ranging_status']} IN ('RA', 'LOW', 'OOS')
              )
              WHERE st_rn <= 12
            ),"""
            sales_grain_join = ""
            sales_grain_key = f"s.{c['store_id']}"
        else:
            grain_dims_cte = """
            grain_dims AS (
              SELECT sku_nbr, 'NATIONAL' AS grain_key FROM selected_skus
            ),"""
            sales_grain_join = ""
            sales_grain_key = "'NATIONAL'"

        sql = f"""
        WITH
        {elast_ctes}
        {sku_pool_cte}
        {grain_dims_cte}
        full_grid AS (
          SELECT gd.sku_nbr, gd.grain_key, d AS sales_date
          FROM grain_dims gd
          CROSS JOIN UNNEST(GENERATE_DATE_ARRAY({train_start_expr}, {test_end_expr})) AS d
        ),
        obs_daily AS (
          SELECT
            s.{c['sku_nbr']} AS sku_nbr,
            {sales_grain_key} AS grain_key,
            DATE(s.{c['transaction_dt']}) AS sales_date,
            SUM(s.{c['sku_units_sold']}) AS daily_units,
            AVG({depth_expr}) AS promo_depth,
            AVG({reg_expr}) AS reg_price
          FROM {fq_sales} s
          JOIN selected_skus sk ON s.{c['sku_nbr']} = sk.sku_nbr
          JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
          {sales_grain_join}
          WHERE s.{c['transaction_dt']} >= TIMESTAMP({train_start_expr})
            AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD({test_end_expr}, INTERVAL 1 DAY))
          GROUP BY 1, 2, 3
        ),
        panel_raw AS (
          SELECT
            g.sku_nbr,
            g.grain_key,
            g.sales_date,
            sk.category_name,
            sk.vel_tier,
            sk.price,
            sk.unit_cost,
            sk.shelf_life_days,
            COALESCE(o.daily_units, 0.0) AS daily_units,
            COALESCE(o.promo_depth, 0.0) AS promo_depth,
            COALESCE(o.reg_price, sk.price) AS reg_price,
            ce.alpha_depth,
            ce.trough_mult,
            ce.reg_price_elast
          FROM full_grid g
          JOIN selected_skus sk ON g.sku_nbr = sk.sku_nbr
          JOIN cat_elasticity ce ON sk.category_name = ce.category_name
          LEFT JOIN obs_daily o
            ON g.sku_nbr = o.sku_nbr AND g.grain_key = o.grain_key AND g.sales_date = o.sales_date
        ),
        panel_hist_reg AS (
          SELECT
            sku_nbr,
            grain_key,
            AVG(IF(sales_date <= {cutoff_expr}, reg_price, NULL)) AS train_avg_reg_price
          FROM panel_raw
          GROUP BY 1, 2
        ),
        panel AS (
          SELECT
            p.*,
            MAX(IF(p.promo_depth >= 0.35, 1, 0)) OVER (
              PARTITION BY p.sku_nbr, p.grain_key
              ORDER BY UNIX_DATE(p.sales_date)
              RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING
            ) AS recent_deep_promo,
            hr.train_avg_reg_price
          FROM panel_raw p
          JOIN panel_hist_reg hr USING (sku_nbr, grain_key)
        ),
        panel_decomp AS (
          SELECT
            *,
            (1.0 + alpha_depth * POW(promo_depth, {DEPTH_GAMMA}))
            * IF(promo_depth < 0.03 AND COALESCE(recent_deep_promo, 0) = 1, trough_mult, 1.0)
            * POW(SAFE_DIVIDE(reg_price, NULLIF(train_avg_reg_price, 0)), reg_price_elast) AS plan_mult
          FROM panel
        ),
        train_raw AS (
          SELECT sku_nbr, grain_key, sales_date, daily_units
          FROM panel_decomp WHERE sales_date <= {cutoff_expr}
        ),
        train_depromoted AS (
          SELECT sku_nbr, grain_key, sales_date, SAFE_DIVIDE(daily_units, GREATEST(plan_mult, 0.35)) AS base_units
          FROM panel_decomp WHERE sales_date <= {cutoff_expr}
        ),
        tfm_raw_fc AS (
          SELECT sku_nbr, grain_key, DATE(forecast_timestamp) AS sales_date,
                 GREATEST(forecast_value, 0.0) AS tfm_raw_units
          FROM AI.FORECAST(
            TABLE train_raw,
            data_col => 'daily_units',
            timestamp_col => 'sales_date',
            id_cols => ['sku_nbr', 'grain_key'],
            horizon => {args.horizon},
            confidence_level => 0.8
          )
        ),
        tfm_base_fc AS (
          SELECT sku_nbr, grain_key, DATE(forecast_timestamp) AS sales_date,
                 GREATEST(forecast_value, 0.0) AS tfm_base_units
          FROM AI.FORECAST(
            TABLE train_depromoted,
            data_col => 'base_units',
            timestamp_col => 'sales_date',
            id_cols => ['sku_nbr', 'grain_key'],
            horizon => {args.horizon},
            confidence_level => 0.8
          )
        ),
        naive_dow AS (
          SELECT sku_nbr, grain_key, EXTRACT(DAYOFWEEK FROM sales_date) AS dow,
                 AVG(daily_units) AS naive_units
          FROM train_raw
          WHERE sales_date > DATE_SUB({cutoff_expr}, INTERVAL 28 DAY)
          GROUP BY 1, 2, 3
        ),
        tabular_dow AS (
          SELECT sku_nbr, grain_key, EXTRACT(DAYOFWEEK FROM sales_date) AS dow,
                 AVG(base_units) AS tab_base_units
          FROM train_depromoted
          WHERE sales_date > DATE_SUB({cutoff_expr}, INTERVAL 42 DAY)
          GROUP BY 1, 2, 3
        ),
        tabular_trend AS (
          SELECT
            sku_nbr, grain_key,
            LEAST(1.20, GREATEST(0.85,
              SAFE_DIVIDE(
                AVG(IF(sales_date > DATE_SUB({cutoff_expr}, INTERVAL 28 DAY), base_units, NULL)),
                NULLIF(AVG(IF(sales_date <= DATE_SUB({cutoff_expr}, INTERVAL 28 DAY)
                          AND sales_date > DATE_SUB({cutoff_expr}, INTERVAL 84 DAY), base_units, NULL)), 0)
              )
            )) AS trend_mult
          FROM train_depromoted
          GROUP BY 1, 2
        ),
        test_eval AS (
          SELECT
            p.sku_nbr,
            p.grain_key,
            p.vel_tier,
            p.price,
            p.unit_cost,
            p.shelf_life_days,
            p.sales_date,
            p.daily_units AS actual_u,
            COALESCE(n.naive_units, 0.0) AS naive_u,
            COALESCE(tr.tfm_raw_units, 0.0) AS tfm_raw_u,
            COALESCE(tb.tfm_base_units, 0.0) * p.plan_mult AS tfm_plan_u,
            COALESCE(td.tab_base_units, 0.0) * COALESCE(tt.trend_mult, 1.0) * p.plan_mult AS tab_plan_u,
            0.5 * (COALESCE(tb.tfm_base_units, 0.0) * p.plan_mult)
              + 0.5 * (COALESCE(td.tab_base_units, 0.0) * COALESCE(tt.trend_mult, 1.0) * p.plan_mult) AS ens_u
          FROM panel_decomp p
          LEFT JOIN naive_dow n
            ON p.sku_nbr = n.sku_nbr AND p.grain_key = n.grain_key AND EXTRACT(DAYOFWEEK FROM p.sales_date) = n.dow
          LEFT JOIN tfm_raw_fc tr
            ON p.sku_nbr = tr.sku_nbr AND p.grain_key = tr.grain_key AND p.sales_date = tr.sales_date
          LEFT JOIN tfm_base_fc tb
            ON p.sku_nbr = tb.sku_nbr AND p.grain_key = tb.grain_key AND p.sales_date = tb.sales_date
          LEFT JOIN tabular_dow td
            ON p.sku_nbr = td.sku_nbr AND p.grain_key = td.grain_key AND EXTRACT(DAYOFWEEK FROM p.sales_date) = td.dow
          LEFT JOIN tabular_trend tt
            ON p.sku_nbr = tt.sku_nbr AND p.grain_key = tt.grain_key
          WHERE p.sales_date > {cutoff_expr} AND p.sales_date <= {test_end_expr}
        ),
        series_totals AS (
          SELECT
            sku_nbr, grain_key, vel_tier,
            MAX(GREATEST(price - unit_cost, 0.20)) AS unit_gm,
            -- Higher overstock holding/spoilage cost on short-shelf-life perishables
            MAX(unit_cost * IF(shelf_life_days <= 30, 0.45, 0.12)) AS overstock_cost,
            SUM(actual_u) AS act_h,
            SUM(naive_u) AS naive_h,
            SUM(tfm_raw_u) AS tfm_raw_h,
            SUM(tfm_plan_u) AS tfm_plan_h,
            SUM(tab_plan_u) AS tab_plan_h,
            SUM(ens_u) AS ens_h,
            SUM(ABS(actual_u - naive_u)) AS naive_dae,
            SUM(ABS(actual_u - tfm_raw_u)) AS tfm_raw_dae,
            SUM(ABS(actual_u - tfm_plan_u)) AS tfm_plan_dae,
            SUM(ABS(actual_u - tab_plan_u)) AS tab_plan_dae,
            SUM(ABS(actual_u - ens_u)) AS ens_dae
          FROM test_eval
          GROUP BY 1, 2, 3
        )
        SELECT
          COUNT(*) AS n_series,
          SUM(act_h) AS total_actual,
          SUM(IF(vel_tier = 'FAST', act_h, 0)) AS fast_actual,
          SUM(IF(vel_tier != 'FAST', act_h, 0)) AS slow_actual,
          -- Daily AE
          SUM(naive_dae) AS naive_dae,
          SUM(tfm_raw_dae) AS tfm_raw_dae,
          SUM(tfm_plan_dae) AS tfm_plan_dae,
          SUM(tab_plan_dae) AS tab_plan_dae,
          SUM(ens_dae) AS ens_dae,
          -- Horizon AE
          SUM(ABS(act_h - naive_h)) AS naive_hae,
          SUM(ABS(act_h - tfm_raw_h)) AS tfm_raw_hae,
          SUM(ABS(act_h - tfm_plan_h)) AS tfm_plan_hae,
          SUM(ABS(act_h - tab_plan_h)) AS tab_plan_hae,
          SUM(ABS(act_h - ens_h)) AS ens_hae,
          -- Fast vs Slow Horizon AE
          SUM(IF(vel_tier = 'FAST', ABS(act_h - naive_h), 0)) AS naive_fast_hae,
          SUM(IF(vel_tier = 'FAST', ABS(act_h - tfm_raw_h), 0)) AS tfm_raw_fast_hae,
          SUM(IF(vel_tier = 'FAST', ABS(act_h - tfm_plan_h), 0)) AS tfm_plan_fast_hae,
          SUM(IF(vel_tier = 'FAST', ABS(act_h - tab_plan_h), 0)) AS tab_plan_fast_hae,
          SUM(IF(vel_tier = 'FAST', ABS(act_h - ens_h), 0)) AS ens_fast_hae,
          SUM(IF(vel_tier != 'FAST', ABS(act_h - naive_h), 0)) AS naive_slow_hae,
          SUM(IF(vel_tier != 'FAST', ABS(act_h - tfm_raw_h), 0)) AS tfm_raw_slow_hae,
          SUM(IF(vel_tier != 'FAST', ABS(act_h - tfm_plan_h), 0)) AS tfm_plan_slow_hae,
          SUM(IF(vel_tier != 'FAST', ABS(act_h - tab_plan_h), 0)) AS tab_plan_slow_hae,
          SUM(IF(vel_tier != 'FAST', ABS(act_h - ens_h), 0)) AS ens_slow_hae,
          -- Asymmetric Planning Cost ($)
          SUM(GREATEST(act_h - naive_h, 0) * unit_gm + GREATEST(naive_h - act_h, 0) * overstock_cost) AS naive_cost,
          SUM(GREATEST(act_h - tfm_raw_h, 0) * unit_gm + GREATEST(tfm_raw_h - act_h, 0) * overstock_cost) AS tfm_raw_cost,
          SUM(GREATEST(act_h - tfm_plan_h, 0) * unit_gm + GREATEST(tfm_plan_h - act_h, 0) * overstock_cost) AS tfm_plan_cost,
          SUM(GREATEST(act_h - tab_plan_h, 0) * unit_gm + GREATEST(tab_plan_h - act_h, 0) * overstock_cost) AS tab_plan_cost,
          SUM(GREATEST(act_h - ens_h, 0) * unit_gm + GREATEST(ens_h - act_h, 0) * overstock_cost) AS ens_cost
        FROM series_totals;
        """
        origin_sqls.append((f"backtest_origin_{k_idx + 1}", sql))

    if data_dir:
        missing_bt = (
            origin_sqls if emit_sql
            else [(n, q) for n, q in origin_sqls if not find_data_file(data_dir, n)]
        )
        if missing_bt:
            emit_need_data(data_dir, "extract", missing_bt)
        origin_results = [load_table_rows(find_data_file(data_dir, n)) for n, _ in origin_sqls]
    else:
        origin_results = [run_bq_query(q, args.project, args.location) for _, q in origin_sqls]

    per_origin_rows = []
    agg_models = {
        m: {"actual": 0.0, "daily_ae": 0.0, "hor_ae": 0.0, "plan_cost": 0.0, "wins": 0,
            "fast_actual": 0.0, "fast_hor_ae": 0.0, "slow_actual": 0.0, "slow_hor_ae": 0.0}
        for m in ("naive", "timesfm_raw", "timesfm_plan", "tabular_plan", "ensemble")
    }
    origin_winners = {m: 0 for m in agg_models}

    for k_idx, rows in enumerate(origin_results):
        if not rows:
            continue
        r = rows[0]
        act = float(r.get("total_actual") or 0.0)
        fast_act = float(r.get("fast_actual") or 0.0)
        slow_act = float(r.get("slow_actual") or 0.0)
        if act <= 0:
            continue

        origin_map = {
            "naive": ("naive_dae", "naive_hae", "naive_fast_hae", "naive_slow_hae", "naive_cost"),
            "timesfm_raw": ("tfm_raw_dae", "tfm_raw_hae", "tfm_raw_fast_hae", "tfm_raw_slow_hae", "tfm_raw_cost"),
            "timesfm_plan": ("tfm_plan_dae", "tfm_plan_hae", "tfm_plan_fast_hae", "tfm_plan_slow_hae", "tfm_plan_cost"),
            "tabular_plan": ("tab_plan_dae", "tab_plan_hae", "tab_plan_fast_hae", "tab_plan_slow_hae", "tab_plan_cost"),
            "ensemble": ("ens_dae", "ens_hae", "ens_fast_hae", "ens_slow_hae", "ens_cost"),
        }
        origin_costs = {}
        for m, (k_dae, k_hae, k_f, k_s, k_c) in origin_map.items():
            dae = float(r.get(k_dae) or 0.0)
            hae = float(r.get(k_hae) or 0.0)
            f_hae = float(r.get(k_f) or 0.0)
            s_hae = float(r.get(k_s) or 0.0)
            cost = float(r.get(k_c) or 0.0)
            agg_models[m]["actual"] += act
            agg_models[m]["daily_ae"] += dae
            agg_models[m]["hor_ae"] += hae
            agg_models[m]["fast_actual"] += fast_act
            agg_models[m]["fast_hor_ae"] += f_hae
            agg_models[m]["slow_actual"] += slow_act
            agg_models[m]["slow_hor_ae"] += s_hae
            agg_models[m]["plan_cost"] += cost
            origin_costs[m] = cost

        best_m = min(origin_costs, key=origin_costs.get)
        origin_winners[best_m] += 1
        per_origin_rows.append({
            "origin_index": k_idx + 1,
            "n_series": int(float(r.get("n_series") or 0)),
            "best_planning_cost_model": best_m,
            "planning_costs_aud": {m: round(v, 2) for m, v in origin_costs.items()},
        })

    labels = {
        "naive": "Seasonal Naive (4-wk weekday avg)",
        "timesfm_raw": "TimesFM Univariate (raw `AI.FORECAST`)",
        "timesfm_plan": "De-Promoted TimesFM + Empirical Plan",
        "tabular_plan": "Plan-Aware Tabular (Dow × Trend × Plan)",
        "ensemble": "Equal-Weight Ensemble (TimesFM+Plan & Tabular)",
    }
    summary_models = {}
    for m, d in agg_models.items():
        act = max(d["actual"], 1e-9)
        f_act = max(d["fast_actual"], 1e-9)
        s_act = max(d["slow_actual"], 1e-9)
        summary_models[m] = {
            "label": labels[m],
            "daily_wape_pct": round(100.0 * d["daily_ae"] / act, 2),
            "horizon_wape_pct": round(100.0 * d["hor_ae"] / act, 2),
            "fast_mover_wape_pct": round(100.0 * d["fast_hor_ae"] / f_act, 2) if d["fast_actual"] > 0 else None,
            "slow_mid_wape_pct": round(100.0 * d["slow_hor_ae"] / s_act, 2) if d["slow_actual"] > 0 else None,
            "asymmetric_planning_cost_aud": round(d["plan_cost"], 2),
            "origin_wins": origin_winners[m],
        }

    if args.format == "json":
        print(json.dumps({
            "grain": grain,
            "horizon_days": args.horizon,
            "rolling_origins": len(per_origin_rows),
            "models": summary_models,
            "per_origin": per_origin_rows,
        }, indent=2))
        return

    print(f"### Multi-Origin Rolling Backtest ({len(per_origin_rows)} Origins × {args.horizon}d | Grain: `{grain}` | Velocity-Stratified)\n")
    print("| Model | Daily WAPE | Horizon WAPE | Fast-Mover WAPE | Mid/Slow WAPE | Planning Cost ($) | Origin Wins |")
    print("| :--- | ---: | ---: | ---: | ---: | ---: | :---: |")
    for m in ("naive", "timesfm_raw", "timesfm_plan", "tabular_plan", "ensemble"):
        sm = summary_models[m]
        fw = f"{sm['fast_mover_wape_pct']}%" if sm["fast_mover_wape_pct"] is not None else "—"
        sw = f"{sm['slow_mid_wape_pct']}%" if sm["slow_mid_wape_pct"] is not None else "—"
        print(
            f"| **{sm['label']}** | {sm['daily_wape_pct']}% | {sm['horizon_wape_pct']}% | "
            f"{fw} | {sw} | ${sm['asymmetric_planning_cost_aud']:,.2f} | {sm['origin_wins']}/{len(per_origin_rows)} |"
        )
    print("\n*Planning Cost weights understock by unit gross margin and overstock by unit cost × holding/spoilage rate (45% for perishables ≤30d shelf life, 12% otherwise).*")


def main():
    parser = argparse.ArgumentParser(description="Grain-aware, baseline-decomposed BigQuery TimesFM stockout triage")
    parser.add_argument("--project", default=os.environ.get("BQ_PROJECT_ID", "your-gcp-project-id"))
    parser.add_argument("--dataset", default=os.environ.get("BQ_DATASET", "retail_range_review"))
    parser.add_argument("--location", default=os.environ.get("BQ_LOCATION", "us-central1"))
    parser.add_argument("--schema-map", default=None, help="Optional JSON file mapping custom retailer table/column names")
    parser.add_argument("--grain", choices=["sku", "cluster", "store"], default="sku", help="Forecast grain: sku, cluster, or store")
    parser.add_argument("--category", default=None, help="Optional category_name filter")
    parser.add_argument("--subcategory", default=None, help="Optional subcategory_name filter")
    parser.add_argument("--sku", default=None, help="Optional single sku_nbr filter (recommended with --grain store)")
    parser.add_argument("--horizon", type=int, default=14, help="Forecast horizon in days")
    parser.add_argument("--top-skus", "--limit", dest="top_skus", type=int, default=30, help="Top velocity SKUs to forecast")
    parser.add_argument("--all-skus", action="store_true", help="Include non-shortfall rows too")
    parser.add_argument("--ignore-plan", action="store_true", help="Force univariate TimesFM baseline even if commercial_plan exists")
    parser.add_argument("--backtest", action="store_true", help="Run multi-origin rolling backtest comparing 5 models")
    parser.add_argument("--origins", type=int, default=4, help="Number of rolling forecast origins for --backtest (default: 4)")
    parser.add_argument("--data-dir", default=None, help="Offline MCP/connector mode: directory holding pre-fetched BigQuery result files (schema.json, date_bounds.json, forecast.json). If files are missing, writes DECLARE-free SQL files and exits 0 with a NEED_DATA manifest.")
    parser.add_argument("--emit-sql", action="store_true", help="Force-emit DECLARE-free SQL files for the current stage into --data-dir (or /tmp/retail_forecast_data) without executing BigQuery.")
    parser.add_argument("--detailed", action="store_true", help="Show full 14-column technical forecast table (default is a concise 7-column buyer action table)")
    parser.add_argument("--format", choices=["markdown", "json"], default="markdown")
    args = parser.parse_args()

    validate_ident(args.project, "project")
    validate_ident(args.dataset, "dataset")
    tables, c = load_schema_map(args.schema_map)

    data_dir = args.data_dir or ("/tmp/retail_forecast_data" if args.emit_sql else None)
    discovery_queries = [
        ("schema", build_schema_sql(args.project, args.dataset)),
        ("date_bounds", build_date_bounds_sql(args.project, args.dataset, tables, c)),
    ]

    if data_dir:
        missing_disc = [(n, q) for n, q in discovery_queries if not find_data_file(data_dir, n)]
        if missing_disc:
            emit_need_data(data_dir, "discovery", missing_disc)
        schema = parse_schema_rows(load_table_rows(find_data_file(data_dir, "schema")))
        db_rows = load_table_rows(find_data_file(data_dir, "date_bounds"))
        if not db_rows or not (db_rows[0].get("max_date") or db_rows[0].get("end_date")):
            raise RuntimeError("No transaction rows found in date_bounds result.")
        max_date_str = str(db_rows[0].get("max_date") or db_rows[0].get("end_date"))[:10]
    else:
        try:
            schema = introspect_schema(args.project, args.dataset, args.location)
            max_date_str = fetch_date_bounds(args.project, args.dataset, args.location, tables, c)
        except BqUnavailableError as exc:
            emit_need_data("/tmp/retail_forecast_data", "discovery", discovery_queries, reason=str(exc))

    art_cols = schema.get(tables["articles"], set())
    store_cols = schema.get(tables["stores"], set())
    rng_cols = schema.get(tables["ranging"], set())
    sales_cols = schema.get(tables["sales"], set())
    plan_cols = schema.get(tables["commercial_plan"], set())

    if not art_cols or not sales_cols or not rng_cols:
        raise RuntimeError(
            f"Missing core tables in {args.project}.{args.dataset}. Found tables: {sorted(schema.keys())}. "
            "Pass --schema-map if your retailer uses custom table names."
        )

    caps = {
        "has_article_status": c["article_status"] in art_cols,
        "has_stores": bool(store_cols),
        "has_region_cluster": bool(store_cols) and (c["region_cluster"] in store_cols),
        "has_plan": (not args.ignore_plan) and bool(plan_cols) and (c["plan_date"] in plan_cols),
        "has_plan_cluster": bool(plan_cols) and (c["region_cluster"] in plan_cols),
        "has_plan_depth": bool(plan_cols) and (c["promo_depth_pct"] in plan_cols),
        "has_plan_price": bool(plan_cols) and (c["planned_price"] in plan_cols),
        "has_plan_reg_price": bool(plan_cols) and (c["regular_price"] in plan_cols),
        "has_plan_promo_type": bool(plan_cols) and (c["promo_type"] in plan_cols),
        "has_plan_is_promo": bool(plan_cols) and (c["is_promo"] in plan_cols),
        "has_sales_promo_type": c["promo_type"] in sales_cols,
        "has_sales_is_promo": c["is_promo"] in sales_cols,
        "has_sales_price": c["sku_price"] in sales_cols,
        "has_sales_reg_price": c["regular_price"] in sales_cols,
        "has_on_order": c["on_order_qty"] in rng_cols,
        "has_lead_time": c["lead_time_days"] in rng_cols,
        "has_case_pack": c["case_pack_qty"] in art_cols,
        "has_shelf_life": c["shelf_life_days"] in art_cols,
        "has_vendor_funding": c["vendor_funding_pct"] in art_cols,
        "has_supplier": c["supplier_name"] in art_cols,
    }

    if args.backtest:
        run_backtest(args, tables, c, caps, max_date_str, data_dir=data_dir, emit_sql=args.emit_sql)
        return

    grain = args.grain
    if grain == "cluster" and not caps["has_region_cluster"]:
        grain = "sku"
    clamped_from = None
    if grain == "store" and not args.sku and args.top_skus > 5:
        clamped_from = args.top_skus
        args.top_skus = 5

    end_date_expr = f"DATE('{max_date_str}')"
    start_date_expr = f"DATE_SUB({end_date_expr}, INTERVAL 180 DAY)"

    fq_articles = f"`{args.project}.{args.dataset}.{tables['articles']}`"
    fq_stores = f"`{args.project}.{args.dataset}.{tables['stores']}`"
    fq_ranging = f"`{args.project}.{args.dataset}.{tables['ranging']}`"
    fq_sales = f"`{args.project}.{args.dataset}.{tables['sales']}`"
    fq_plan = f"`{args.project}.{args.dataset}.{tables['commercial_plan']}`"

    filters = []
    if caps["has_article_status"]:
        filters.append(f"a.{c['article_status']} = 'ACTIVE'")
    if args.category:
        filters.append(f"a.{c['category_name']} = '{sql_escape(args.category)}'")
    if args.subcategory:
        filters.append(f"a.{c['subcategory_name']} = '{sql_escape(args.subcategory)}'")
    if args.sku:
        filters.append(f"a.{c['sku_nbr']} = '{sql_escape(args.sku)}'")
    where_articles = " AND ".join(filters) if filters else "1=1"

    elast_ctes = build_elasticity_ctes(fq_sales, fq_articles, fq_stores, c, caps, start_date_expr, end_date_expr)

    reg_expr = f"COALESCE(s.{c['regular_price']}, a.{c['price']})" if caps["has_sales_reg_price"] else f"a.{c['price']}"
    hist_depth_expr = (
        f"GREATEST(0.0, LEAST(0.75, SAFE_DIVIDE({reg_expr} - s.{c['sku_price']}, NULLIF({reg_expr}, 0))))"
        if caps["has_sales_price"] else "0.0"
    )

    if grain == "cluster":
        grid_cte = f"""
        grain_dims AS (
          SELECT DISTINCT r.{c['sku_nbr']} AS sku_nbr, st.{c['region_cluster']} AS grain_key
          FROM {fq_ranging} r
          JOIN {fq_stores} st ON r.{c['store_id']} = st.{c['store_id']}
          WHERE r.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
            AND r.{c['ranging_status']} IN ('RA', 'LOW', 'OOS')
        ),
        calendar_grid AS (
          SELECT gd.sku_nbr, gd.grain_key, d AS sales_date
          FROM grain_dims gd
          CROSS JOIN UNNEST(GENERATE_DATE_ARRAY({start_date_expr}, {end_date_expr})) AS d
        ),
        sales_scoped AS (
          SELECT
            s.{c['sku_nbr']} AS sku_nbr,
            st.{c['region_cluster']} AS grain_key,
            DATE(s.{c['transaction_dt']}) AS sales_date,
            SUM(s.{c['sku_units_sold']}) AS units,
            AVG({hist_depth_expr}) AS hist_depth,
            AVG({reg_expr}) AS hist_reg_price
          FROM {fq_sales} s
          JOIN {fq_stores} st ON s.{c['store_id']} = st.{c['store_id']}
          JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
          WHERE s.{c['transaction_dt']} >= TIMESTAMP({start_date_expr})
            AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD({end_date_expr}, INTERVAL 1 DAY))
            AND s.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
          GROUP BY 1, 2, 3
        ),"""
        inv_group = f"r.{c['sku_nbr']} AS sku_nbr, st.{c['region_cluster']} AS grain_key"
        inv_from = f"{fq_ranging} r JOIN {fq_stores} st ON r.{c['store_id']} = st.{c['store_id']}"
    elif grain == "store":
        grid_cte = f"""
        grain_dims AS (
          SELECT DISTINCT r.{c['sku_nbr']} AS sku_nbr, r.{c['store_id']} AS grain_key
          FROM {fq_ranging} r
          WHERE r.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
            AND r.{c['ranging_status']} IN ('RA', 'LOW', 'OOS')
        ),
        calendar_grid AS (
          SELECT gd.sku_nbr, gd.grain_key, d AS sales_date
          FROM grain_dims gd
          CROSS JOIN UNNEST(GENERATE_DATE_ARRAY({start_date_expr}, {end_date_expr})) AS d
        ),
        sales_scoped AS (
          SELECT
            s.{c['sku_nbr']} AS sku_nbr,
            s.{c['store_id']} AS grain_key,
            DATE(s.{c['transaction_dt']}) AS sales_date,
            SUM(s.{c['sku_units_sold']}) AS units,
            AVG({hist_depth_expr}) AS hist_depth,
            AVG({reg_expr}) AS hist_reg_price
          FROM {fq_sales} s
          JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
          WHERE s.{c['transaction_dt']} >= TIMESTAMP({start_date_expr})
            AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD({end_date_expr}, INTERVAL 1 DAY))
            AND s.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
          GROUP BY 1, 2, 3
        ),"""
        inv_group = f"r.{c['sku_nbr']} AS sku_nbr, r.{c['store_id']} AS grain_key"
        inv_from = f"{fq_ranging} r"
    else:
        grid_cte = f"""
        calendar_grid AS (
          SELECT t.sku_nbr, 'NATIONAL' AS grain_key, d AS sales_date
          FROM top_skus t
          CROSS JOIN UNNEST(GENERATE_DATE_ARRAY({start_date_expr}, {end_date_expr})) AS d
        ),
        sales_scoped AS (
          SELECT
            s.{c['sku_nbr']} AS sku_nbr,
            'NATIONAL' AS grain_key,
            DATE(s.{c['transaction_dt']}) AS sales_date,
            SUM(s.{c['sku_units_sold']}) AS units,
            AVG({hist_depth_expr}) AS hist_depth,
            AVG({reg_expr}) AS hist_reg_price
          FROM {fq_sales} s
          JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
          WHERE s.{c['transaction_dt']} >= TIMESTAMP({start_date_expr})
            AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD({end_date_expr}, INTERVAL 1 DAY))
            AND s.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
          GROUP BY 1, 2, 3
        ),"""
        inv_group = f"r.{c['sku_nbr']} AS sku_nbr, 'NATIONAL' AS grain_key"
        inv_from = f"{fq_ranging} r"

    # Build future commercial_plan projection (continuous promo_depth_pct + regular_price + planned_price)
    if caps["has_plan"]:
        p_reg_expr = f"COALESCE(p.{c['regular_price']}, a.{c['price']})" if caps["has_plan_reg_price"] else f"a.{c['price']}"
        p_sell_expr = f"COALESCE(p.{c['planned_price']}, {p_reg_expr})" if caps["has_plan_price"] else p_reg_expr
        if caps["has_plan_depth"]:
            p_depth_expr = f"GREATEST(0.0, LEAST(0.75, COALESCE(p.{c['promo_depth_pct']}, SAFE_DIVIDE({p_reg_expr} - {p_sell_expr}, NULLIF({p_reg_expr}, 0)), 0.0)))"
        else:
            p_depth_expr = f"GREATEST(0.0, LEAST(0.75, COALESCE(SAFE_DIVIDE({p_reg_expr} - {p_sell_expr}, NULLIF({p_reg_expr}, 0)), 0.0)))"
        p_is_promo_expr = f"COALESCE(p.{c['is_promo']}, {p_depth_expr} >= 0.05)" if caps["has_plan_is_promo"] else f"({p_depth_expr} >= 0.05)"
        p_type_expr = f"p.{c['promo_type']}" if caps["has_plan_promo_type"] else f"IF({p_is_promo_expr}, CONCAT('PROMO_', CAST(ROUND(100*{p_depth_expr}) AS STRING)), 'NONE')"

        if grain == "cluster" and caps["has_plan_cluster"]:
            future_plan_cte = f"""
            future_plan AS (
              SELECT
                p.{c['sku_nbr']} AS sku_nbr,
                p.{c['region_cluster']} AS grain_key,
                p.{c['plan_date']} AS plan_date,
                {p_depth_expr} AS plan_depth,
                {p_reg_expr} AS plan_reg_price,
                {p_sell_expr} AS plan_sell_price,
                {p_is_promo_expr} AS plan_is_promo,
                {p_type_expr} AS plan_promo_type
              FROM {fq_plan} p
              JOIN {fq_articles} a ON p.{c['sku_nbr']} = a.{c['sku_nbr']}
              WHERE p.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
                AND p.{c['plan_date']} > {end_date_expr}
                AND p.{c['plan_date']} <= DATE_ADD({end_date_expr}, INTERVAL {args.horizon} DAY)
            ),"""
        elif grain == "store" and caps["has_plan_cluster"] and caps["has_region_cluster"]:
            future_plan_cte = f"""
            future_plan AS (
              SELECT
                p.{c['sku_nbr']} AS sku_nbr,
                st.{c['store_id']} AS grain_key,
                p.{c['plan_date']} AS plan_date,
                {p_depth_expr} AS plan_depth,
                {p_reg_expr} AS plan_reg_price,
                {p_sell_expr} AS plan_sell_price,
                {p_is_promo_expr} AS plan_is_promo,
                {p_type_expr} AS plan_promo_type
              FROM {fq_plan} p
              JOIN {fq_stores} st ON p.{c['region_cluster']} = st.{c['region_cluster']}
              JOIN {fq_articles} a ON p.{c['sku_nbr']} = a.{c['sku_nbr']}
              WHERE p.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
                AND p.{c['plan_date']} > {end_date_expr}
                AND p.{c['plan_date']} <= DATE_ADD({end_date_expr}, INTERVAL {args.horizon} DAY)
            ),"""
        else:
            future_plan_cte = f"""
            future_plan AS (
              SELECT
                p.{c['sku_nbr']} AS sku_nbr,
                'NATIONAL' AS grain_key,
                p.{c['plan_date']} AS plan_date,
                AVG({p_depth_expr}) AS plan_depth,
                AVG({p_reg_expr}) AS plan_reg_price,
                AVG({p_sell_expr}) AS plan_sell_price,
                LOGICAL_OR({p_is_promo_expr}) AS plan_is_promo,
                STRING_AGG(DISTINCT IF({p_is_promo_expr}, {p_type_expr}, NULL), ', ') AS plan_promo_type
              FROM {fq_plan} p
              JOIN {fq_articles} a ON p.{c['sku_nbr']} = a.{c['sku_nbr']}
              WHERE p.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
                AND p.{c['plan_date']} > {end_date_expr}
                AND p.{c['plan_date']} <= DATE_ADD({end_date_expr}, INTERVAL {args.horizon} DAY)
              GROUP BY 1, 2, 3
            ),"""
    else:
        future_plan_cte = """
        future_plan AS (
          SELECT CAST(NULL AS STRING) AS sku_nbr, CAST(NULL AS STRING) AS grain_key,
                 CAST(NULL AS DATE) AS plan_date, 0.0 AS plan_depth,
                 CAST(NULL AS FLOAT64) AS plan_reg_price, CAST(NULL AS FLOAT64) AS plan_sell_price,
                 FALSE AS plan_is_promo, CAST(NULL AS STRING) AS plan_promo_type
          LIMIT 0
        ),"""

    on_order_expr = f"SUM(r.{c['on_order_qty']})" if caps["has_on_order"] else "0"
    lead_time_expr = f"AVG(r.{c['lead_time_days']})" if caps["has_lead_time"] else "5.0"
    case_pack_expr = f"a.{c['case_pack_qty']}" if caps["has_case_pack"] else "12"
    shelf_life_expr = f"a.{c['shelf_life_days']}" if caps["has_shelf_life"] else "CAST(NULL AS INT64)"
    vf_expr = f"COALESCE(a.{c['vendor_funding_pct']}, 0.0)" if caps["has_vendor_funding"] else "0.0"
    supplier_expr = f"a.{c['supplier_name']}" if caps["has_supplier"] else "'Unknown'"
    shortfall_filter = "" if args.all_skus else "WHERE f.plan_forecast_units > inv.total_soh"
    ac_factor = 1.0 + 2.0 * DAILY_ERR_RHO

    sql = f"""
    WITH
    {elast_ctes}
    top_skus AS (
      SELECT s.{c['sku_nbr']} AS sku_nbr
      FROM {fq_sales} s
      JOIN {fq_articles} a ON s.{c['sku_nbr']} = a.{c['sku_nbr']}
      WHERE s.{c['transaction_dt']} >= TIMESTAMP({start_date_expr})
        AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD({end_date_expr}, INTERVAL 1 DAY))
        AND {where_articles}
      GROUP BY s.{c['sku_nbr']}
      ORDER BY SUM(s.{c['sku_units_sold']}) DESC
      LIMIT {args.top_skus}
    ),
    {grid_cte}
    {future_plan_cte}
    daily_panel AS (
      SELECT
        g.sku_nbr,
        g.grain_key,
        g.sales_date,
        a.{c['category_name']} AS category_name,
        a.{c['price']} AS list_price,
        COALESCE(s.units, 0.0) AS daily_units,
        COALESCE(s.hist_depth, 0.0) AS hist_depth,
        COALESCE(s.hist_reg_price, a.{c['price']}) AS hist_reg_price,
        ce.alpha_depth,
        ce.trough_mult,
        ce.reg_price_elast
      FROM calendar_grid g
      JOIN {fq_articles} a ON g.sku_nbr = a.{c['sku_nbr']}
      JOIN cat_elasticity ce ON a.{c['category_name']} = ce.category_name
      LEFT JOIN sales_scoped s
        ON g.sku_nbr = s.sku_nbr AND g.grain_key = s.grain_key AND g.sales_date = s.sales_date
    ),
    hist_anchor AS (
      SELECT sku_nbr, grain_key,
             AVG(hist_reg_price) AS avg_hist_reg_price,
             MAX(IF(sales_date > DATE_SUB({end_date_expr}, INTERVAL 7 DAY) AND hist_depth >= 0.35, 1, 0)) AS recent_end_deep_promo
      FROM daily_panel
      GROUP BY 1, 2
    ),
    daily_depromoted AS (
      SELECT
        dp.sku_nbr,
        dp.grain_key,
        dp.sales_date,
        SAFE_DIVIDE(
          dp.daily_units,
          GREATEST(0.35,
            (1.0 + dp.alpha_depth * POW(dp.hist_depth, {DEPTH_GAMMA}))
            * IF(dp.hist_depth < 0.03 AND COALESCE(
                MAX(IF(dp.hist_depth >= 0.35, 1, 0)) OVER (
                  PARTITION BY dp.sku_nbr, dp.grain_key
                  ORDER BY UNIX_DATE(dp.sales_date)
                  RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING
                ), 0) = 1, dp.trough_mult, 1.0)
            * POW(SAFE_DIVIDE(dp.hist_reg_price, NULLIF(ha.avg_hist_reg_price, 0)), dp.reg_price_elast)
          )
        ) AS clean_base_units
      FROM daily_panel dp
      JOIN hist_anchor ha USING (sku_nbr, grain_key)
    ),
    raw_forecast AS (
      SELECT
        sku_nbr,
        grain_key,
        DATE(forecast_timestamp) AS plan_date,
        GREATEST(forecast_value, 0.0) AS base_units,
        GREATEST(prediction_interval_upper_bound - prediction_interval_lower_bound, 0.0) / 2.0 AS half_width
      FROM AI.FORECAST(
        TABLE daily_depromoted,
        data_col => 'clean_base_units',
        timestamp_col => 'sales_date',
        id_cols => ['sku_nbr', 'grain_key'],
        horizon => {args.horizon},
        confidence_level => 0.8
      )
    ),
    forecast_with_plan AS (
      SELECT
        f.sku_nbr,
        f.grain_key,
        f.plan_date,
        f.base_units,
        f.half_width,
        COALESCE(fp.plan_depth, 0.0) AS plan_depth,
        COALESCE(fp.plan_reg_price, a.{c['price']}) AS plan_reg_price,
        COALESCE(fp.plan_sell_price, a.{c['price']}) AS plan_sell_price,
        COALESCE(fp.plan_is_promo, FALSE) AS plan_is_promo,
        fp.plan_promo_type,
        ce.alpha_depth,
        ce.trough_mult,
        ce.reg_price_elast,
        ha.avg_hist_reg_price,
        ha.recent_end_deep_promo
      FROM raw_forecast f
      JOIN {fq_articles} a ON f.sku_nbr = a.{c['sku_nbr']}
      JOIN cat_elasticity ce ON a.{c['category_name']} = ce.category_name
      JOIN hist_anchor ha ON f.sku_nbr = ha.sku_nbr AND f.grain_key = ha.grain_key
      LEFT JOIN future_plan fp
        ON f.sku_nbr = fp.sku_nbr AND f.grain_key = fp.grain_key AND f.plan_date = fp.plan_date
    ),
    forecast_scored AS (
      SELECT
        *,
        (1.0 + alpha_depth * POW(plan_depth, {DEPTH_GAMMA}))
        * IF(
            plan_depth < 0.03 AND (
              COALESCE(MAX(IF(plan_depth >= 0.35, 1, 0)) OVER (
                PARTITION BY sku_nbr, grain_key
                ORDER BY UNIX_DATE(plan_date)
                RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING
              ), 0) = 1
              OR (DATE_DIFF(plan_date, {end_date_expr}, DAY) <= 7 AND recent_end_deep_promo = 1)
            ),
            trough_mult,
            1.0
          )
        * POW(SAFE_DIVIDE(plan_reg_price, NULLIF(avg_hist_reg_price, 0)), reg_price_elast) AS plan_mult
      FROM forecast_with_plan
    ),
    forecast_agg AS (
      SELECT
        sku_nbr,
        grain_key,
        ROUND(SUM(base_units), 1) AS baseline_forecast_units,
        ROUND(SUM(base_units * plan_mult), 1) AS plan_forecast_units,
        -- Scale P10/P90 by plan_mult and apply autocorrelation-adjusted horizon variance
        ROUND(GREATEST(SUM(base_units * plan_mult) - SQRT({ac_factor} * SUM(POW(half_width * plan_mult, 2))), 0.0), 1) AS forecast_p10,
        ROUND(SUM(base_units * plan_mult) + SQRT({ac_factor} * SUM(POW(half_width * plan_mult, 2))), 1) AS forecast_p90,
        ROUND(SAFE_DIVIDE(SUM(base_units * plan_mult * plan_sell_price), NULLIF(SUM(base_units * plan_mult), 0)), 2) AS avg_planned_sell_price,
        COUNTIF(plan_is_promo) AS upcoming_promo_days,
        STRING_AGG(DISTINCT IF(plan_is_promo, plan_promo_type, NULL), ', ') AS upcoming_promo_types,
        ROUND(MAX(alpha_depth), 2) AS learned_alpha_depth
      FROM forecast_scored
      GROUP BY sku_nbr, grain_key
    ),
    inventory AS (
      SELECT
        {inv_group},
        SUM(r.{c['soh']}) AS total_soh,
        {on_order_expr} AS total_on_order,
        {lead_time_expr} AS avg_lead_time_days,
        COUNTIF(r.{c['ranging_status']} = 'OOS') AS oos_stores,
        COUNTIF(r.{c['ranging_status']} = 'LOW') AS low_stores
      FROM {inv_from}
      WHERE r.{c['ranging_status']} IN ('RA', 'LOW', 'OOS')
        AND r.{c['sku_nbr']} IN (SELECT sku_nbr FROM top_skus)
      GROUP BY 1, 2
    )
    SELECT
      a.{c['sku_nbr']} AS sku_nbr,
      a.{c['sku_name']} AS sku_name,
      f.grain_key,
      a.{c['category_name']} AS category_name,
      a.{c['subcategory_name']} AS subcategory_name,
      {supplier_expr} AS supplier_name,
      inv.total_soh,
      inv.total_on_order,
      f.baseline_forecast_units,
      f.plan_forecast_units,
      f.forecast_p10,
      f.forecast_p90,
      f.avg_planned_sell_price,
      f.learned_alpha_depth,
      f.upcoming_promo_days,
      f.upcoming_promo_types,
      ROUND(f.plan_forecast_units - inv.total_soh, 1) AS gross_shortfall,
      ROUND(f.plan_forecast_units - (inv.total_soh + inv.total_on_order), 1) AS net_shortfall,
      ROUND(SAFE_DIVIDE(inv.total_soh, f.plan_forecast_units / {float(args.horizon)}), 1) AS days_of_cover,
      ROUND(inv.avg_lead_time_days, 1) AS avg_lead_time_days,
      -- Price stockout revenue & GM risk at actual planned selling price (not inflated list price)
      ROUND(GREATEST(f.plan_forecast_units - inv.total_soh, 0) * COALESCE(f.avg_planned_sell_price, a.{c['price']}), 2) AS revenue_at_risk_aud,
      ROUND(GREATEST(f.plan_forecast_units - inv.total_soh, 0) * (COALESCE(f.avg_planned_sell_price, a.{c['price']}) - a.{c['unit_cost']} + a.{c['unit_cost']} * {vf_expr}), 2) AS gm_at_risk_aud,
      CAST(CEIL(SAFE_DIVIDE(GREATEST(f.plan_forecast_units - (inv.total_soh + inv.total_on_order), 0), {case_pack_expr})) * {case_pack_expr} AS INT64) AS rec_order_units,
      {case_pack_expr} AS case_pack_qty,
      {shelf_life_expr} AS shelf_life_days,
      inv.oos_stores,
      inv.low_stores
    FROM forecast_agg f
    JOIN inventory inv USING (sku_nbr, grain_key)
    JOIN {fq_articles} a ON f.sku_nbr = a.{c['sku_nbr']}
    {shortfall_filter}
    ORDER BY revenue_at_risk_aud DESC, gross_shortfall DESC;
    """
    if data_dir:
        fc_file = find_data_file(data_dir, "forecast")
        if args.emit_sql or not fc_file:
            emit_need_data(data_dir, "extract", [("forecast", sql)])
        rows = load_table_rows(fc_file)
    else:
        rows = run_bq_query(sql, args.project, args.location)
    capabilities = {
        "grain": grain,
        "commercial_plan_applied": caps["has_plan"],
        "empirical_baseline_decomposition": caps["has_sales_price"] and (caps["has_sales_reg_price"] or caps["has_sales_is_promo"]),
        "planned_price_risk_valuation": caps["has_plan"] and caps["has_plan_price"],
        "vendor_funding_scan_down_included": caps["has_vendor_funding"],
        "shelf_life_detected": caps["has_shelf_life"],
        "custom_schema_map": bool(args.schema_map),
        "top_skus_clamped_from": clamped_from,
    }

    if args.format == "json":
        print(json.dumps({"schema_capabilities": capabilities, "rows": rows}, indent=2))
        return

    if not rows:
        print(f"No {grain}-level rows found where forecasted demand exceeds current SOH.")
        return

    plan_note = (
        "Includes upcoming promotional calendar"
        if caps["has_plan"]
        else "Baseline demand only (no promotional calendar table detected)"
    )
    print(f"### {args.horizon}-Day Stockout Action List (`{grain}` level)\n")
    print(f"*{plan_note}*")
    if clamped_from:
        print(f"*Note: `--grain store` without `--sku` focused on top {args.top_skus} SKUs (from {clamped_from}) for fast turnaround.*")
    print("")
    total_rev_risk = 0.0
    total_gm_risk = 0.0

    if args.detailed:
        print("| SKU | Grain | Product | SOH | On Order | Clean Base | Plan Fcst (P10–P90) | Promo Days | Shortfall | DOC (d) | Lead (d) | Rev at Risk ($) | Rec Order | Urgency |")
        print("| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |")
        for r in rows[:40]:
            doc = float(r.get("days_of_cover") or 0)
            lead = float(r.get("avg_lead_time_days") or 0)
            gross = float(r.get("gross_shortfall") or 0)
            net = float(r.get("net_shortfall") or 0)
            promo_days = int(float(r.get("upcoming_promo_days") or 0))
            rev_risk = float(r.get("revenue_at_risk_aud") or 0)
            gm_risk = float(r.get("gm_at_risk_aud") or 0)
            total_rev_risk += rev_risk
            total_gm_risk += gm_risk
            if gross <= 0:
                urgency = "OK"
            elif doc < lead and promo_days > 0:
                urgency = "CRITICAL (DOC < Lead + PROMO)"
            elif doc < lead:
                urgency = "CRITICAL (DOC < Lead)"
            elif net > 0:
                urgency = "HIGH (Net Shortfall)"
            else:
                urgency = "WATCH (Covered by PO)"
            print(
                f"| `{r['sku_nbr']}` | {r['grain_key']} | {r['sku_name']} | {r['total_soh']} | {r['total_on_order']} | "
                f"{r['baseline_forecast_units']} | **{r['plan_forecast_units']}** ({r['forecast_p10']}–{r['forecast_p90']}) | {promo_days} | **{r['gross_shortfall']}** | "
                f"{doc:.1f} | {lead:.1f} | ${rev_risk:,.2f} | {r['rec_order_units']} | {urgency} |"
            )
    else:
        print("| Product | Area | On Hand | Forecasted Demand | Days Left | Order Now | Action |")
        print("| :--- | :--- | ---: | ---: | :---: | ---: | :--- |")
        for r in rows[:25]:
            doc = float(r.get("days_of_cover") or 0)
            lead = float(r.get("avg_lead_time_days") or 0)
            gross = float(r.get("gross_shortfall") or 0)
            net = float(r.get("net_shortfall") or 0)
            promo_days = int(float(r.get("upcoming_promo_days") or 0))
            rev_risk = float(r.get("revenue_at_risk_aud") or 0)
            gm_risk = float(r.get("gm_at_risk_aud") or 0)
            rec_u = int(float(r.get("rec_order_units") or 0))
            cp = max(1, int(float(r.get("case_pack_qty") or 12)))
            ctns = rec_u // cp
            total_rev_risk += rev_risk
            total_gm_risk += gm_risk
            order_str = f"{ctns} ctns ({rec_u} u)" if rec_u > 0 else "Covered by PO"
            if gross <= 0:
                action = "In Stock"
            elif doc < lead and promo_days > 0:
                action = f"Expedite — runs out before {lead:.0f}d delivery (promo)"
            elif doc < lead:
                action = f"Expedite — runs out before {lead:.0f}d delivery"
            elif net > 0:
                action = "Place Top-Up Order" + (" (promo)" if promo_days > 0 else "")
            else:
                action = "Monitor — incoming PO covers gap" + (" (promo)" if promo_days > 0 else "")
            print(
                f"| {r['sku_name']} (`{r['sku_nbr']}`) | {r['grain_key']} | {r['total_soh']} | "
                f"**{float(r['plan_forecast_units']):.0f}** | {doc:.1f}d | {order_str} | {action} |"
            )

    print(f"\n**Sales at Risk (at planned price):** ${total_rev_risk:,.2f} | **Profit at Risk:** ${total_gm_risk:,.2f}")
    if not args.detailed:
        print("*(Pass `--detailed` or `--format json` for P10–P90 intervals, clean baselines, and elasticity diagnostics.)*")


if __name__ == "__main__":
    main()
