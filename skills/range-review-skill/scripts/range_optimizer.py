#!/usr/bin/env python3
"""Schema-Adaptive Integrated Constrained Category Range & Shelf-Space Optimizer (Altitude 4).

Implements retail assortment and shelf-space operations research with ZERO external dependencies (Python 3 stdlib; works with BigQuery MCP/connector `--data-dir`, `bq` CLI, or `google-cloud-bigquery` SDK):
  - Schema-extensible: auto-discovers optional columns via INFORMATION_SCHEMA.COLUMNS
    and supports --schema-map JSON overrides for custom retailer table/column names.
  - Partition-pruned BigQuery SQL (direct TIMESTAMP bounds on transaction_dt).
  - Grain-aware: runs nationally OR scoped to a specific store format (--store-type)
    or demographic/region cluster (--region-cluster).
  - De-confounded baselines & promo parity:
      * Computes YoY same-13-week trend on NON-PROMO (regular-price) velocity when
        is_promo exists so promo calendar timing does not masquerade as organic trend.
      * Uses trailing oos_days_13w for historical OOS de-censoring when present.
      * Uses deduplicated trip-mission stratified non-promo basket halo (upper bound).
      * Computes NPD analog velocity via distribution-normalized ROS (units/store/wk)
        and analog realized-to-list price ratio (eliminating promo-asymmetry bias).
      * Optional --forecast-json ingests Altitude 2 (run_stockout_forecast.py) output
        so forward demand signals directly guide hero facing allocation.
  - Hübner & Schaal (2017) joint SKU selection + facing allocation with diminishing
    space elasticity D_i(f_i) = D_base * (f_i / f_ref)^beta.
  - Dynamic Nested Multinomial Logit (MNL) segment saturation (Kök & Fisher 2007):
    spend-normalized choice utility and segment-depth-calibrated outside option v0_g.
  - Operational realism: perishable case-pack shrink penalty inside the objective
    plus delist SOH clearance markdown cost reporting.
  - 4-Regime Portfolio Robustness Envelope: stress-tests the recommended range under
    Zero Halo, Higher Cannibalization, Low Space Elasticity (beta=0.10), and
    Conservative NPD Momentum (0.95x), tagging actions as NO_REGRET_CORE vs.
    CLUSTER_TRIAL_CANDIDATE.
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
    "sku_dim_y": "sku_dim_y",
    "sku_dim_z": "sku_dim_z",
    "sku_volume": "sku_volume",
    "default_facings": "default_facings",
    "case_pack_qty": "case_pack_qty",
    "supplier_id": "supplier_id",
    "supplier_name": "supplier_name",
    "article_status": "article_status",
    "shelf_life_days": "shelf_life_days",
    "vendor_funding_pct": "vendor_funding_pct",
    "store_id": "store_id",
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


def _run_bq_via_sdk(sql: str, project: str, location: str, max_rows: int = 50000):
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
    if len(rows) >= max_rows:
        print(f"WARNING: Query returned max_rows={max_rows}; results may be truncated.", file=sys.stderr)
    return rows


def run_bq_query(sql: str, project: str, location: str, max_rows: int = 50000):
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
            # Fall back to Python SDK before switching to MCP offline mode
            return _run_bq_via_sdk(sql, project, location, max_rows=max_rows)
        raise RuntimeError(f"BigQuery query failed:\n{combined}")
    out = proc.stdout.strip()
    rows = json.loads(out) if out else []
    if len(rows) >= max_rows:
        print(f"WARNING: Query returned max_rows={max_rows}; results may be truncated.", file=sys.stderr)
    return rows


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
    return (
        f"SELECT CAST(MAX(DATE({c['transaction_dt']})) AS STRING) AS end_date,\n"
        f"       DATE_DIFF(MAX(DATE({c['transaction_dt']})), MIN(DATE({c['transaction_dt']})), DAY) AS history_days\n"
        f"FROM {fq_sales}"
    )


def introspect_schema(project: str, dataset: str, location: str):
    rows = run_bq_query(build_schema_sql(project, dataset), project, location, max_rows=5000)
    return parse_schema_rows(rows)


def sql_escape(val: str) -> str:
    return val.replace("\\", "\\\\").replace("'", "\\'")


def load_forecast_signals(path):
    """Load optional Altitude 2 JSON output (run_stockout_forecast.py --format json)."""
    if not path:
        return {}
    with open(path, "r", encoding="utf-8") as f:
        raw = json.load(f)
    rows = raw.get("rows", raw if isinstance(raw, list) else [])
    signals = {}
    for r in rows:
        sku = r.get("sku_nbr")
        if not sku:
            continue
        plan_fc = float(r.get("plan_forecast_units") or 0.0)
        gross_sf = float(r.get("gross_shortfall") or 0.0)
        entry = signals.setdefault(sku, {"plan_forecast_units": 0.0, "has_shortfall": False})
        entry["plan_forecast_units"] += plan_fc
        if gross_sf > 0:
            entry["has_shortfall"] = True
    return signals


def load_scope_data(
    project, dataset, location, tables, c, schema,
    category=None, subcategories=None, store_type=None, region_cluster=None,
    data_dir=None, emit_sql=False, date_bounds_rows=None,
):
    art_cols = schema.get(tables["articles"], set())
    store_cols = schema.get(tables["stores"], set())
    rng_cols = schema.get(tables["ranging"], set())
    sales_cols = schema.get(tables["sales"], set())

    if not art_cols or not sales_cols or not rng_cols:
        raise RuntimeError(
            f"Missing core tables in {project}.{dataset}. Found: {sorted(schema.keys())}. "
            "Pass --schema-map if your retailer uses custom table names."
        )

    caps = {
        "has_stores": bool(store_cols),
        "has_store_type": bool(store_cols) and (c["store_type"] in store_cols),
        "has_region_cluster": bool(store_cols) and (c["region_cluster"] in store_cols),
        "has_oos_days_13w": c["oos_days_13w"] in rng_cols,
        "has_basket_halo": (c["basket_key"] in sales_cols) and (c["transaction_total"] in sales_cols),
        "has_is_promo": c["is_promo"] in sales_cols,
        "has_loyalty": c["loyalty_member_id"] in sales_cols,
        "has_shelf_life": c["shelf_life_days"] in art_cols,
        "has_vendor_funding": c["vendor_funding_pct"] in art_cols,
        "has_article_status": c["article_status"] in art_cols,
        "has_dim_x": c["sku_dim_x"] in art_cols,
        "has_volume": c["sku_volume"] in art_cols,
        "has_cold": c["is_cold_chain"] in art_cols,
        "has_pl": c["is_private_label"] in art_cols,
        "has_default_facings": c["default_facings"] in art_cols,
        "has_case_pack": c["case_pack_qty"] in art_cols,
        "has_supplier": (c["supplier_id"] in art_cols) and (c["supplier_name"] in art_cols),
        "has_brand": c["brand_name"] in art_cols,
    }

    fq_articles = f"`{project}.{dataset}.{tables['articles']}`"
    fq_stores = f"`{project}.{dataset}.{tables['stores']}`"
    fq_ranging = f"`{project}.{dataset}.{tables['ranging']}`"
    fq_sales = f"`{project}.{dataset}.{tables['sales']}`"

    # Fetch date bounds once so main scan uses direct TIMESTAMP partition pruning
    if date_bounds_rows is not None:
        b_rows = date_bounds_rows
    else:
        b_rows = run_bq_query(
            build_date_bounds_sql(project, dataset, tables, c),
            project, location, max_rows=5,
        )
    if not b_rows or not b_rows[0].get("end_date"):
        raise RuntimeError("No transaction rows found in sales table (missing end_date).")
    end_date_str = str(b_rows[0]["end_date"])[:10]
    history_days = int(float(b_rows[0].get("history_days") or 0))

    where_parts = []
    if category:
        where_parts.append(f"a.{c['category_name']} = '{sql_escape(category)}'")
    if subcategories:
        escaped = ", ".join("'" + sql_escape(s.strip()) + "'" for s in subcategories)
        where_parts.append(f"a.{c['subcategory_name']} IN ({escaped})")
    scope_where = " AND ".join(where_parts) if where_parts else "1=1"

    store_filters = []
    if store_type:
        if not caps["has_store_type"]:
            raise RuntimeError(f"--store-type requested, but {tables['stores']}.{c['store_type']} not found.")
        store_filters.append(f"st.{c['store_type']} = '{sql_escape(store_type)}'")
    if region_cluster:
        if not caps["has_region_cluster"]:
            raise RuntimeError(f"--region-cluster requested, but {tables['stores']}.{c['region_cluster']} not found.")
        store_filters.append(f"st.{c['region_cluster']} = '{sql_escape(region_cluster)}'")

    if store_filters:
        store_scope_cte = f"""
        scoped_stores AS (
          SELECT st.{c['store_id']} AS store_id,
                 {f"st.{c['store_type']}" if caps['has_store_type'] else "'ALL'"} AS store_type
          FROM {fq_stores} st
          WHERE {" AND ".join(store_filters)}
        ),"""
        rng_store_join = f"JOIN scoped_stores ss_st ON r.{c['store_id']} = ss_st.store_id"
        sales_store_join = f"JOIN scoped_stores ss_st ON s.{c['store_id']} = ss_st.store_id"
        stratum_prefix = f"CONCAT(ss_st.store_type, '_', IF(EXTRACT(DAYOFWEEK FROM s.{c['transaction_dt']}) IN (1, 7), 'WKND', 'WKDAY'))"
    elif caps["has_store_type"]:
        store_scope_cte = ""
        rng_store_join = ""
        sales_store_join = f"LEFT JOIN {fq_stores} st ON s.{c['store_id']} = st.{c['store_id']}"
        stratum_prefix = f"CONCAT(COALESCE(st.{c['store_type']}, 'ALL'), '_', IF(EXTRACT(DAYOFWEEK FROM s.{c['transaction_dt']}) IN (1, 7), 'WKND', 'WKDAY'))"
    else:
        store_scope_cte = ""
        rng_store_join = ""
        sales_store_join = ""
        stratum_prefix = f"IF(EXTRACT(DAYOFWEEK FROM s.{c['transaction_dt']}) IN (1, 7), 'WKND', 'WKDAY')"

    oos_days_expr = (
        f"AVG(IF(r.{c['ranging_status']} IN ('RA', 'LOW', 'OOS'), CAST(r.{c['oos_days_13w']} AS FLOAT64), NULL))"
        if caps["has_oos_days_13w"] else "CAST(NULL AS FLOAT64)"
    )
    other_bask_expr = f"(s.{c['transaction_total']} - s.{c['sku_subtotal']})" if caps["has_basket_halo"] else "0.0"
    is_promo_sel = f"COALESCE(s.{c['is_promo']}, FALSE)" if caps["has_is_promo"] else "FALSE"

    if caps["has_basket_halo"]:
        trip_tier_cte = f"""
        basket_tiers AS (
          SELECT
            s.{c['basket_key']} AS basket_key,
            CASE WHEN COUNT(*) <= 2 THEN 'TOP_UP' WHEN COUNT(*) <= 4 THEN 'MEDIUM' ELSE 'WEEKLY_SHOP' END AS trip_tier
          FROM {fq_sales} s
          WHERE s.{c['transaction_dt']} >= TIMESTAMP(DATE_SUB(DATE('{end_date_str}'), INTERVAL 364 DAY))
            AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD(DATE('{end_date_str}'), INTERVAL 1 DAY))
          GROUP BY 1
        ),"""
        bt_join = f"LEFT JOIN basket_tiers bt ON s.{c['basket_key']} = bt.basket_key"
        stratum_expr = f"CONCAT({stratum_prefix}, '_', COALESCE(bt.trip_tier, 'MEDIUM'))"
    else:
        trip_tier_cte = ""
        bt_join = ""
        stratum_expr = stratum_prefix

    if caps["has_loyalty"]:
        loyalty_cte = """
        loyalty AS (
          SELECT
            sku_nbr,
            COUNT(DISTINCT loyalty_member_id) AS unique_members,
            COUNTIF(trips >= 2) AS repeat_members
          FROM (
            SELECT s.sku_nbr, s.loyalty_member_id, COUNT(DISTINCT s.basket_key) AS trips
            FROM sales_52w s
            WHERE s.loyalty_member_id IS NOT NULL AND s.loyalty_member_id != ''
            GROUP BY 1, 2
          )
          GROUP BY sku_nbr
        ),"""
    else:
        loyalty_cte = "loyalty AS (SELECT CAST(NULL AS STRING) AS sku_nbr, 0 AS unique_members, 0 AS repeat_members),"

    sql = f"""
    WITH
    {store_scope_cte}
    {trip_tier_cte}
    scoped_articles AS (
      SELECT
        a.{c['sku_nbr']} AS sku_nbr,
        a.{c['sku_name']} AS sku_name,
        a.{c['category_id']} AS category_id,
        a.{c['category_name']} AS category_name,
        a.{c['subcategory_id']} AS subcategory_id,
        a.{c['subcategory_name']} AS subcategory_name,
        a.{c['segment_id']} AS segment_id,
        a.{c['segment_name']} AS segment_name,
        {f"a.{c['brand_name']}" if caps['has_brand'] else "'Unknown'"} AS brand_name,
        {f"a.{c['is_private_label']}" if caps['has_pl'] else "FALSE"} AS is_private_label,
        a.{c['price']} AS price,
        a.{c['unit_cost']} AS unit_cost,
        a.{c['gross_margin_pct']} AS gross_margin_pct,
        {f"a.{c['is_cold_chain']}" if caps['has_cold'] else "FALSE"} AS is_cold_chain,
        {f"a.{c['sku_dim_x']}" if caps['has_dim_x'] else "10.0"} AS sku_dim_x,
        {f"a.{c['sku_volume']}" if caps['has_volume'] else "500.0"} AS sku_volume,
        {f"a.{c['default_facings']}" if caps['has_default_facings'] else "2"} AS default_facings,
        {f"a.{c['case_pack_qty']}" if caps['has_case_pack'] else "12"} AS case_pack_qty,
        {f"a.{c['supplier_id']}" if caps['has_supplier'] else "'SUP000'"} AS supplier_id,
        {f"a.{c['supplier_name']}" if caps['has_supplier'] else "'Unknown'"} AS supplier_name,
        {f"a.{c['article_status']}" if caps['has_article_status'] else "'ACTIVE'"} AS article_status,
        {f"a.{c['shelf_life_days']}" if caps['has_shelf_life'] else "CAST(NULL AS INT64)"} AS shelf_life_days,
        {f"a.{c['vendor_funding_pct']}" if caps['has_vendor_funding'] else "0.0"} AS vendor_funding_pct
      FROM {fq_articles} a
      WHERE {scope_where}
    ),
    ranging AS (
      SELECT
        r.{c['sku_nbr']} AS sku_nbr,
        COUNTIF(r.{c['ranging_status']} IN ('RA', 'LOW', 'OOS')) AS ranged_stores,
        COUNTIF(r.{c['ranging_status']} IN ('LOW', 'OOS')) AS low_oos_stores,
        AVG(IF(r.{c['current_facings']} > 0, CAST(r.{c['current_facings']} AS FLOAT64), NULL)) AS avg_facings,
        SUM(IF(r.{c['ranging_status']} IN ('RA', 'LOW', 'OOS'), r.{c['soh']}, 0)) AS total_soh,
        {oos_days_expr} AS avg_oos_days_13w
      FROM {fq_ranging} r
      {rng_store_join}
      WHERE r.{c['sku_nbr']} IN (SELECT sku_nbr FROM scoped_articles)
      GROUP BY 1
    ),
    -- Partition-pruned single scan covering trailing 455 days (L52W, L13W, L13W_LY)
    sales_455d AS (
      SELECT
        s.{c['sku_nbr']} AS sku_nbr,
        DATE(s.{c['transaction_dt']}) AS txn_date,
        s.{c['sku_units_sold']} AS units,
        s.{c['sku_subtotal']} AS rev,
        s.{c['gross_margin']} AS gm,
        {is_promo_sel} AS is_promo,
        {f"s.{c['basket_key']}" if caps['has_basket_halo'] else "CAST(ROW_NUMBER() OVER() AS STRING)"} AS basket_key,
        {f"s.{c['loyalty_member_id']}" if caps['has_loyalty'] else "CAST(NULL AS STRING)"} AS loyalty_member_id,
        {other_bask_expr} AS other_basket_val,
        {stratum_expr} AS stratum_key
      FROM {fq_sales} s
      {sales_store_join}
      {bt_join}
      WHERE s.{c['transaction_dt']} >= TIMESTAMP(DATE_SUB(DATE('{end_date_str}'), INTERVAL 455 DAY))
        AND s.{c['transaction_dt']} < TIMESTAMP(DATE_ADD(DATE('{end_date_str}'), INTERVAL 1 DAY))
        AND s.{c['sku_nbr']} IN (SELECT sku_nbr FROM scoped_articles)
    ),
    sales_52w AS (
      SELECT * FROM sales_455d WHERE txn_date > DATE_SUB(DATE('{end_date_str}'), INTERVAL 364 DAY)
    ),
    -- Deduplicate to 1 row per non-promo basket so large baskets do not overweight stratum baseline
    stratum_baskets AS (
      SELECT basket_key, ANY_VALUE(stratum_key) AS stratum_key, AVG(other_basket_val) AS basket_other_val
      FROM sales_52w
      WHERE NOT is_promo
      GROUP BY 1
    ),
    stratum_halo_base AS (
      SELECT stratum_key, AVG(basket_other_val) AS stratum_mean_other
      FROM stratum_baskets
      GROUP BY stratum_key
    ),
    s52 AS (
      SELECT
        s.sku_nbr,
        SUM(s.units) AS units_52w,
        SUM(s.rev) AS rev_52w,
        SUM(s.gm) AS gm_52w,
        COUNT(DISTINCT s.basket_key) AS baskets_52w,
        AVG(IF(NOT s.is_promo, s.other_basket_val - COALESCE(shb.stratum_mean_other, s.other_basket_val), NULL)) AS stratified_halo_prem,
        SUM(IF(s.txn_date > DATE_SUB(DATE('{end_date_str}'), INTERVAL 91 DAY), s.units, 0)) AS units_13w,
        SUM(IF(s.txn_date > DATE_SUB(DATE('{end_date_str}'), INTERVAL 91 DAY) AND NOT s.is_promo, s.units, 0)) AS units_13w_nonpromo
      FROM sales_52w s
      LEFT JOIN stratum_halo_base shb USING (stratum_key)
      GROUP BY s.sku_nbr
    ),
    s13_ly AS (
      SELECT
        sku_nbr,
        SUM(units) AS units_13w_ly,
        SUM(IF(NOT is_promo, units, 0)) AS units_13w_ly_nonpromo
      FROM sales_455d
      WHERE txn_date <= DATE_SUB(DATE('{end_date_str}'), INTERVAL 364 DAY)
        AND txn_date > DATE_SUB(DATE('{end_date_str}'), INTERVAL 455 DAY)
      GROUP BY sku_nbr
    ),
    {loyalty_cte}
    cat_gm_base AS (
      SELECT COALESCE(AVG(SAFE_DIVIDE(gm_52w, NULLIF(rev_52w, 0))), 0.35) AS mean_gm_pct FROM s52
    )
    SELECT
      a.*,
      COALESCE(r.ranged_stores, 0) AS ranged_stores,
      COALESCE(r.low_oos_stores, 0) AS low_oos_stores,
      COALESCE(r.avg_facings, CAST(a.default_facings AS FLOAT64)) AS avg_facings,
      COALESCE(r.total_soh, 0) AS total_soh,
      r.avg_oos_days_13w,
      COALESCE(s52.units_52w, 0) AS units_52w,
      COALESCE(s52.rev_52w, 0) AS rev_52w,
      COALESCE(s52.gm_52w, 0) AS gm_52w,
      COALESCE(s52.baskets_52w, 0) AS baskets_52w,
      COALESCE(s52.stratified_halo_prem, 0.0) AS stratified_halo_prem,
      COALESCE(s52.units_13w, 0) AS units_13w,
      COALESCE(s52.units_13w_nonpromo, 0) AS units_13w_nonpromo,
      COALESCE(s13_ly.units_13w_ly, 0) AS units_13w_ly,
      COALESCE(s13_ly.units_13w_ly_nonpromo, 0) AS units_13w_ly_nonpromo,
      COALESCE(l.unique_members, 0) AS unique_members,
      COALESCE(l.repeat_members, 0) AS repeat_members,
      cg.mean_gm_pct
    FROM scoped_articles a
    LEFT JOIN ranging r USING (sku_nbr)
    LEFT JOIN s52 USING (sku_nbr)
    LEFT JOIN s13_ly USING (sku_nbr)
    LEFT JOIN loyalty l USING (sku_nbr)
    CROSS JOIN cat_gm_base cg
    """
    if data_dir:
        scope_file = find_data_file(data_dir, "scope_data")
        if emit_sql or not scope_file:
            emit_need_data(data_dir, "extract", [("scope_data", sql)])
        rows = load_table_rows(scope_file)
    else:
        rows = run_bq_query(sql, project, location, max_rows=50000)
    return rows, caps, history_days


def load_llm_priors(path):
    """Load optional structured LLM semantic/merchant judgments per SKU (--llm-priors-json)."""
    if not path:
        return {}
    with open(path, "r", encoding="utf-8") as f:
        raw = json.load(f)
    return raw.get("skus", raw) if isinstance(raw, dict) else {}


def prepare_items(
    rows, caps, history_days, npd_momentum_mult=1.08,
    include_vendor_funding=False, forecast_signals=None, llm_priors=None
):
    """Build enriched item models with promo-controlled YoY trends, OOS recovery, ROS-normalized analogs, LLM semantic priors, and dynamic MNL."""
    actives = []
    npds = []
    has_yoy_history = history_days >= 450
    forecast_signals = forecast_signals or {}
    llm_priors = llm_priors or {}

    for r in rows:
        item = {
            "sku_nbr": r["sku_nbr"],
            "sku_name": r["sku_name"],
            "category_name": r["category_name"],
            "subcategory_id": r["subcategory_id"],
            "subcategory_name": r["subcategory_name"],
            "segment_id": r["segment_id"],
            "segment_name": r["segment_name"],
            "brand_name": r["brand_name"],
            "is_private_label": str(r["is_private_label"]).lower() == "true",
            "is_cold_chain": str(r["is_cold_chain"]).lower() == "true",
            "price": float(r["price"]),
            "unit_cost": float(r["unit_cost"]),
            "gm_pct": float(r["gross_margin_pct"]),
            "unit_gm": float(r["price"]) - float(r["unit_cost"]),
            "dim_x": float(r["sku_dim_x"]),
            "volume": float(r["sku_volume"]),
            "default_facings": int(float(r.get("default_facings") or 2)),
            "case_pack_qty": int(float(r.get("case_pack_qty") or 12)),
            "shelf_life_days": int(float(r["shelf_life_days"])) if r.get("shelf_life_days") is not None else None,
            "vendor_funding_pct": float(r.get("vendor_funding_pct") or 0.0),
            "supplier_id": r["supplier_id"],
            "supplier_name": r["supplier_name"],
            "status": r["article_status"],
            "ranged_stores": int(float(r.get("ranged_stores") or 0)),
            "low_oos_stores": int(float(r.get("low_oos_stores") or 0)),
            "total_soh": int(float(r.get("total_soh") or 0)),
            "avg_oos_days_13w": float(r["avg_oos_days_13w"]) if r.get("avg_oos_days_13w") is not None else None,
            "base_facings": max(1, min(5, int(round(float(r.get("avg_facings") or r.get("default_facings") or 2))))),
            "units_52w": float(r.get("units_52w") or 0.0),
            "rev_52w": float(r.get("rev_52w") or 0.0),
            "gm_52w": float(r.get("gm_52w") or 0.0),
            "baskets_52w": float(r.get("baskets_52w") or 0.0),
            "units_13w": float(r.get("units_13w") or 0.0),
            "units_13w_nonpromo": float(r.get("units_13w_nonpromo") or 0.0),
            "units_13w_ly": float(r.get("units_13w_ly") or 0.0),
            "units_13w_ly_nonpromo": float(r.get("units_13w_ly_nonpromo") or 0.0),
            "stratified_halo_prem": float(r.get("stratified_halo_prem") or 0.0),
            "mean_gm_pct": float(r.get("mean_gm_pct") or 0.35),
            "unique_members": int(float(r.get("unique_members") or 0)),
            "repeat_members": int(float(r.get("repeat_members") or 0)),
        }
        item["repeat_rate"] = (
            item["repeat_members"] / item["unique_members"] if item["unique_members"] > 0 else 0.12
        )

        # Promo-controlled YoY same-quarter trend: prefer non-promo velocity when available
        if has_yoy_history and caps["has_is_promo"] and item["units_13w_ly_nonpromo"] >= 12:
            yoy_ratio = item["units_13w_nonpromo"] / item["units_13w_ly_nonpromo"]
            item["yoy_trend_mult"] = min(1.28, max(0.82, 0.5 + 0.5 * yoy_ratio))
        elif has_yoy_history and item["units_13w_ly"] >= 15:
            yoy_ratio = item["units_13w"] / item["units_13w_ly"]
            item["yoy_trend_mult"] = min(1.28, max(0.82, 0.5 + 0.5 * yoy_ratio))
        else:
            item["yoy_trend_mult"] = 1.0

        # Historical 13-week OOS de-censoring
        if item["avg_oos_days_13w"] is not None:
            in_stock_days = max(55.0, 91.0 - item["avg_oos_days_13w"])
            item["oos_recovery_mult"] = min(1.25, 91.0 / in_stock_days)
        else:
            oos_ratio = item["low_oos_stores"] / max(item["ranged_stores"], 1)
            item["oos_recovery_mult"] = 1.0 + 0.10 * min(1.0, oos_ratio)

        item["space_beta"] = 0.20 if item["is_cold_chain"] else 0.17
        vendor_unit_bonus = (item["unit_cost"] * item["vendor_funding_pct"]) if include_vendor_funding else 0.0

        if item["status"] == "ACTIVE":
            if item["ranged_stores"] <= 0:
                continue
            item["ref_facings"] = item["base_facings"]
            # Scale numerical floor by store footprint (avoids distorting small-format clusters)
            min_units_floor = max(2.0, 0.25 * item["ranged_stores"])
            fwd_mult = 1.0
            sig = forecast_signals.get(item["sku_nbr"])
            if sig and sig["plan_forecast_units"] > 0 and item["units_52w"] > 0:
                # Blend forward 14d forecast daily run-rate against trailing 52W daily rate
                hist_14d = item["units_52w"] * (14.0 / 364.0)
                fwd_ratio = sig["plan_forecast_units"] / max(hist_14d, 1.0)
                fwd_mult = min(1.30, max(0.85, 0.6 + 0.4 * fwd_ratio))
            item["forecast_signal_mult"] = round(fwd_mult, 3)
            item["forecast_shortfall_flag"] = bool(sig and sig["has_shortfall"])
            item["base_units_at_ref"] = max(
                min_units_floor,
                item["units_52w"] * item["yoy_trend_mult"] * item["oos_recovery_mult"] * fwd_mult,
            )
            item["base_ros_at_ref"] = item["base_units_at_ref"] / (item["ranged_stores"] * 52.0)
            item["realized_price"] = item["rev_52w"] / item["units_52w"] if item["units_52w"] > 0 else item["price"] * 0.94
            item["realized_price_ratio"] = min(1.00, max(0.75, item["realized_price"] / max(item["price"], 0.01)))
            base_unit_gm = item["gm_52w"] / item["units_52w"] if item["units_52w"] > 0 else item["unit_gm"] * 0.92
            item["realized_unit_gm"] = base_unit_gm + vendor_unit_bonus
            emp_upb = min(4.0, max(1.0, item["units_52w"] / max(item["baskets_52w"], 1.0))) if item["baskets_52w"] > 0 else 1.35
            item["units_per_basket"] = emp_upb
            halo_prem = max(0.0, item["stratified_halo_prem"]) if caps["has_basket_halo"] else 0.0
            item["halo_gm_per_unit"] = (halo_prem * 0.09 * item["mean_gm_pct"]) / emp_upb
            actives.append(item)
        else:
            npds.append(item)

    if not actives:
        raise RuntimeError("No ACTIVE ranged incumbent SKUs found in the specified scope.")

    # Distribution-normalized ROS lookalike analog forecasting with promo-parity pricing for CANDIDATE_NPD
    avg_ranged = sum(a["ranged_stores"] for a in actives) / len(actives)
    target_ranged_npd = max(1, int(round(avg_ranged)))
    for npd in npds:
        scored = []
        for a in actives:
            sim = 0.0
            if a["segment_id"] == npd["segment_id"]:
                sim += 0.40
            elif a["subcategory_id"] == npd["subcategory_id"]:
                sim += 0.25
            sim += 0.20 * max(0.0, 1.0 - abs(npd["price"] - a["price"]) / max(npd["price"], a["price"], 0.01))
            sim += 0.15 * max(0.0, 1.0 - abs(npd["volume"] - a["volume"]) / max(npd["volume"], a["volume"], 1.0))
            if a["is_cold_chain"] == npd["is_cold_chain"]:
                sim += 0.10
            if a["brand_name"] == npd["brand_name"]:
                sim += 0.15
            elif a["is_private_label"] == npd["is_private_label"]:
                sim += 0.10
            scored.append((sim, a))
        scored.sort(key=lambda x: x[0], reverse=True)
        top_k = scored[:10]
        w_sum = sum(s for s, _ in top_k)

        # Normalize on per-store ROS (not raw network units) so analogs with heterogeneous distribution compare cleanly
        analog_ros_sorted = sorted(a["base_ros_at_ref"] for _, a in top_k)
        cap_ros = analog_ros_sorted[min(len(analog_ros_sorted) - 1, int(0.80 * len(analog_ros_sorted)))]
        w_ros = sum(s * min(a["base_ros_at_ref"], cap_ros) for s, a in top_k) / max(w_sum, 1e-9)
        w_ref_f = sum(s * a["ref_facings"] for s, a in top_k) / max(w_sum, 1e-9)
        w_halo = sum(s * a["halo_gm_per_unit"] for s, a in top_k) / max(w_sum, 1e-9)
        w_price_ratio = sum(s * a["realized_price_ratio"] for s, a in top_k) / max(w_sum, 1e-9)

        vendor_unit_bonus = (npd["unit_cost"] * npd["vendor_funding_pct"]) if include_vendor_funding else 0.0
        p_npd = llm_priors.get(npd["sku_nbr"], {}) if isinstance(llm_priors, dict) else {}
        eff_npd_mult = (
            max(0.40, min(1.35, float(p_npd["commercial_fit_mult"])))
            if p_npd.get("commercial_fit_mult") is not None
            else npd_momentum_mult
        )
        npd["ref_facings"] = max(1.0, w_ref_f)
        npd["ranged_stores"] = target_ranged_npd
        npd["base_ros_at_ref"] = w_ros * eff_npd_mult
        npd["base_units_at_ref"] = npd["base_ros_at_ref"] * target_ranged_npd * 52.0
        npd["realized_price_ratio"] = w_price_ratio
        npd["realized_price"] = npd["price"] * w_price_ratio
        npd["realized_unit_gm"] = (npd["realized_price"] - npd["unit_cost"]) + vendor_unit_bonus
        npd["halo_gm_per_unit"] = w_halo
        npd["base_facings"] = 0
        npd["forecast_signal_mult"] = 1.0
        npd["forecast_shortfall_flag"] = False
        npd["top_analog_sku"] = top_k[0][1]["sku_nbr"]
        npd["top_analog_sim"] = round(top_k[0][0], 3)
        npd["llm_rejected"] = bool(p_npd.get("reject_candidate", False))
        npd["llm_variety_tag"] = p_npd.get("variety_tag")
        npd["llm_rationale"] = p_npd.get("rationale")
        npd["llm_fit_mult"] = round(eff_npd_mult, 3)

    all_items = actives + npds

    # Calibrate Dynamic Spend-Normalized Nested MNL Segment Saturation Parameters (M_g, v0_g):
    # - Denominate utility in spend-equivalent revenue (units * realized_price) so single cans and multipacks
    #   do not distort unit-based substitution.
    # - Calibrate outside-option share s0_g dynamically from segment SKU depth (crowded segments have lower
    #   walk-away / higher transfer; sparse niche segments have higher walk-away).
    seg_params = {}
    seg_base_rev = {}
    seg_sku_cnt = {}
    for a in actives:
        seg = a["segment_id"]
        seg_base_rev[seg] = seg_base_rev.get(seg, 0.0) + a["base_units_at_ref"] * a["realized_price"]
        seg_sku_cnt[seg] = seg_sku_cnt.get(seg, 0) + 1

    for seg, r_base in seg_base_rev.items():
        n_seg = seg_sku_cnt[seg]
        s0 = max(0.22, min(0.48, 0.46 - 0.06 * math.log1p(n_seg / 6.0)))
        v0 = (s0 / (1.0 - s0)) * max(r_base, 1.0)
        m_g = v0 + r_base
        seg_params[seg] = {"M": m_g, "v0": v0, "U_base": r_base, "outside_share": round(s0, 3), "sku_count": n_seg}

    # Tag top 5% repeat-loyalty active SKUs per subcategory as destination anchors,
    # PLUS any strategic/dietary/KVI anchors explicitly protected by LLM merchant review
    by_sub = {}
    for a in actives:
        by_sub.setdefault(a["subcategory_id"], []).append(a)
    for sub_items in by_sub.values():
        sub_items.sort(key=lambda x: x["gm_52w"] * (1.0 + x["repeat_rate"]), reverse=True)
        for idx, it in enumerate(sub_items):
            p_act = llm_priors.get(it["sku_nbr"], {}) if isinstance(llm_priors, dict) else {}
            llm_prot = bool(p_act.get("protect_from_delist", False))
            it["llm_protected"] = llm_prot
            it["llm_rationale"] = p_act.get("rationale")
            it["llm_rejected"] = False
            it["llm_variety_tag"] = p_act.get("variety_tag")
            it["is_destination_anchor"] = (idx < max(2, int(0.05 * len(sub_items)))) or llm_prot
    for npd in npds:
        npd["is_destination_anchor"] = False
        npd["llm_protected"] = False

    return actives, npds, all_items, seg_params, has_yoy_history


def compute_shrink_penalty_per_unit(it, eff_units):
    """Estimate expected perishable spoilage cost per unit for chilled/short-life SKUs (<=90d shelf life)."""
    sl = it.get("shelf_life_days")
    if sl is None or sl <= 0 or eff_units <= 0:
        return 0.0
    if (not it.get("is_cold_chain")) and sl > 90:
        return 0.0
    store_daily_u = eff_units / max(it["ranged_stores"] * 364.0, 1.0)
    case_turn_days = it["case_pack_qty"] / max(store_daily_u, 1e-4)
    if case_turn_days <= sl:
        return 0.0
    # Conservative spoilage fraction assuming partial split-case / markdown recovery, capped at 18% of cost
    spoil_frac = min(0.18, 0.12 * ((case_turn_days - sl) / max(case_turn_days, 1.0)))
    return it["unit_cost"] * spoil_frac


def evaluate_portfolio(
    facings_map, items_by_sku, seg_params, mode="balanced",
    base_gm_pct=None, halo_mult=1.0, beta_override=None, v0_scale=1.0,
    npd_vel_scale=1.0, include_shrink_penalty=True
):
    """Evaluate spend-normalized Nested-MNL net sales, net GM, halo GM, shrink penalty, and space consumption."""
    seg_u = {}
    sku_u = {}
    total_skus = total_facings = cold_facings = pl_skus = new_npd_count = 0
    total_linear_cm = 0.0
    total_network_linear_cm = 0.0
    seg_counts = {}

    for sku, f in facings_map.items():
        if f <= 0:
            continue
        it = items_by_sku[sku]
        total_skus += 1
        total_facings += f
        total_linear_cm += it["dim_x"] * f
        total_network_linear_cm += it["dim_x"] * f * max(it["ranged_stores"], 1)
        if it["is_cold_chain"]:
            cold_facings += f
        if it["is_private_label"]:
            pl_skus += 1
        if it["status"] == "CANDIDATE_NPD":
            new_npd_count += 1
        seg = it["segment_id"]
        seg_counts[seg] = seg_counts.get(seg, 0) + 1
        beta = beta_override if beta_override is not None else it["space_beta"]
        vel_s = npd_vel_scale if it["status"] == "CANDIDATE_NPD" else 1.0
        raw_u = (it["base_units_at_ref"] * vel_s) * ((f / it["ref_facings"]) ** beta)
        u_spend = raw_u * it["realized_price"]
        sku_u[sku] = u_spend
        seg_u[seg] = seg_u.get(seg, 0.0) + u_spend

    net_sales = net_gm = net_halo_gm = total_shrink_cost = 0.0
    sku_metrics = {}
    for sku, u_spend in sku_u.items():
        it = items_by_sku[sku]
        seg = it["segment_id"]
        sp = seg_params[seg]
        u_tot = seg_u[seg]
        v0_eff = sp["v0"] * v0_scale
        m_eff = v0_eff + sp["U_base"]
        sc = m_eff / (v0_eff + max(u_tot, 1e-9))
        eff_rev = sc * u_spend
        eff_units = eff_rev / max(it["realized_price"], 0.01)

        vel_s = npd_vel_scale if it["status"] == "CANDIDATE_NPD" else 1.0
        shrink_per_u = compute_shrink_penalty_per_unit(it, it["base_units_at_ref"] * vel_s) if include_shrink_penalty else 0.0
        shrink_c = eff_units * shrink_per_u
        s_gm = (eff_units * it["realized_unit_gm"]) - shrink_c
        s_halo = eff_units * it["halo_gm_per_unit"] * halo_mult
        net_sales += eff_rev
        net_gm += s_gm
        net_halo_gm += s_halo
        total_shrink_cost += shrink_c
        sku_metrics[sku] = {
            "eff_units": eff_units,
            "net_rev": eff_rev,
            "net_gm": s_gm,
            "net_halo_gm": s_halo,
            "shrink_cost": shrink_c,
        }

    avg_gm_pct = net_gm / max(net_sales, 1e-9)
    ref_gm_pct = base_gm_pct if base_gm_pct is not None else avg_gm_pct
    if mode == "sales":
        objective = net_sales
    elif mode == "margin":
        objective = net_gm
    else:
        objective = 0.65 * net_gm + 0.35 * (net_sales * ref_gm_pct) + net_halo_gm

    return {
        "objective": objective,
        "net_sales": net_sales,
        "net_gm": net_gm,
        "net_halo_gm": net_halo_gm,
        "total_shrink_cost": total_shrink_cost,
        "gm_pct": avg_gm_pct,
        "total_skus": total_skus,
        "total_facings": total_facings,
        "total_linear_cm": total_linear_cm,
        "total_network_linear_cm": total_network_linear_cm,
        "cold_facings": cold_facings,
        "pl_skus": pl_skus,
        "pl_share": pl_skus / max(total_skus, 1),
        "new_npd_count": new_npd_count,
        "seg_counts": seg_counts,
        "sku_metrics": sku_metrics,
    }


def is_feasible(eval_res, constraints, required_segments):
    if eval_res["total_skus"] > constraints["max_skus"]:
        return False
    if eval_res["total_skus"] < constraints.get("min_skus", 1):
        return False
    if eval_res["total_facings"] > constraints["max_facings"]:
        return False
    if eval_res["total_linear_cm"] > constraints["max_linear_cm"] + 1e-6:
        return False
    if eval_res["cold_facings"] > constraints["max_cold_facings"]:
        return False
    if eval_res["pl_share"] + 1e-9 < constraints["min_pl_share"]:
        return False
    if eval_res["new_npd_count"] > constraints["max_new_listings"]:
        return False
    for seg in required_segments:
        if eval_res["seg_counts"].get(seg, 0) < 1:
            return False
    return True


def optimize_scenario(
    baseline_facings, items_by_sku, seg_params, constraints, required_segments, mode,
    base_gm_pct=None, halo_mult=1.0, beta_override=None, v0_scale=1.0, npd_vel_scale=1.0,
    max_iters=300
):
    """Fast exact incremental multi-neighborhood local search (O(1) per candidate move)."""
    cur = dict(baseline_facings)
    all_skus = list(items_by_sku.keys())

    # Precompute approximate per-unit shrink adjustment from base velocity (exact evaluated at end)
    base_shrink_per_u = {}
    for sku, it in items_by_sku.items():
        vel_s = npd_vel_scale if it["status"] == "CANDIDATE_NPD" else 1.0
        base_shrink_per_u[sku] = compute_shrink_penalty_per_unit(it, it["base_units_at_ref"] * vel_s)

    def sku_contrib(sku, f):
        if f <= 0:
            return (0.0, 0.0, 0.0, 0.0)
        it = items_by_sku[sku]
        beta = beta_override if beta_override is not None else it["space_beta"]
        vel_s = npd_vel_scale if it["status"] == "CANDIDATE_NPD" else 1.0
        raw_u = (it["base_units_at_ref"] * vel_s) * ((f / it["ref_facings"]) ** beta)
        u_spend = raw_u * it["realized_price"]
        eff_unit_gm = it["realized_unit_gm"] - base_shrink_per_u[sku]
        return (u_spend, u_spend, raw_u * eff_unit_gm, raw_u * it["halo_gm_per_unit"] * halo_mult)

    def seg_totals(seg, u, wr, wg, wh):
        if u <= 1e-12:
            return (0.0, 0.0, 0.0)
        sp = seg_params[seg]
        v0_eff = sp["v0"] * v0_scale
        m_eff = v0_eff + sp["U_base"]
        sc = m_eff / (v0_eff + u)
        return (sc * wr, sc * wg, sc * wh)

    seg_u = {s: 0.0 for s in seg_params}
    seg_wr = {s: 0.0 for s in seg_params}
    seg_wg = {s: 0.0 for s in seg_params}
    seg_wh = {s: 0.0 for s in seg_params}
    seg_cnt = {s: 0 for s in seg_params}
    variety_cnt = {}
    tot_skus = tot_facings = cold_facings = pl_skus = new_npds = 0
    tot_cm = 0.0

    for sku, f in cur.items():
        if f <= 0:
            continue
        it = items_by_sku[sku]
        seg = it["segment_id"]
        u, wr, wg, wh = sku_contrib(sku, f)
        seg_u[seg] += u
        seg_wr[seg] += wr
        seg_wg[seg] += wg
        seg_wh[seg] += wh
        seg_cnt[seg] += 1
        tot_skus += 1
        tot_facings += f
        tot_cm += it["dim_x"] * f
        if it["is_cold_chain"]:
            cold_facings += f
        if it["is_private_label"]:
            pl_skus += 1
        if it["status"] == "CANDIDATE_NPD":
            new_npds += 1
            vt = it.get("llm_variety_tag")
            if vt:
                variety_cnt[vt] = variety_cnt.get(vt, 0) + 1

    seg_rev, seg_gm, seg_halo = {}, {}, {}
    net_sales = net_gm = net_halo = 0.0
    for seg in seg_params:
        r, g, h = seg_totals(seg, seg_u[seg], seg_wr[seg], seg_wg[seg], seg_wh[seg])
        seg_rev[seg], seg_gm[seg], seg_halo[seg] = r, g, h
        net_sales += r
        net_gm += g
        net_halo += h

    ref_gm_pct = base_gm_pct if base_gm_pct is not None else (net_gm / max(net_sales, 1e-9))

    def calc_obj(ns, ng, nh):
        if mode == "sales":
            return ns
        if mode == "margin":
            return ng
        return 0.65 * ng + 0.35 * (ns * ref_gm_pct) + nh

    def mode_val(rev, gm):
        if mode == "sales":
            return rev
        if mode == "margin":
            return gm
        return 0.65 * gm + 0.35 * (rev * ref_gm_pct)

    cur_obj = calc_obj(net_sales, net_gm, net_halo)

    def eval_delta(changes):
        d_skus = d_fac = d_cold = d_pl = d_npd = 0
        d_cm = 0.0
        touched = {}
        d_variety = {}
        max_per_var = constraints.get("max_per_variety", 3)
        for sku, new_f in changes:
            old_f = cur.get(sku, 0)
            if old_f == new_f:
                continue
            it = items_by_sku[sku]
            if new_f > 0 and it.get("llm_rejected"):
                return (False, -1e18)
            if new_f > 0 and it.get("forecast_shortfall_flag") and new_f < 2 and old_f >= 2:
                return (False, -1e18)
            seg = it["segment_id"]
            if seg not in touched:
                touched[seg] = [0.0, 0.0, 0.0, 0.0, 0]
            ou, owr, owg, owh = sku_contrib(sku, old_f)
            nu, nwr, nwg, nwh = sku_contrib(sku, new_f)
            t = touched[seg]
            t[0] += nu - ou
            t[1] += nwr - owr
            t[2] += nwg - owg
            t[3] += nwh - owh
            ds = (1 if new_f > 0 else 0) - (1 if old_f > 0 else 0)
            t[4] += ds
            d_skus += ds
            df = new_f - old_f
            d_fac += df
            d_cm += it["dim_x"] * df
            if it["is_cold_chain"]:
                d_cold += df
            if it["is_private_label"]:
                d_pl += ds
            if it["status"] == "CANDIDATE_NPD":
                d_npd += ds
                vt = it.get("llm_variety_tag")
                if vt and ds != 0:
                    d_variety[vt] = d_variety.get(vt, 0) + ds

        for vt, dv in d_variety.items():
            if variety_cnt.get(vt, 0) + dv > max_per_var:
                return (False, -1e18)

        n_skus = tot_skus + d_skus
        if n_skus > constraints["max_skus"] or n_skus < constraints.get("min_skus", 1):
            return (False, -1e18)
        if tot_facings + d_fac > constraints["max_facings"]:
            return (False, -1e18)
        if tot_cm + d_cm > constraints["max_linear_cm"] + 1e-6:
            return (False, -1e18)
        if cold_facings + d_cold > constraints["max_cold_facings"]:
            return (False, -1e18)
        if (pl_skus + d_pl) / n_skus + 1e-9 < constraints["min_pl_share"]:
            return (False, -1e18)
        if new_npds + d_npd > constraints["max_new_listings"]:
            return (False, -1e18)

        d_rev = d_gm = d_halo = 0.0
        for seg, (du, dwr, dwg, dwh, dcnt) in touched.items():
            if seg_cnt[seg] + dcnt < 1:
                return (False, -1e18)
            nr, ng, nh = seg_totals(seg, seg_u[seg] + du, seg_wr[seg] + dwr, seg_wg[seg] + dwg, seg_wh[seg] + dwh)
            d_rev += nr - seg_rev[seg]
            d_gm += ng - seg_gm[seg]
            d_halo += nh - seg_halo[seg]

        return (True, calc_obj(net_sales + d_rev, net_gm + d_gm, net_halo + d_halo))

    def apply_move(changes):
        nonlocal tot_skus, tot_facings, tot_cm, cold_facings, pl_skus, new_npds, net_sales, net_gm, net_halo, cur_obj
        touched_segs = set()
        for sku, new_f in changes:
            old_f = cur.get(sku, 0)
            if old_f == new_f:
                continue
            it = items_by_sku[sku]
            seg = it["segment_id"]
            touched_segs.add(seg)
            ou, owr, owg, owh = sku_contrib(sku, old_f)
            nu, nwr, nwg, nwh = sku_contrib(sku, new_f)
            seg_u[seg] += nu - ou
            seg_wr[seg] += nwr - owr
            seg_wg[seg] += nwg - owg
            seg_wh[seg] += nwh - owh
            ds = (1 if new_f > 0 else 0) - (1 if old_f > 0 else 0)
            seg_cnt[seg] += ds
            tot_skus += ds
            df = new_f - old_f
            tot_facings += df
            tot_cm += it["dim_x"] * df
            if it["is_cold_chain"]:
                cold_facings += df
            if it["is_private_label"]:
                pl_skus += ds
            if it["status"] == "CANDIDATE_NPD":
                new_npds += ds
                vt = it.get("llm_variety_tag")
                if vt and ds != 0:
                    variety_cnt[vt] = variety_cnt.get(vt, 0) + ds
            cur[sku] = new_f
        for seg in touched_segs:
            nr, ng, nh = seg_totals(seg, seg_u[seg], seg_wr[seg], seg_wg[seg], seg_wh[seg])
            net_sales += nr - seg_rev[seg]
            net_gm += ng - seg_gm[seg]
            net_halo += nh - seg_halo[seg]
            seg_rev[seg], seg_gm[seg], seg_halo[seg] = nr, ng, nh
        cur_obj = calc_obj(net_sales, net_gm, net_halo)

    for _ in range(max_iters):
        active_skus = [s for s, f in cur.items() if f > 0]
        unlisted_skus = [s for s in all_skus if cur.get(s, 0) == 0 and not items_by_sku[s].get("llm_rejected")]

        def active_prod(s):
            it = items_by_sku[s]
            if it["is_destination_anchor"]:
                return 1e9
            seg = it["segment_id"]
            sp = seg_params[seg]
            v0_eff = sp["v0"] * v0_scale
            sc = (v0_eff + sp["U_base"]) / (v0_eff + max(seg_u[seg], 1e-9))
            _, wr, wg, _ = sku_contrib(s, cur[s])
            return (sc * mode_val(wr, wg)) / max(it["dim_x"] * cur[s], 1.0)

        active_ranked = sorted(active_skus, key=active_prod)
        unlisted_ranked = sorted(
            unlisted_skus,
            key=lambda s: (
                items_by_sku[s]["base_units_at_ref"]
                * mode_val(items_by_sku[s]["realized_price"], items_by_sku[s]["realized_unit_gm"] - base_shrink_per_u[s])
                / max(items_by_sku[s]["dim_x"] * items_by_sku[s]["ref_facings"], 1.0)
            ),
            reverse=True,
        )

        best_changes = None
        best_obj = cur_obj
        weak_pool = [s for s in active_ranked[:60] if not items_by_sku[s]["is_destination_anchor"]]
        cand_pool = unlisted_ranked[:50]

        for out_sku in weak_pool:
            f_out = cur[out_sku]
            for in_sku in cand_pool:
                for f_in in sorted({1, min(2, f_out)}):
                    ch = [(out_sku, 0), (in_sku, f_in)]
                    ok, obj = eval_delta(ch)
                    if ok and obj > best_obj + 0.01:
                        best_obj, best_changes = obj, ch

        donors = [s for s in active_ranked[:60] if cur[s] > 1]
        receivers = sorted(
            [s for s in active_skus if cur[s] < 5],
            key=lambda s: items_by_sku[s]["base_units_at_ref"] * mode_val(
                items_by_sku[s]["realized_price"], items_by_sku[s]["realized_unit_gm"] - base_shrink_per_u[s]
            ),
            reverse=True,
        )[:40]
        for d_sku in donors[:30]:
            for r_sku in receivers[:30]:
                if d_sku == r_sku:
                    continue
                ch = [(d_sku, cur[d_sku] - 1), (r_sku, cur[r_sku] + 1)]
                ok, obj = eval_delta(ch)
                if ok and obj > best_obj + 0.01:
                    best_obj, best_changes = obj, ch

        for out_sku in weak_pool[:30]:
            freed = cur[out_sku]
            for r_sku in receivers[:25]:
                if out_sku == r_sku:
                    continue
                ch = [(out_sku, 0), (r_sku, min(5, cur[r_sku] + min(freed, 2)))]
                ok, obj = eval_delta(ch)
                if ok and obj > best_obj + 0.01:
                    best_obj, best_changes = obj, ch

        if tot_facings < constraints["max_facings"]:
            for r_sku in receivers:
                ch = [(r_sku, cur[r_sku] + 1)]
                ok, obj = eval_delta(ch)
                if ok and obj > best_obj + 0.01:
                    best_obj, best_changes = obj, ch

        if tot_skus < constraints["max_skus"] and tot_facings < constraints["max_facings"]:
            for in_sku in cand_pool:
                ch = [(in_sku, 1)]
                ok, obj = eval_delta(ch)
                if ok and obj > best_obj + 0.01:
                    best_obj, best_changes = obj, ch

        if best_changes is not None:
            apply_move(best_changes)
        else:
            break

    return cur, evaluate_portfolio(
        cur, items_by_sku, seg_params, mode, base_gm_pct=ref_gm_pct,
        halo_mult=halo_mult, beta_override=beta_override, v0_scale=v0_scale,
        npd_vel_scale=npd_vel_scale,
    )


def run_robustness_envelope(
    baseline_facings, opt_f, items_by_sku, seg_params, constraints, required_segments, base_gm_pct, npd_momentum_mult
):
    """Stress-test the recommended portfolio under 4 structural uncertainty regimes and tag No-Regret Core actions."""
    regimes = {
        "zero_halo": {"halo_mult": 0.0, "beta_override": None, "v0_scale": 1.0, "npd_vel_scale": 1.0},
        "higher_cannibalization": {"halo_mult": 1.0, "beta_override": None, "v0_scale": 0.70, "npd_vel_scale": 1.0},
        "low_space_elasticity_beta_010": {"halo_mult": 1.0, "beta_override": 0.10, "v0_scale": 1.0, "npd_vel_scale": 1.0},
        "conservative_npd_momentum_095": {
            "halo_mult": 1.0, "beta_override": None, "v0_scale": 1.0,
            "npd_vel_scale": 0.95 / max(npd_momentum_mult, 0.01),
        },
    }

    regime_summary = {}
    new_list_votes = {}
    delist_votes = {}

    for rname, kw in regimes.items():
        base_r = evaluate_portfolio(baseline_facings, items_by_sku, seg_params, "balanced", base_gm_pct=base_gm_pct, **kw)
        # Evaluate the recommended portfolio directly under the stressed physics
        held_r = evaluate_portfolio(opt_f, items_by_sku, seg_params, "balanced", base_gm_pct=base_gm_pct, **kw)
        # Also re-solve under the stressed physics to measure action stability (No-Regret Core)
        reopt_f, _ = optimize_scenario(
            baseline_facings, items_by_sku, seg_params, constraints, required_segments, "balanced",
            base_gm_pct=base_gm_pct, max_iters=120, **kw
        )
        for sku, fb in baseline_facings.items():
            fo_r = reopt_f.get(sku, 0)
            if fb == 0 and fo_r > 0:
                new_list_votes[sku] = new_list_votes.get(sku, 0) + 1
            elif fb > 0 and fo_r == 0:
                delist_votes[sku] = delist_votes.get(sku, 0) + 1

        regime_summary[rname] = {
            "net_sales_delta_aud": round(held_r["net_sales"] - base_r["net_sales"], 2),
            "net_gm_delta_aud": round(held_r["net_gm"] - base_r["net_gm"], 2),
            "net_gm_delta_pct": round(100.0 * (held_r["net_gm"] - base_r["net_gm"]) / max(base_r["net_gm"], 1.0), 2),
            "remains_gm_positive": (held_r["net_gm"] - base_r["net_gm"]) > 0,
        }

    return regime_summary, new_list_votes, delist_votes


def summarize_changes(baseline_f, opt_f, base_eval, opt_eval, items_by_sku, new_votes=None, del_votes=None):
    new_listings, delists, facing_changes, shrink_warnings = [], [], [], []
    new_votes = new_votes or {}
    del_votes = del_votes or {}
    total_clearance_cost = 0.0

    for sku, it in items_by_sku.items():
        fb = baseline_f.get(sku, 0)
        fo = opt_f.get(sku, 0)
        if fb == 0 and fo > 0:
            m = opt_eval["sku_metrics"][sku]
            store_daily_units = m["eff_units"] / max(it["ranged_stores"] * 364.0, 1.0)
            case_turn_days = it["case_pack_qty"] / max(store_daily_units, 1e-4)
            shrink_flag = (it["shelf_life_days"] is not None) and (case_turn_days > it["shelf_life_days"])
            if shrink_flag:
                shrink_warnings.append({
                    "sku_nbr": sku,
                    "sku_name": it["sku_name"],
                    "case_turn_days": round(case_turn_days, 1),
                    "shelf_life_days": it["shelf_life_days"],
                })
            votes = new_votes.get(sku, 0)
            new_listings.append({
                "sku_nbr": sku,
                "sku_name": it["sku_name"],
                "segment": it["segment_name"],
                "price_aud": it["price"],
                "expected_realized_price_aud": round(it["realized_price"], 2),
                "gm_pct": round(it["gm_pct"] * 100, 1),
                "is_private_label": it["is_private_label"],
                "rec_facings": fo,
                "linear_cm": round(fo * it["dim_x"], 1),
                "est_annual_net_rev_aud": round(m["net_rev"], 2),
                "est_annual_net_gm_aud": round(m["net_gm"], 2),
                "top_analog_sku": it.get("top_analog_sku"),
                "perishable_shrink_risk": shrink_flag,
                "robustness_votes": f"{votes}/4",
                "action_tier": "NO_REGRET_CORE" if votes >= 3 else "CLUSTER_TRIAL_CANDIDATE",
                "variety_tag": it.get("llm_variety_tag"),
                "merchant_rationale": it.get("llm_rationale"),
                "supplier_name": it["supplier_name"],
            })
        elif fb > 0 and fo == 0:
            mb = base_eval["sku_metrics"][sku]
            # One-time clearance markdown cost on remaining ranged SOH (~35% of wholesale cost)
            clearance_cost = round(it["total_soh"] * it["unit_cost"] * 0.35, 2)
            total_clearance_cost += clearance_cost
            votes = del_votes.get(sku, 0)
            delists.append({
                "sku_nbr": sku,
                "sku_name": it["sku_name"],
                "segment": it["segment_name"],
                "freed_facings": fb,
                "freed_linear_cm": round(fb * it["dim_x"], 1),
                "base_annual_rev_aud": round(mb["net_rev"], 2),
                "base_annual_gm_aud": round(mb["net_gm"], 2),
                "gm_per_cm_wk_aud": round(
                    mb["net_gm"] / max(max(it["ranged_stores"], 1) * fb * it["dim_x"] * 52.0, 1.0), 4
                ),
                "soh_on_hand": it["total_soh"],
                "est_clearance_cost_aud": clearance_cost,
                "robustness_votes": f"{votes}/4",
                "action_tier": "NO_REGRET_CORE" if votes >= 3 else "REVIEW_BEFORE_DELIST",
                "supplier_name": it["supplier_name"],
            })
        elif fb > 0 and fo > 0 and fb != fo:
            facing_changes.append({
                "sku_nbr": sku,
                "sku_name": it["sku_name"],
                "segment": it["segment_name"],
                "action": "EXPAND" if fo > fb else "COMPRESS",
                "base_facings": fb,
                "rec_facings": fo,
                "facing_delta": fo - fb,
                "low_oos_stores": it["low_oos_stores"],
                "forecast_signal_mult": it.get("forecast_signal_mult", 1.0),
            })

    new_listings.sort(key=lambda x: x["est_annual_net_gm_aud"], reverse=True)
    delists.sort(key=lambda x: x["gm_per_cm_wk_aud"])
    facing_changes.sort(key=lambda x: abs(x["facing_delta"]), reverse=True)
    return new_listings, delists, facing_changes, shrink_warnings, round(total_clearance_cost, 2)


def main():
    parser = argparse.ArgumentParser(description="Schema-Adaptive Integrated Category Range & Shelf-Space Optimizer")
    parser.add_argument("--project", default=os.environ.get("BQ_PROJECT_ID", "your-gcp-project-id"))
    parser.add_argument("--dataset", default=os.environ.get("BQ_DATASET", "retail_range_review"))
    parser.add_argument("--location", default=os.environ.get("BQ_LOCATION", "us-central1"))
    parser.add_argument("--schema-map", default=None, help="Optional JSON file mapping custom retailer table/column names")
    parser.add_argument("--forecast-json", default=None, help="Optional Altitude 2 JSON output from run_stockout_forecast.py --format json")
    parser.add_argument("--llm-priors-json", default=None, help="Optional JSON of structured LLM semantic/merchant judgments per SKU (commercial_fit_mult, protect_from_delist, reject_candidate, variety_tag, rationale)")
    parser.add_argument("--max-per-variety", type=int, default=3, help="Max new NPDs sharing the same LLM variety_tag (default: 3)")
    parser.add_argument("--category", default=None)
    parser.add_argument(
        "--subcategories",
        default="Functional & Energy Drinks,Better-For-You Snacks",
        help="Comma-separated subcategory_name list (default targets the 50 CANDIDATE_NPD scope)",
    )
    parser.add_argument("--store-type", default=None, help="Optional store_type scope (e.g. Hypermarket, Supermarket, Metro Express)")
    parser.add_argument("--region-cluster", default=None, help="Optional region_cluster scope (e.g. Metro, Suburban, Regional)")
    parser.add_argument("--max-new-listings", type=int, default=20, help="Max new CANDIDATE_NPD SKUs to list")
    parser.add_argument("--max-delist-pct", type=float, default=0.22, help="Max single-cycle SKU count reduction fraction (default: 0.22)")
    parser.add_argument("--max-skus", type=int, default=None, help="Optional max SKU count override (default: baseline)")
    parser.add_argument("--max-facings", type=int, default=None, help="Optional max total facings override (default: baseline)")
    parser.add_argument("--max-linear-cm", type=float, default=None, help="Optional max linear shelf cm override (default: baseline)")
    parser.add_argument("--min-pl-share", type=float, default=None, help="Optional minimum Private Label share [0-1] (default: baseline)")
    parser.add_argument("--scenario", choices=["all", "sales", "margin", "balanced"], default="all", help="Scenario(s) to optimize")
    parser.add_argument("--npd-momentum-mult", type=float, default=1.08, help="External local+overseas market momentum multiplier for NPDs")
    parser.add_argument("--include-vendor-funding", action="store_true", help="Include vendor_funding_pct in net-net commercial margin objective")
    parser.add_argument("--data-dir", default=None, help="Offline MCP/connector mode: directory holding pre-fetched BigQuery result files (schema.json, date_bounds.json, scope_data.json). If files are missing, writes DECLARE-free SQL files and exits 0 with a NEED_DATA manifest.")
    parser.add_argument("--emit-sql", action="store_true", help="Force-emit DECLARE-free SQL files for the current stage into --data-dir (or /tmp/range_review_data) without executing BigQuery.")
    parser.add_argument("--skip-robustness", action="store_true", help="Skip 4-regime robustness envelope for faster execution")
    args = parser.parse_args()

    validate_ident(args.project, "project")
    validate_ident(args.dataset, "dataset")
    tables, cols = load_schema_map(args.schema_map)
    forecast_signals = load_forecast_signals(args.forecast_json)
    llm_priors = load_llm_priors(args.llm_priors_json)
    subcats = [s.strip() for s in args.subcategories.split(",") if s.strip()] if args.subcategories and not args.category else None

    data_dir = args.data_dir or ("/tmp/range_review_data" if args.emit_sql else None)
    discovery_queries = [
        ("schema", build_schema_sql(args.project, args.dataset)),
        ("date_bounds", build_date_bounds_sql(args.project, args.dataset, tables, cols)),
    ]

    date_bounds_rows = None
    if data_dir:
        schema_file = find_data_file(data_dir, "schema")
        bounds_file = find_data_file(data_dir, "date_bounds")
        missing_disc = [
            (name, sql) for name, sql in discovery_queries
            if not find_data_file(data_dir, name)
        ]
        if missing_disc:
            emit_need_data(data_dir, "discovery", missing_disc)
        schema = parse_schema_rows(load_table_rows(schema_file))
        date_bounds_rows = load_table_rows(bounds_file)
    else:
        try:
            schema = introspect_schema(args.project, args.dataset, args.location)
        except BqUnavailableError as exc:
            emit_need_data("/tmp/range_review_data", "discovery", discovery_queries, reason=str(exc))

    rows, caps, history_days = load_scope_data(
        args.project, args.dataset, args.location, tables, cols, schema,
        category=args.category, subcategories=subcats,
        store_type=args.store_type, region_cluster=args.region_cluster,
        data_dir=data_dir, emit_sql=args.emit_sql, date_bounds_rows=date_bounds_rows,
    )
    if not rows:
        raise RuntimeError("No articles found for the specified scope.")

    actives, npds, all_items, seg_params, has_yoy = prepare_items(
        rows, caps, history_days,
        npd_momentum_mult=args.npd_momentum_mult,
        include_vendor_funding=args.include_vendor_funding,
        forecast_signals=forecast_signals,
        llm_priors=llm_priors,
    )
    items_by_sku = {it["sku_nbr"]: it for it in all_items}
    baseline_facings = {it["sku_nbr"]: (it["base_facings"] if it["status"] == "ACTIVE" else 0) for it in all_items}
    required_segments = sorted(seg_params.keys())

    base_eval = evaluate_portfolio(baseline_facings, items_by_sku, seg_params, mode="balanced")
    base_gm_pct = base_eval["gm_pct"]
    constraints = {
        "max_skus": args.max_skus if args.max_skus is not None else base_eval["total_skus"],
        "min_skus": max(len(required_segments), int(round(base_eval["total_skus"] * (1.0 - max(0.0, min(0.80, args.max_delist_pct)))))),
        "max_facings": args.max_facings if args.max_facings is not None else base_eval["total_facings"],
        "max_linear_cm": round(args.max_linear_cm, 2) if args.max_linear_cm is not None else round(base_eval["total_linear_cm"], 2),
        "max_cold_facings": base_eval["cold_facings"],
        "min_pl_share": round(args.min_pl_share, 4) if args.min_pl_share is not None else round(base_eval["pl_share"], 4),
        "max_new_listings": args.max_new_listings,
        "max_per_variety": args.max_per_variety,
    }

    modes = ("sales", "margin", "balanced") if args.scenario == "all" else (args.scenario,)
    raw_solutions = {}
    for mode in modes:
        raw_solutions[mode] = optimize_scenario(
            baseline_facings, items_by_sku, seg_params, constraints, required_segments, mode, base_gm_pct=base_gm_pct
        )

    if len(modes) > 1:
        for mode in modes:
            best_f, best_ev = raw_solutions[mode]
            for other_mode, (cand_f, _) in list(raw_solutions.items()):
                if other_mode == mode:
                    continue
                cand_ev = evaluate_portfolio(cand_f, items_by_sku, seg_params, mode, base_gm_pct=base_gm_pct)
                if is_feasible(cand_ev, constraints, required_segments) and cand_ev["objective"] > best_ev["objective"] + 0.01:
                    ref_f, ref_ev = optimize_scenario(
                        cand_f, items_by_sku, seg_params, constraints, required_segments, mode, base_gm_pct=base_gm_pct
                    )
                    if ref_ev["objective"] > best_ev["objective"]:
                        best_f, best_ev = ref_f, ref_ev
            raw_solutions[mode] = (best_f, best_ev)

    # Run 4-regime robustness envelope on the primary recommended scenario
    rec_mode = "balanced" if "balanced" in raw_solutions else modes[0]
    rec_f, _ = raw_solutions[rec_mode]
    robustness_summary, new_votes, del_votes = ({}, {}, {})
    if not args.skip_robustness:
        robustness_summary, new_votes, del_votes = run_robustness_envelope(
            baseline_facings, rec_f, items_by_sku, seg_params, constraints,
            required_segments, base_gm_pct, args.npd_momentum_mult,
        )

    scenarios_out = {}
    balanced_details = None
    for mode in modes:
        opt_f, opt_eval = raw_solutions[mode]
        rev_delta = opt_eval["net_sales"] - base_eval["net_sales"]
        gm_delta = opt_eval["net_gm"] - base_eval["net_gm"]
        halo_delta = opt_eval["net_halo_gm"] - base_eval["net_halo_gm"]
        nv = new_votes if mode == rec_mode else {}
        dv = del_votes if mode == rec_mode else {}
        new_l, del_l, fc_l, shrink_w, clearance_cost = summarize_changes(
            baseline_facings, opt_f, base_eval, opt_eval, items_by_sku, new_votes=nv, del_votes=dv
        )

        scenarios_out[mode] = {
            "annual_net_sales_aud": round(opt_eval["net_sales"], 2),
            "net_sales_delta_aud": round(rev_delta, 2),
            "net_sales_delta_pct": round(100.0 * rev_delta / max(base_eval["net_sales"], 1.0), 2),
            "annual_net_gm_aud": round(opt_eval["net_gm"], 2),
            "net_gm_delta_aud": round(gm_delta, 2),
            "net_gm_delta_pct": round(100.0 * gm_delta / max(base_eval["net_gm"], 1.0), 2),
            "net_halo_gm_delta_aud": round(halo_delta, 2),
            "est_annual_shrink_cost_aud": round(opt_eval["total_shrink_cost"], 2),
            "one_time_delist_clearance_cost_aud": clearance_cost,
            "year1_net_gm_after_clearance_aud": round(gm_delta - clearance_cost, 2),
            "realized_gm_pct": round(opt_eval["gm_pct"] * 100.0, 2),
            "total_skus": opt_eval["total_skus"],
            "total_facings": opt_eval["total_facings"],
            "total_linear_cm": round(opt_eval["total_linear_cm"], 1),
            "cold_chain_facings": opt_eval["cold_facings"],
            "private_label_share_pct": round(opt_eval["pl_share"] * 100.0, 1),
            "gm_per_cm_wk_aud": round(
                opt_eval["net_gm"] / max(opt_eval["total_network_linear_cm"] * 52.0, 1.0), 4
            ),
            "new_npds_listed": len(new_l),
            "incumbents_delisted": len(del_l),
            "facing_reallocations": len(fc_l),
            "perishable_shrink_warnings_count": len(shrink_w),
        }
        if mode == rec_mode:
            balanced_details = {
                "no_regret_core_new_listings": sum(1 for x in new_l if x["action_tier"] == "NO_REGRET_CORE"),
                "no_regret_core_delists": sum(1 for x in del_l if x["action_tier"] == "NO_REGRET_CORE"),
                "top_new_listings": new_l[:15],
                "top_delists": del_l[:15],
                "top_facing_changes": fc_l[:15],
                "perishable_shrink_warnings": shrink_w[:10],
            }

    # Quant-Only vs. Hybrid (Quant + LLM Merchant Judgment) audit when --llm-priors-json is provided
    llm_judgment_impact = None
    if llm_priors:
        q_act, q_npd, q_all, q_seg, _ = prepare_items(
            rows, caps, history_days,
            npd_momentum_mult=args.npd_momentum_mult,
            include_vendor_funding=args.include_vendor_funding,
            forecast_signals=forecast_signals,
            llm_priors=None,
        )
        q_by_sku = {it["sku_nbr"]: it for it in q_all}
        q_base_f = {it["sku_nbr"]: (it["base_facings"] if it["status"] == "ACTIVE" else 0) for it in q_all}
        _, q_opt_ev = optimize_scenario(
            q_base_f, q_by_sku, q_seg, constraints, sorted(q_seg.keys()), rec_mode, base_gm_pct=base_gm_pct, max_iters=200
        )
        rec_ev = raw_solutions[rec_mode][1]
        llm_judgment_impact = {
            "priors_supplied": len(llm_priors),
            "rejected_candidates": [it["sku_nbr"] for it in npds if it.get("llm_rejected")],
            "protected_incumbents": [it["sku_nbr"] for it in actives if it.get("llm_protected")],
            "variety_diversity_cap_applied": constraints["max_per_variety"],
            "quant_only_net_gm_delta_aud": round(q_opt_ev["net_gm"] - base_eval["net_gm"], 2),
            "hybrid_net_gm_delta_aud": round(rec_ev["net_gm"] - base_eval["net_gm"], 2),
            "gm_delta_from_merchant_judgment_aud": round(rec_ev["net_gm"] - q_opt_ev["net_gm"], 2),
            "sales_delta_from_merchant_judgment_aud": round(rec_ev["net_sales"] - q_opt_ev["net_sales"], 2),
        }

    rec_scen = scenarios_out[rec_mode]
    all_regimes_pos = bool(robustness_summary) and all(v["remains_gm_positive"] for v in robustness_summary.values())
    buyer_plain_english = {
        "headline": (
            f"Grow category profit by +${rec_scen['net_gm_delta_aud']:,.0f}/yr (+{rec_scen['net_gm_delta_pct']}%) "
            f"and sales by {'+' if rec_scen['net_sales_delta_aud'] >= 0 else ''}${rec_scen['net_sales_delta_aud']:,.0f}/yr "
            f"using zero extra shelf space and zero extra chiller space."
        ),
        "confidence": (
            "High confidence — the recommended range stays profitable across all 4 stress tests (including zero basket halo, "
            "higher switching, lower facing lift, and conservative new-product sales)."
            if all_regimes_pos
            else "Review stress tests before full rollout."
        ),
        "do_now_bucket": (
            f"List {balanced_details['no_regret_core_new_listings']} high-confidence new products, "
            f"delist {balanced_details['no_regret_core_delists']} consistent slow movers, and adjust facings on "
            f"{rec_scen['facing_reallocations']} existing items."
        ),
        "execution_watchout": (
            f"Phase the {rec_scen['incumbents_delisted']} delists via natural sell-through over 6–8 weeks rather than "
            f"immediate clearance markdowns (which would otherwise cost ~${rec_scen['one_time_delist_clearance_cost_aud']:,.0f})."
        ),
    }

    output = {
        "buyer_plain_english": buyer_plain_english,
        "scope": {
            "project": args.project,
            "dataset": args.dataset,
            "category": args.category,
            "subcategories": subcats,
            "store_type": args.store_type or "ALL",
            "region_cluster": args.region_cluster or "ALL",
            "active_incumbents_evaluated": len(actives),
            "candidate_npds_evaluated": len(npds),
            "segments_covered": len(required_segments),
        },
        "schema_capabilities": {
            "non_promo_yoy_deseasonalized_trend": has_yoy and caps["has_is_promo"],
            "historical_oos_days_13w": caps["has_oos_days_13w"],
            "deduplicated_trip_stratified_halo": caps["has_basket_halo"],
            "promo_parity_npd_pricing": True,
            "ros_normalized_analog_forecasting": True,
            "spend_normalized_dynamic_mnl": True,
            "altitude2_forecast_coupled": bool(forecast_signals),
            "llm_merchant_judgment_applied": bool(llm_priors),
            "loyalty_destination_protection": caps["has_loyalty"],
            "shelf_life_shrink_penalized": caps["has_shelf_life"],
            "vendor_funding_included": args.include_vendor_funding and caps["has_vendor_funding"],
            "custom_schema_map": bool(args.schema_map),
        },
        "llm_judgment_impact": llm_judgment_impact,
        "hard_constraints": constraints,
        "current_baseline": {
            "annual_net_sales_aud": round(base_eval["net_sales"], 2),
            "annual_net_gm_aud": round(base_eval["net_gm"], 2),
            "est_annual_shrink_cost_aud": round(base_eval["total_shrink_cost"], 2),
            "realized_gm_pct": round(base_eval["gm_pct"] * 100.0, 2),
            "total_skus": base_eval["total_skus"],
            "total_facings": base_eval["total_facings"],
            "total_linear_cm": round(base_eval["total_linear_cm"], 1),
            "cold_chain_facings": base_eval["cold_facings"],
            "private_label_share_pct": round(base_eval["pl_share"] * 100.0, 1),
            "gm_per_cm_wk_aud": round(
                base_eval["net_gm"] / max(base_eval["total_network_linear_cm"] * 52.0, 1.0), 4
            ),
        },
        "optimized_scenarios": scenarios_out,
        "portfolio_robustness_envelope": robustness_summary,
        "recommended_balanced_actions": balanced_details,
    }
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
