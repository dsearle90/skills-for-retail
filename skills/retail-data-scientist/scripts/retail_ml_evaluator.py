#!/usr/bin/env python3
"""Retail Data Scientist — Rapid Data Audit, Supervised ML Benchmark & Script Generator.

Zero-dependency core (Python 3 stdlib) with automatic acceleration when scikit-learn,
LightGBM, or XGBoost are installed in the active environment.

Supports:
  - BigQuery MCP / Gemini Enterprise sandboxes (`--input <file>` or `--data-dir <dir>`
    accepting flat JSON dicts, BigQuery REST `schema`/`rows`, MCP envelopes, NDJSON,
    CSV, or `.csv.gz` — no `bq` binary or custom shims required).
  - Local CLI / ADK environments (`--sql-file` / `--sql` via `bq` CLI or
    `google-cloud-bigquery` SDK, automatically emitting `NEED_DATA` if unauthenticated).

Capabilities:
  1. Topology & Missing-Domain Gap Audit (`--mode topology`)
  2. Deep Statistical & Data Quality Audit (`--mode evaluate` or `--mode audit`):
     - Missingness, zero-inflation, constant/ID detection, skewness, excess kurtosis, IQR outliers
     - Automatic target-leakage detection & quarantine (naming + univariate AUC/|r| checks)
     - Multicollinearity (high-correlation pairs + exact VIF via matrix inversion)
     - Temporal covariate shift (PSI between train and holdout)
     - Heteroscedasticity / homoscedasticity (exact Breusch-Pagan LM test + p-value +
       Q4/Q1 residual variance ratio) for regression; Calibration ECE, Brier, and
       Top-10%/Top-20% Decile Lift & Capture for classification
  3. Fast Supervised Benchmarking & Hyperparameter Optimization:
     - Strict chronological (time-col) or group-aware (group-col) holdout split
     - Tier 1 (sklearn + optional LightGBM/XGBoost) OR Tier 2 (pure-stdlib IRLS/GD
       Logistic/Ridge + Gradient Boosted Decision Trees) + ready-to-run BQML SQL
     - Holdout permutation feature importance & train-vs-holdout overfit gap
  4. Reproducible Standalone Python Script Export (`--export-script <path.py>`)
"""

import argparse
import csv
import datetime
import decimal
import gzip
import io
import json
import math
import os
import random
import re
import shutil
import subprocess
import sys
import time
from collections import Counter, defaultdict

# ---------------------------------------------------------------------------
# BigQuery & Multi-Format Data Loading (Zero-Shim v1.3.0 Contract)
# ---------------------------------------------------------------------------

IDENT_RE = re.compile(r"^[A-Za-z0-9_.-]+$")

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


class BqUnavailableError(RuntimeError):
    """Raised when neither local `bq` CLI nor authenticated BQ Python SDK is available."""


def validate_ident(val: str, label: str) -> str:
    if not val or not IDENT_RE.match(val):
        raise ValueError(f"Invalid BigQuery identifier for {label}: {val!r}")
    return val


def find_bq_binary():
    for cand in [
        shutil.which("bq"),
        os.path.expanduser("~/google-cloud-sdk/bin/bq"),
        "/usr/bin/bq",
    ]:
        if cand and os.path.exists(cand):
            return cand
    return None


def _run_bq_via_sdk(sql: str, project: str, location: str, max_rows: int = 25000):
    try:
        from google.cloud import bigquery  # type: ignore
    except Exception as exc:
        raise BqUnavailableError(
            "Neither authenticated `bq` CLI nor `google-cloud-bigquery` Python SDK is available."
        ) from exc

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


def run_bq_query(sql: str, project: str, location: str, max_rows: int = 25000):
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
        proc = subprocess.run(
            cmd, input=sql, text=True, capture_output=True, env=env, check=False, timeout=180
        )
        if proc.returncode != 0 and "cert_bytes" in (proc.stderr + proc.stdout):
            env["CLOUDSDK_CONTEXT_AWARE_USE_CLIENT_CERTIFICATE"] = "false"
            proc = subprocess.run(
                cmd, input=sql, text=True, capture_output=True, env=env, check=False, timeout=180
            )
    except subprocess.TimeoutExpired as exc:
        raise BqUnavailableError("`bq` CLI timed out waiting on auth or network.") from exc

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
    """Parse flat JSON dicts, BigQuery REST schema/rows (f/v), MCP envelopes, NDJSON, or CSV."""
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
            if "," in lines[0] or "\t" in lines[0]:
                delim = "\t" if ("\t" in lines[0] and "," not in lines[0]) else ","
                return [dict(r) for r in csv.DictReader(io.StringIO(text), delimiter=delim)]
            return []
    if isinstance(obj, list):
        if not obj:
            return []
        if all(isinstance(x, dict) and "f" in x for x in obj) and inherited_fields:
            return [
                {
                    sf["name"]: _decode_bq_cell(sc, sf)
                    for sf, sc in zip(inherited_fields, item.get("f", []))
                }
                for item in obj
            ]
        if all(isinstance(x, dict) and "text" in x for x in obj):
            out = []
            for x in obj:
                out.extend(_extract_rows_from_obj(x.get("text"), inherited_fields))
            return out
        return [x for x in obj if isinstance(x, dict)]
    if isinstance(obj, dict):
        fields = None
        if isinstance(obj.get("schema"), dict) and isinstance(obj["schema"].get("fields"), list):
            fields = obj["schema"]["fields"]
        elif isinstance(obj.get("fields"), list):
            fields = obj["fields"]
        for key in ("rows", "data", "results", "records", "items"):
            if key in obj and obj[key] is not None:
                return _extract_rows_from_obj(obj[key], fields or inherited_fields)
        for key in ("result", "content", "output", "response"):
            if key in obj and obj[key] is not None:
                return _extract_rows_from_obj(obj[key], fields or inherited_fields)
        if "f" in obj and inherited_fields:
            return [
                {
                    sf["name"]: _decode_bq_cell(sc, sf)
                    for sf, sc in zip(inherited_fields, obj.get("f", []))
                }
            ]
        return [obj]
    return []


def load_rows_file(path: str, max_rows: int = 0):
    if not os.path.exists(path):
        raise FileNotFoundError(f"Input file not found: {path}")
    opener = gzip.open if path.endswith(".gz") else open
    low = path.lower()
    if low.endswith(".csv") or low.endswith(".csv.gz"):
        rows = []
        with opener(path, "rt", encoding="utf-8", errors="replace") as f:
            reader = csv.DictReader(f)
            for idx, r in enumerate(reader):
                rows.append(dict(r))
                if max_rows and idx + 1 >= max_rows:
                    break
        return rows
    if low.endswith(".jsonl") or low.endswith(".ndjson") or low.endswith(".jsonl.gz"):
        rows = []
        with opener(path, "rt", encoding="utf-8", errors="replace") as f:
            for idx, line in enumerate(f):
                line = line.strip()
                if not line:
                    continue
                rows.append(json.loads(line))
                if max_rows and idx + 1 >= max_rows:
                    break
        return rows
    with opener(path, "rt", encoding="utf-8", errors="replace") as f:
        raw = f.read()
    rows = _extract_rows_from_obj(raw)
    if max_rows and len(rows) > max_rows:
        rows = rows[:max_rows]
    return rows


# ---------------------------------------------------------------------------
# Retail Topology & Missing-Domain Gap Classifier
# ---------------------------------------------------------------------------

RETAIL_DOMAINS = {
    "transactions_pos": (
        "transaction", "sales", "basket", "order", "pos", "receipt", "line_item", "tender",
    ),
    "customers_loyalty": (
        "member", "customer", "loyalty", "club", "profile", "cohort", "points", "segment",
    ),
    "subscriptions": (
        "subscription", "membership", "plan_name", "plan_tier", "billing", "renewal", "recurring",
    ),
    "products_catalog": (
        "product", "article", "sku", "item", "catalog", "hierarchy", "category", "price", "brand",
    ),
    "promotions_marketing": (
        "promo", "offer", "campaign", "coupon", "voucher", "redemption", "marketing", "media", "email", "push",
    ),
    "stores_locations": (
        "store", "site", "location", "branch", "fixture", "planogram", "catchment", "geo",
    ),
    "inventory_supply_chain": (
        "inventory", "stock", "soh", "ranging", "oos", "replenish", "purchase_order", "supplier", "dc_", "waste", "shrink", "spoilage",
    ),
    "service_voice_of_customer": (
        "ticket", "support", "complaint", "survey", "nps", "csat", "review", "feedback", "verbatim",
    ),
    "returns_refunds": (
        "return", "refund", "void", "chargeback", "claim",
    ),
    "digital_clickstream": (
        "click", "session", "pageview", "app_event", "event_log", "web_", "ga4", "browse", "cart_abandon",
    ),
    "external_macro_competitor": (
        "competitor", "weather", "macro", "cpi", "census", "demographic", "footfall", "traffic", "holiday",
    ),
    "operations_people_finance": (
        "employee", "roster", "staff", "pnl", "finance", "telemetry", "equipment", "kitchen", "queue",
    ),
}

ARCHETYPE_EXPECTED_DOMAINS = {
    "churn": {
        "core": ["transactions_pos", "customers_loyalty"],
        "high_lift": [
            ("subscriptions", "Contractual renewal/price-change & trial-end signals"),
            ("promotions_marketing", "Offer fatigue, redemption decay & treatment-confounding controls"),
            ("service_voice_of_customer", "Pre-churn complaints, queue frustration & low CSAT/NPS"),
            ("digital_clickstream", "App/web login & browse decay (typically leads POS churn by 2-4 weeks)"),
            ("external_macro_competitor", "Competitor store proximity, price index & local macro shocks"),
        ],
    },
    "clv": {
        "core": ["transactions_pos", "customers_loyalty"],
        "high_lift": [
            ("products_catalog", "Category breadth, private-label share & gross margin mix"),
            ("promotions_marketing", "Promo sensitivity & acquisition channel quality"),
            ("subscriptions", "Recurring fee revenue & retention lock-in"),
            ("returns_refunds", "Net spend after refunds/returns"),
            ("digital_clickstream", "High-intent browse frequency & multi-channel engagement"),
        ],
    },
    "propensity": {
        "core": ["transactions_pos", "customers_loyalty", "promotions_marketing"],
        "high_lift": [
            ("products_catalog", "Brand/category affinity & price-tier positioning"),
            ("digital_clickstream", "Recent product views, search queries & cart abandonment"),
            ("stores_locations", "Store format & catchment demographic elasticity"),
            ("inventory_supply_chain", "Local store ranging/stock availability (avoids promoting OOS items)"),
        ],
    },
    "demand": {
        "core": ["transactions_pos", "products_catalog", "stores_locations"],
        "high_lift": [
            ("inventory_supply_chain", "Historical OOS flags (critical for demand de-censoring) & lead times"),
            ("promotions_marketing", "Forward promotional calendar, discount depth & feature/display mechanics"),
            ("external_macro_competitor", "Weather, public/school holidays, competitor pricing & footfall"),
            ("operations_people_finance", "Store trading hours & capacity constraints"),
        ],
    },
    "shrink": {
        "core": ["inventory_supply_chain", "products_catalog", "stores_locations"],
        "high_lift": [
            ("transactions_pos", "Sell-through velocity, markdown timing & day-of-week demand variance"),
            ("operations_people_finance", "Cold-chain equipment telemetry, receiving delays & roster coverage"),
            ("external_macro_competitor", "Weather spikes affecting perishable footfall"),
        ],
    },
    "returns": {
        "core": ["transactions_pos", "returns_refunds", "products_catalog"],
        "high_lift": [
            ("customers_loyalty", "Historical shopper return rate & tenure"),
            ("service_voice_of_customer", "Product defect complaints & delivery-issue tickets"),
            ("stores_locations", "Channel / store / delivery-partner return variance"),
        ],
    },
    "general": {
        "core": ["transactions_pos", "products_catalog", "stores_locations"],
        "high_lift": [
            ("customers_loyalty", "Entity-level behavioral history & tenure"),
            ("promotions_marketing", "Price/promo confounding controls"),
            ("inventory_supply_chain", "Stockout censoring & supply constraints"),
            ("external_macro_competitor", "Calendar, weather & competitive context"),
        ],
    },
}


def analyze_topology(rows, archetype="general"):
    """Map INFORMATION_SCHEMA rows to retail domains and identify missing high-lift tables."""
    tables = defaultdict(lambda: {"dataset": "", "table": "", "columns": [], "row_count": None})
    for r in rows:
        ds = str(r.get("table_schema") or r.get("dataset_id") or r.get("dataset") or "").strip()
        tb = str(r.get("table_name") or r.get("table_id") or r.get("table") or "").strip()
        if not tb:
            continue
        key = f"{ds}.{tb}" if ds else tb
        tables[key]["dataset"] = ds
        tables[key]["table"] = tb
        col = r.get("column_name")
        if col:
            tables[key]["columns"].append((str(col), str(r.get("data_type") or "")))
        rc = r.get("total_rows") or r.get("row_count")
        if rc is not None and str(rc).strip() != "":
            try:
                tables[key]["row_count"] = int(float(rc))
            except ValueError:
                pass

    domain_map = defaultdict(list)
    join_keys = Counter()
    for fqn, meta in sorted(tables.items()):
        haystack = (fqn + " " + " ".join(c for c, _ in meta["columns"])).lower()
        matched = []
        for dom, kws in RETAIL_DOMAINS.items():
            if any(kw in fqn.lower() for kw in kws) or sum(1 for kw in kws if kw in haystack) >= 2:
                matched.append(dom)
        if not matched:
            matched = ["other"]
        for dom in matched:
            domain_map[dom].append({
                "table": fqn,
                "n_columns": len(meta["columns"]),
                "row_count": meta["row_count"],
            })
        for col, _ in meta["columns"]:
            cl = col.lower()
            if cl.endswith("_id") or cl.endswith("_key") or cl in ("sku_nbr", "member_id", "store_id", "basket_id", "product_id"):
                join_keys[cl] += 1

    spec = ARCHETYPE_EXPECTED_DOMAINS.get(archetype, ARCHETYPE_EXPECTED_DOMAINS["general"])
    missing_core = [d for d in spec["core"] if d not in domain_map]
    missing_high_lift = [
        {"domain": d, "why_it_matters": why}
        for d, why in spec["high_lift"]
        if d not in domain_map
    ]
    present_high_lift = [
        {"domain": d, "tables": [x["table"] for x in domain_map[d][:5]]}
        for d, _ in spec["high_lift"]
        if d in domain_map
    ]
    return {
        "archetype": archetype,
        "total_tables_discovered": len(tables),
        "domains_detected": {k: [x["table"] for x in v] for k, v in sorted(domain_map.items())},
        "top_join_keys": [{"column": k, "table_count": n} for k, n in join_keys.most_common(12) if n >= 2],
        "missing_core_domains": missing_core,
        "present_high_lift_domains": present_high_lift,
        "missing_high_lift_domains": missing_high_lift,
    }


# ---------------------------------------------------------------------------
# Pure-Python Statistical Math Helpers (Zero External Dependencies)
# ---------------------------------------------------------------------------

NULL_STRINGS = {"", "null", "none", "na", "n/a", "nan", "inf", "-inf"}


def parse_float(val):
    if val is None or isinstance(val, bool):
        return float(val) if isinstance(val, bool) else None
    if isinstance(val, (int, float)):
        if math.isnan(val) or math.isinf(val):
            return None
        return float(val)
    s = str(val).strip()
    if s.lower() in NULL_STRINGS:
        return None
    if s.lower() == "true":
        return 1.0
    if s.lower() == "false":
        return 0.0
    try:
        v = float(s)
        return None if (math.isnan(v) or math.isinf(v)) else v
    except ValueError:
        return None


def quantile_sorted(xs, q):
    if not xs:
        return 0.0
    pos = q * (len(xs) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return xs[lo]
    return xs[lo] + (pos - lo) * (xs[hi] - xs[lo])


def mean_std_skew_kurt(xs):
    n = len(xs)
    if n == 0:
        return 0.0, 0.0, 0.0, 0.0
    mu = sum(xs) / n
    diffs = [x - mu for x in xs]
    m2 = sum(d * d for d in diffs) / n
    sd = math.sqrt(m2) if m2 > 0 else 0.0
    if sd < 1e-12 or n < 4:
        return mu, sd, 0.0, 0.0
    m3 = sum(d * d * d for d in diffs) / n
    m4 = sum(d * d * d * d for d in diffs) / n
    skew = m3 / (sd ** 3)
    kurt = (m4 / (sd ** 4)) - 3.0
    return mu, sd, skew, kurt


def pearson_r(xs, ys):
    n = len(xs)
    if n < 3:
        return 0.0
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    dy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if dx < 1e-12 or dy < 1e-12:
        return 0.0
    return max(-1.0, min(1.0, num / (dx * dy)))


def rankdata(xs):
    order = sorted(range(len(xs)), key=lambda i: xs[i])
    ranks = [0.0] * len(xs)
    i = 0
    while i < len(xs):
        j = i
        while j + 1 < len(xs) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        avg_r = 0.5 * (i + j) + 1.0
        for k in range(i, j + 1):
            ranks[order[k]] = avg_r
        i = j + 1
    return ranks


def spearman_r(xs, ys):
    if len(xs) < 3:
        return 0.0
    return pearson_r(rankdata(xs), rankdata(ys))


def roc_auc_score_py(y_true, y_score):
    pairs = sorted(zip(y_score, y_true), key=lambda t: t[0])
    n_pos = sum(1 for _, y in pairs if y == 1)
    n_neg = len(pairs) - n_pos
    if n_pos == 0 or n_neg == 0:
        return 0.5
    rank_sum = 0.0
    i = 0
    while i < len(pairs):
        j = i
        while j + 1 < len(pairs) and pairs[j + 1][0] == pairs[i][0]:
            j += 1
        avg_rank = 0.5 * (i + j) + 1.0
        pos_in_tie = sum(1 for k in range(i, j + 1) if pairs[k][1] == 1)
        rank_sum += pos_in_tie * avg_rank
        i = j + 1
    return (rank_sum - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg)


def pr_auc_score_py(y_true, y_score):
    pairs = sorted(zip(y_score, y_true), key=lambda t: -t[0])
    n_pos = sum(1 for _, y in pairs if y == 1)
    if n_pos == 0:
        return 0.0
    tp = 0
    ap = 0.0
    prev_recall = 0.0
    for idx, (_, y) in enumerate(pairs, 1):
        if y == 1:
            tp += 1
            recall = tp / n_pos
            prec = tp / idx
            ap += (recall - prev_recall) * prec
            prev_recall = recall
    return ap


def log_loss_py(y_true, y_prob):
    eps = 1e-7
    tot = 0.0
    for y, p in zip(y_true, y_prob):
        pc = max(eps, min(1.0 - eps, p))
        tot += -(y * math.log(pc) + (1 - y) * math.log(1.0 - pc))
    return tot / max(len(y_true), 1)


def brier_and_ece_py(y_true, y_prob, n_bins=10):
    n = len(y_true)
    if n == 0:
        return 0.0, 0.0
    brier = sum((p - y) ** 2 for y, p in zip(y_true, y_prob)) / n
    bins = [[] for _ in range(n_bins)]
    for y, p in zip(y_true, y_prob):
        b = min(n_bins - 1, max(0, int(p * n_bins)))
        bins[b].append((y, p))
    ece = 0.0
    for grp in bins:
        if not grp:
            continue
        acc = sum(y for y, _ in grp) / len(grp)
        conf = sum(p for _, p in grp) / len(grp)
        ece += (len(grp) / n) * abs(acc - conf)
    return brier, ece


def decile_lift_metrics(y_true, y_prob):
    n = len(y_true)
    n_pos = sum(y_true)
    base_rate = n_pos / max(n, 1)
    if n == 0 or n_pos == 0:
        return {"top_10pct_lift": 1.0, "top_10pct_capture_pct": 0.0, "top_20pct_lift": 1.0, "top_20pct_capture_pct": 0.0, "deciles": []}
    if len(set(y_prob)) <= 1:
        return {"top_10pct_lift": 1.0, "top_10pct_capture_pct": 10.0, "top_20pct_lift": 1.0, "top_20pct_capture_pct": 20.0, "deciles": []}
    pairs = sorted(zip(y_prob, y_true), key=lambda t: -t[0])
    k10 = max(1, int(round(0.10 * n)))
    k20 = max(1, int(round(0.20 * n)))
    p10 = sum(y for _, y in pairs[:k10])
    p20 = sum(y for _, y in pairs[:k20])
    deciles = []
    for d in range(10):
        lo = int(d * n / 10)
        hi = int((d + 1) * n / 10)
        sl = pairs[lo:hi]
        if not sl:
            continue
        pos = sum(y for _, y in sl)
        rate = pos / len(sl)
        deciles.append({
            "decile": d + 1,
            "n": len(sl),
            "positives": pos,
            "positive_rate_pct": round(100.0 * rate, 2),
            "lift": round(rate / max(base_rate, 1e-9), 2),
            "avg_score": round(sum(p for p, _ in sl) / len(sl), 4),
        })
    return {
        "top_10pct_lift": round((p10 / k10) / base_rate, 2),
        "top_10pct_capture_pct": round(100.0 * p10 / n_pos, 1),
        "top_20pct_lift": round((p20 / k20) / base_rate, 2),
        "top_20pct_capture_pct": round(100.0 * p20 / n_pos, 1),
        "deciles": deciles,
    }


def optimal_f1_threshold(y_true, y_prob):
    best = {"threshold": 0.5, "f1": 0.0, "precision": 0.0, "recall": 0.0}
    n_pos = sum(y_true)
    if n_pos == 0:
        return best
    for step in range(5, 96, 2):
        thr = step / 100.0
        tp = sum(1 for y, p in zip(y_true, y_prob) if p >= thr and y == 1)
        fp = sum(1 for y, p in zip(y_true, y_prob) if p >= thr and y == 0)
        prec = tp / max(tp + fp, 1)
        rec = tp / n_pos
        f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
        if f1 > best["f1"]:
            best = {
                "threshold": round(thr, 2),
                "f1": round(f1, 4),
                "precision": round(prec, 4),
                "recall": round(rec, 4),
            }
    return best


def compute_psi(train_vals, test_vals, n_bins=10):
    """Population Stability Index between train and holdout numeric distributions."""
    if len(train_vals) < 20 or len(test_vals) < 10:
        return 0.0
    srt = sorted(train_vals)
    edges = [quantile_sorted(srt, i / n_bins) for i in range(1, n_bins)]
    # Deduplicate edges
    edges = sorted(set(edges))
    if not edges:
        return 0.0

    def bin_counts(vals):
        cnts = [0] * (len(edges) + 1)
        for v in vals:
            idx = 0
            while idx < len(edges) and v > edges[idx]:
                idx += 1
            cnts[idx] += 1
        n = max(len(vals), 1)
        return [max(c / n, 1e-4) for c in cnts]

    p = bin_counts(train_vals)
    q = bin_counts(test_vals)
    return sum((qi - pi) * math.log(qi / pi) for pi, qi in zip(p, q))


def solve_linear_system(a_mat, b_vec):
    """Gaussian elimination with partial pivoting."""
    n = len(b_vec)
    A = [row[:] + [b_vec[i]] for i, row in enumerate(a_mat)]
    for col in range(n):
        piv = max(range(col, n), key=lambda r: abs(A[r][col]))
        if abs(A[piv][col]) < 1e-12:
            A[piv][col] = 1e-9
        A[col], A[piv] = A[piv], A[col]
        div = A[col][col]
        for j in range(col, n + 1):
            A[col][j] /= div
        for r in range(n):
            if r != col and abs(A[r][col]) > 1e-15:
                fac = A[r][col]
                for j in range(col, n + 1):
                    A[r][j] -= fac * A[col][j]
    return [A[i][n] for i in range(n)]


def invert_matrix(mat):
    n = len(mat)
    A = [row[:] + [1.0 if i == j else 0.0 for j in range(n)] for i, row in enumerate(mat)]
    for col in range(n):
        piv = max(range(col, n), key=lambda r: abs(A[r][col]))
        if abs(A[piv][col]) < 1e-10:
            A[piv][col] = 1e-8
        A[col], A[piv] = A[piv], A[col]
        div = A[col][col]
        for j in range(2 * n):
            A[col][j] /= div
        for r in range(n):
            if r != col and abs(A[r][col]) > 1e-15:
                fac = A[r][col]
                for j in range(2 * n):
                    A[r][j] -= fac * A[col][j]
    return [A[i][n:] for i in range(n)]


def chi2_sf(x, df):
    """Upper-tail survival function P(Chi2_df >= x) via regularized upper incomplete gamma."""
    if x <= 0 or df <= 0:
        return 1.0
    a = df / 2.0
    z = x / 2.0
    # Series for P(a, z) if z < a + 1, else continued fraction for Q(a, z)
    gln = math.lgamma(a)
    if z < a + 1.0:
        ap = a
        term = 1.0 / a
        total = term
        for _ in range(200):
            ap += 1.0
            term *= z / ap
            total += term
            if abs(term) < abs(total) * 1e-12:
                break
        p_lower = total * math.exp(-z + a * math.log(z) - gln)
        return max(0.0, min(1.0, 1.0 - p_lower))
    else:
        b = z + 1.0 - a
        c = 1e30
        d = 1.0 / b
        h = d
        for i in range(1, 200):
            an = -i * (i - a)
            b += 2.0
            d = an * d + b
            if abs(d) < 1e-30:
                d = 1e-30
            c = b + an / c
            if abs(c) < 1e-30:
                c = 1e-30
            d = 1.0 / d
            delta = d * c
            h *= delta
            if abs(delta - 1.0) < 1e-12:
                break
        q_upper = math.exp(-z + a * math.log(z) - gln) * h
        return max(0.0, min(1.0, q_upper))


def breusch_pagan_test(X_std, y_true, y_pred):
    """Exact Breusch-Pagan LM test on squared residuals + Q4/Q1 variance ratio."""
    n = len(y_true)
    if n < 25 or not X_std or not X_std[0]:
        return {"applicable": False}
    p = min(len(X_std[0]), 25)  # cap aux regressors for numerical stability
    res = [yt - yp for yt, yp in zip(y_true, y_pred)]
    sq = [r * r for r in res]
    mu_sq = sum(sq) / n
    sst = sum((s - mu_sq) ** 2 for s in sq)
    if sst < 1e-12:
        return {"applicable": True, "lm_stat": 0.0, "df": p, "p_value": 1.0, "heteroscedastic": False}

    # Auxiliary OLS: sq ~ 1 + X_std[:, :p]
    k = p + 1
    xtx = [[0.0] * k for _ in range(k)]
    xty = [0.0] * k
    for i in range(n):
        row = [1.0] + X_std[i][:p]
        s_i = sq[i]
        for a in range(k):
            ra = row[a]
            xty[a] += ra * s_i
            for b in range(a, k):
                xtx[a][b] += ra * row[b]
    for a in range(k):
        xtx[a][a] += 1e-6  # tiny ridge for rank stability
        for b in range(a):
            xtx[a][b] = xtx[b][a]
    beta = solve_linear_system(xtx, xty)
    sse = 0.0
    for i in range(n):
        row = [1.0] + X_std[i][:p]
        pred_sq = sum(row[j] * beta[j] for j in range(k))
        sse += (sq[i] - pred_sq) ** 2
    r2_aux = max(0.0, min(1.0, 1.0 - sse / sst))
    lm_stat = n * r2_aux
    p_val = chi2_sf(lm_stat, p)

    # Also compute variance ratio across predicted quartiles (Q4 / Q1)
    paired = sorted(zip(y_pred, res), key=lambda t: t[0])
    q = max(5, n // 4)
    q1_res = [r for _, r in paired[:q]]
    q4_res = [r for _, r in paired[-q:]]
    _, sd1, _, _ = mean_std_skew_kurt(q1_res)
    _, sd4, _, _ = mean_std_skew_kurt(q4_res)
    var_ratio = (sd4 * sd4) / max(sd1 * sd1, 1e-12)
    _, _, res_skew, _ = mean_std_skew_kurt(res)
    return {
        "applicable": True,
        "lm_stat": round(lm_stat, 2),
        "df": p,
        "p_value": round(p_val, 6),
        "q4_to_q1_variance_ratio": round(var_ratio, 2),
        "residual_skewness": round(res_skew, 2),
        "heteroscedastic": bool(p_val < 0.05 or var_ratio > 2.5 or var_ratio < 0.4),
    }


def compute_vif_and_corr_pairs(num_cols, X_train_num, max_cols=30):
    """Compute Variance Inflation Factor (VIF) & high pairwise correlation pairs."""
    cols = num_cols[:max_cols]
    p = len(cols)
    if p < 2 or len(X_train_num) < 10:
        return {}, []
    # Extract column vectors
    vecs = [[row[j] for row in X_train_num] for j in range(p)]
    corr = [[1.0 if i == j else 0.0 for j in range(p)] for i in range(p)]
    high_pairs = []
    for i in range(p):
        for j in range(i + 1, p):
            r = pearson_r(vecs[i], vecs[j])
            corr[i][j] = r
            corr[j][i] = r
            if abs(r) >= 0.85:
                high_pairs.append({"col_a": cols[i], "col_b": cols[j], "pearson_r": round(r, 3)})
    # Add tiny ridge jitter so singular matrices invert cleanly
    corr_reg = [[corr[i][j] + (1e-4 if i == j else 0.0) for j in range(p)] for i in range(p)]
    inv = invert_matrix(corr_reg)
    vifs = {cols[i]: round(min(max(inv[i][i], 1.0), 999.0), 2) for i in range(p)}
    high_pairs.sort(key=lambda x: -abs(x["pearson_r"]))
    return vifs, high_pairs[:15]


# ---------------------------------------------------------------------------
# Leakage Detection & Column Typing
# ---------------------------------------------------------------------------

LEAKAGE_NAME_PATTERNS = [
    r"(^|_)churn(ed|_date|_dt|_flag|_reason|_status)?($|_)",
    r"(^|_)cancel(led|ed|_date|_dt|_requested|_reason|_channel)?($|_)",
    r"(^|_)end_date($|_)",
    r"(^|_)future_",
    r"(^|_)post_",
    r"(^|_)target($|_)",
    r"(^|_)label($|_)",
    r"(^|_)outcome($|_)",
    r"(^|_)lifetime_spend",
    r"(^|_)account_status($|_)",
    r"(^|_)current_status($|_)",
    r"(^|_)save_offers_accepted($|_)",
]
LEAKAGE_RE = [re.compile(p, re.I) for p in LEAKAGE_NAME_PATTERNS]

SNAPSHOT_WARN_PATTERNS = [
    r"(^|_)points_balance($|_)",
    r"(^|_)loyalty_tier($|_)",
    r"(^|_)updated_at($|_)",
    r"(^|_)current_price($|_)",
]
SNAPSHOT_RE = [re.compile(p, re.I) for p in SNAPSHOT_WARN_PATTERNS]


def is_name_leakage(col_name: str, target_col: str):
    if col_name == target_col:
        return False, None
    for rx in LEAKAGE_RE:
        if rx.search(col_name):
            return True, f"Post-outcome / snapshot leakage name pattern (`{col_name}`)"
    return False, None


def is_snapshot_warning(col_name: str):
    for rx in SNAPSHOT_RE:
        if rx.search(col_name):
            return f"Verify `{col_name}` is reconstructed as-of cutoff T0 (not current snapshot)"
    return None


def looks_like_date(val):
    if val is None:
        return False
    s = str(val).strip()
    return bool(re.match(r"^\d{4}-\d{2}-\d{2}", s))


def auto_detect_columns(rows, target_col, time_col=None, group_col=None, drop_cols=None):
    all_cols = list(rows[0].keys())
    drop_set = set(drop_cols or [])
    sample = rows[: min(len(rows), 500)]
    n_s = len(sample)

    # Auto-detect time column if not provided
    if not time_col:
        for c in all_cols:
            if c == target_col or c in drop_set:
                continue
            cl = c.lower()
            if any(k in cl for k in ("cutoff", "as_of", "snapshot", "event_date", "transaction_date", "week_start", "month", "date")):
                vals = [r.get(c) for r in sample if r.get(c) not in (None, "")]
                if vals and sum(1 for v in vals[:50] if looks_like_date(v)) >= 0.8 * min(len(vals), 50):
                    time_col = c
                    break

    num_cols, cat_cols, id_cols, date_cols = [], [], [], []
    for c in all_cols:
        if c == target_col or c in drop_set or c == time_col or c == group_col:
            continue
        vals = [r.get(c) for r in sample if r.get(c) not in (None, "") and str(r.get(c)).strip().lower() not in NULL_STRINGS]
        if not vals:
            id_cols.append((c, "100% null"))
            continue
        uniq = len(set(str(v) for v in vals))
        if uniq <= 1:
            id_cols.append((c, "constant (zero variance)"))
            continue
        if sum(1 for v in vals[:50] if looks_like_date(v)) >= 0.8 * min(len(vals), 50):
            date_cols.append(c)
            continue
        num_parsed = [parse_float(v) for v in vals]
        num_ok = sum(1 for v in num_parsed if v is not None)
        if num_ok >= 0.90 * len(vals):
            # Exclude monotonic integer primary keys if column ends in _id
            if c.lower().endswith("_id") and uniq >= 0.92 * len(vals):
                id_cols.append((c, "identifier column"))
            else:
                num_cols.append(c)
        else:
            if (uniq / max(len(vals), 1) > 0.85 and uniq > 40) or c.lower().endswith("_id") or c.lower().endswith("_key"):
                id_cols.append((c, f"high-cardinality ID/text ({uniq} unique in sample)"))
            else:
                cat_cols.append(c)
    return num_cols, cat_cols, id_cols, date_cols, time_col


# ---------------------------------------------------------------------------
# Pure-Python Preprocessing + Models (Tier 2 Fallback)
# ---------------------------------------------------------------------------

class TabularPreprocessor:
    """Leak-safe train-fit preprocessor: median imputation, missingness flags, z-scaling, top-K OHE."""

    def __init__(self, num_cols, cat_cols, max_cats_per_col=8):
        self.num_cols = list(num_cols)
        self.cat_cols = list(cat_cols)
        self.max_cats = max_cats_per_col
        self.medians = {}
        self.means = {}
        self.stds = {}
        self.add_miss_flag = []
        self.cat_levels = {}
        self.feature_names = []

    def fit(self, train_rows):
        n = max(len(train_rows), 1)
        self.feature_names = []
        for c in self.num_cols:
            vals = [parse_float(r.get(c)) for r in train_rows]
            clean = sorted(v for v in vals if v is not None)
            med = quantile_sorted(clean, 0.5) if clean else 0.0
            self.medians[c] = med
            miss_rate = (n - len(clean)) / n
            filled = [v if v is not None else med for v in vals]
            mu, sd, _, _ = mean_std_skew_kurt(filled)
            self.means[c] = mu
            self.stds[c] = sd if sd > 1e-9 else 1.0
            self.feature_names.append(c)
            if miss_rate >= 0.03:
                self.add_miss_flag.append(c)
                self.feature_names.append(f"{c}__is_null")
        for c in self.cat_cols:
            cnt = Counter(
                str(r.get(c)).strip()
                if (r.get(c) is not None and str(r.get(c)).strip().lower() not in NULL_STRINGS)
                else "__MISSING__"
                for r in train_rows
            )
            levels = [k for k, _ in cnt.most_common(self.max_cats)]
            self.cat_levels[c] = levels
            for lv in levels:
                self.feature_names.append(f"{c}={lv}")
        return self

    def transform(self, rows, scale=True):
        X = []
        for r in rows:
            vec = []
            for c in self.num_cols:
                v = parse_float(r.get(c))
                is_null = 1.0 if v is None else 0.0
                val = self.medians[c] if v is None else v
                if scale:
                    val = max(-6.0, min(6.0, (val - self.means[c]) / self.stds[c]))
                vec.append(val)
                if c in self.add_miss_flag:
                    vec.append(is_null)
            for c in self.cat_cols:
                raw = r.get(c)
                s = str(raw).strip() if (raw is not None and str(raw).strip().lower() not in NULL_STRINGS) else "__MISSING__"
                for lv in self.cat_levels[c]:
                    vec.append(1.0 if s == lv else 0.0)
            X.append(vec)
        return X


def _sigmoid(z):
    if z >= 35.0:
        return 1.0 - 1e-15
    if z <= -35.0:
        return 1e-15
    return 1.0 / (1.0 + math.exp(-z))


class StdlibLogisticRegression:
    """L2-regularized Logistic Regression trained via Momentum GD + class balancing option."""

    def __init__(self, l2=1.0, lr=0.15, epochs=120, balanced=False):
        self.l2 = l2
        self.lr = lr
        self.epochs = epochs
        self.balanced = balanced
        self.w = []
        self.b = 0.0

    def fit(self, X, y):
        n = len(X)
        p = len(X[0])
        self.w = [0.0] * p
        pos = sum(y)
        neg = n - pos
        self.b = math.log(max(pos, 1) / max(neg, 1))
        w_pos = (n / (2.0 * max(pos, 1))) if self.balanced else 1.0
        w_neg = (n / (2.0 * max(neg, 1))) if self.balanced else 1.0
        vel_w = [0.0] * p
        vel_b = 0.0
        mom = 0.85
        for ep in range(self.epochs):
            step = self.lr / (1.0 + 0.015 * ep)
            gw = [0.0] * p
            gb = 0.0
            for xi, yi in zip(X, y):
                z = self.b + sum(wj * xj for wj, xj in zip(self.w, xi))
                pr = _sigmoid(z)
                sw = w_pos if yi == 1 else w_neg
                err = (pr - yi) * sw
                gb += err
                for j in range(p):
                    if xi[j] != 0.0:
                        gw[j] += err * xi[j]
            inv_n = 1.0 / max(n, 1)
            vel_b = mom * vel_b - step * (gb * inv_n)
            self.b += vel_b
            for j in range(p):
                grad = gw[j] * inv_n + (self.l2 * inv_n) * self.w[j]
                vel_w[j] = mom * vel_w[j] - step * grad
                self.w[j] += vel_w[j]
        return self

    def predict_proba(self, X):
        return [_sigmoid(self.b + sum(wj * xj for wj, xj in zip(self.w, xi))) for xi in X]


class StdlibRidgeRegression:
    """Exact L2-regularized Ridge Regression (with optional log1p target transform)."""

    def __init__(self, alpha=10.0, log_target=False):
        self.alpha = alpha
        self.log_target = log_target
        self.beta = []

    def fit(self, X, y):
        n = len(X)
        p = len(X[0])
        k = p + 1
        yt = [math.log1p(max(0.0, v)) for v in y] if self.log_target else list(y)
        xtx = [[0.0] * k for _ in range(k)]
        xty = [0.0] * k
        for xi, yi in zip(X, yt):
            row = [1.0] + xi
            for a in range(k):
                ra = row[a]
                if ra == 0.0:
                    continue
                xty[a] += ra * yi
                for b in range(a, k):
                    if row[b] != 0.0:
                        xtx[a][b] += ra * row[b]
        for a in range(k):
            if a > 0:
                xtx[a][a] += self.alpha
            else:
                xtx[a][a] += 1e-6
            for b in range(a):
                xtx[a][b] = xtx[b][a]
        self.beta = solve_linear_system(xtx, xty)
        return self

    def predict(self, X):
        out = []
        b0 = self.beta[0]
        bw = self.beta[1:]
        for xi in X:
            v = b0 + sum(w * x for w, x in zip(bw, xi))
            if self.log_target:
                v = math.expm1(max(-20.0, min(20.0, v)))
            out.append(v)
        return out


class _TreeNode:
    __slots__ = ("feat", "thr", "val", "left", "right")

    def __init__(self, feat=-1, thr=0.0, val=0.0, left=None, right=None):
        self.feat = feat
        self.thr = thr
        self.val = val
        self.left = left
        self.right = right


def _build_reg_tree(X_cols, g, h, idxs, depth, max_depth, min_leaf, l2_leaf, feat_candidates, cand_splits):
    sum_g = sum(g[i] for i in idxs)
    sum_h = sum(h[i] for i in idxs)
    leaf_val = -sum_g / (sum_h + l2_leaf)
    if depth >= max_depth or len(idxs) < 2 * min_leaf:
        return _TreeNode(val=leaf_val)

    base_score = (sum_g * sum_g) / (sum_h + l2_leaf)
    best_gain = 1e-7
    best_feat = -1
    best_thr = 0.0

    for j in feat_candidates:
        col = X_cols[j]
        thrs = cand_splits[j]
        if not thrs:
            continue
        # Bucket gradients into len(thrs)+1 bins in O(len(idxs))
        nb = len(thrs) + 1
        bg = [0.0] * nb
        bh = [0.0] * nb
        bc = [0] * nb
        for i in idxs:
            v = col[i]
            # Small bin count (<=8), linear scan is fast in Python
            b = 0
            while b < len(thrs) and v > thrs[b]:
                b += 1
            bg[b] += g[i]
            bh[b] += h[i]
            bc[b] += 1
        lg = 0.0
        lh = 0.0
        lc = 0
        tot_c = len(idxs)
        for b in range(len(thrs)):
            lg += bg[b]
            lh += bh[b]
            lc += bc[b]
            rc = tot_c - lc
            if lc < min_leaf or rc < min_leaf:
                continue
            rg = sum_g - lg
            rh = sum_h - lh
            gain = (lg * lg) / (lh + l2_leaf) + (rg * rg) / (rh + l2_leaf) - base_score
            if gain > best_gain:
                best_gain = gain
                best_feat = j
                best_thr = thrs[b]

    if best_feat == -1:
        return _TreeNode(val=leaf_val)

    col = X_cols[best_feat]
    l_idx = [i for i in idxs if col[i] <= best_thr]
    r_idx = [i for i in idxs if col[i] > best_thr]
    left = _build_reg_tree(X_cols, g, h, l_idx, depth + 1, max_depth, min_leaf, l2_leaf, feat_candidates, cand_splits)
    right = _build_reg_tree(X_cols, g, h, r_idx, depth + 1, max_depth, min_leaf, l2_leaf, feat_candidates, cand_splits)
    return _TreeNode(feat=best_feat, thr=best_thr, val=leaf_val, left=left, right=right)


def _predict_tree_row(node, xi):
    while node.feat != -1:
        node = node.left if xi[node.feat] <= node.thr else node.right
    return node.val


class StdlibGBDT:
    """Second-order Gradient Boosted Decision Trees (XGBoost-style Newton leaves) in pure stdlib."""

    def __init__(self, task="classification", n_estimators=40, lr=0.10, max_depth=3, min_leaf=20, l2_leaf=5.0, log_target=False, seed=42):
        self.task = task
        self.n_estimators = n_estimators
        self.lr = lr
        self.max_depth = max_depth
        self.min_leaf = min_leaf
        self.l2_leaf = l2_leaf
        self.log_target = log_target and (task == "regression")
        self.seed = seed
        self.base_score = 0.0
        self.trees = []

    def fit(self, X, y):
        rng = random.Random(self.seed)
        n = len(X)
        p = len(X[0])
        X_cols = [[X[i][j] for i in range(n)] for j in range(p)]
        # Precompute up to 7 quantile split thresholds per feature
        cand_splits = []
        for j in range(p):
            col = X_cols[j]
            u = sorted(set(col))
            if len(u) <= 1:
                cand_splits.append([])
            elif len(u) <= 8:
                cand_splits.append([0.5 * (u[k] + u[k + 1]) for k in range(len(u) - 1)])
            else:
                srt = sorted(col)
                thrs = sorted(set(quantile_sorted(srt, q / 8.0) for q in range(1, 8)))
                cand_splits.append(thrs)

        if self.task == "classification":
            pos = sum(y)
            p0 = max(1e-4, min(1.0 - 1e-4, pos / max(n, 1)))
            self.base_score = math.log(p0 / (1.0 - p0))
            yt = y
        else:
            yt = [math.log1p(max(0.0, v)) for v in y] if self.log_target else list(y)
            self.base_score = sum(yt) / max(n, 1)

        raw = [self.base_score] * n
        self.trees = []
        all_feats = [j for j in range(p) if cand_splits[j]]
        sub_n = min(n, 6000)  # row subsampling for speed on large tables

        for _ in range(self.n_estimators):
            if self.task == "classification":
                g = []
                h = []
                for f_i, y_i in zip(raw, yt):
                    pr = _sigmoid(f_i)
                    g.append(pr - y_i)
                    h.append(max(pr * (1.0 - pr), 1e-4))
            else:
                g = [f_i - y_i for f_i, y_i in zip(raw, yt)]
                h = [1.0] * n

            idxs = rng.sample(range(n), sub_n) if n > sub_n else list(range(n))
            feat_sub = rng.sample(all_feats, max(1, int(0.8 * len(all_feats)))) if len(all_feats) > 12 else all_feats
            tree = _build_reg_tree(
                X_cols, g, h, idxs, 0, self.max_depth,
                min(self.min_leaf, max(5, len(idxs) // 20)),
                self.l2_leaf, feat_sub, cand_splits,
            )
            self.trees.append(tree)
            for i in range(n):
                raw[i] += self.lr * _predict_tree_row(tree, X[i])
        return self

    def predict(self, X):
        out = []
        for xi in X:
            s = self.base_score
            for tr in self.trees:
                s += self.lr * _predict_tree_row(tr, xi)
            if self.task == "classification":
                out.append(_sigmoid(s))
            elif self.log_target:
                out.append(math.expm1(max(-20.0, min(20.0, s))))
            else:
                out.append(s)
        return out


# ---------------------------------------------------------------------------
# Metric Suites & Permutation Importance
# ---------------------------------------------------------------------------

def eval_classification(y_true, y_prob):
    auc = roc_auc_score_py(y_true, y_prob)
    pr = pr_auc_score_py(y_true, y_prob)
    ll = log_loss_py(y_true, y_prob)
    brier, ece = brier_and_ece_py(y_true, y_prob)
    thr_info = optimal_f1_threshold(y_true, y_prob)
    lift_info = decile_lift_metrics(y_true, y_prob)
    return {
        "roc_auc": round(auc, 4),
        "pr_auc": round(pr, 4),
        "log_loss": round(ll, 4),
        "brier_score": round(brier, 4),
        "calibration_ece": round(ece, 4),
        "optimal_threshold": thr_info["threshold"],
        "f1_at_opt": thr_info["f1"],
        "precision_at_opt": thr_info["precision"],
        "recall_at_opt": thr_info["recall"],
        "top_10pct_lift": lift_info["top_10pct_lift"],
        "top_10pct_capture_pct": lift_info["top_10pct_capture_pct"],
        "top_20pct_lift": lift_info["top_20pct_lift"],
        "top_20pct_capture_pct": lift_info["top_20pct_capture_pct"],
        "deciles": lift_info["deciles"],
    }


def eval_regression(y_true, y_pred, X_std=None):
    n = max(len(y_true), 1)
    mu = sum(y_true) / n
    mse = sum((yt - yp) ** 2 for yt, yp in zip(y_true, y_pred)) / n
    rmse = math.sqrt(mse)
    mae = sum(abs(yt - yp) for yt, yp in zip(y_true, y_pred)) / n
    denom = sum(abs(yt) for yt in y_true)
    wape = (sum(abs(yt - yp) for yt, yp in zip(y_true, y_pred)) / denom) if denom > 1e-9 else 0.0
    sst = sum((yt - mu) ** 2 for yt in y_true)
    r2 = (1.0 - (mse * n) / sst) if sst > 1e-12 else 0.0
    sp = spearman_r(y_true, y_pred)
    bp = breusch_pagan_test(X_std, y_true, y_pred) if X_std is not None else {"applicable": False}
    return {
        "rmse": round(rmse, 4),
        "mae": round(mae, 4),
        "wape_pct": round(100.0 * wape, 2),
        "r2": round(r2, 4),
        "spearman_r": round(sp, 4),
        "homoscedasticity_breusch_pagan": bp,
    }


def permutation_importance(predict_fn, X_val, y_val, feat_names, task, seed=42, top_k=10):
    rng = random.Random(seed)
    n = len(X_val)
    if n < 20:
        return []
    sub_n = min(n, 1500)
    idx = rng.sample(range(n), sub_n) if n > sub_n else list(range(n))
    Xs = [X_val[i] for i in idx]
    ys = [y_val[i] for i in idx]
    base_pred = predict_fn(Xs)
    if task == "classification":
        base_score = roc_auc_score_py(ys, base_pred)
    else:
        base_score = -math.sqrt(sum((a - b) ** 2 for a, b in zip(ys, base_pred)) / len(ys))

    imps = []
    for j, fname in enumerate(feat_names):
        orig_col = [row[j] for row in Xs]
        if len(set(orig_col)) <= 1:
            continue
        shuf = list(orig_col)
        rng.shuffle(shuf)
        Xp = [row[:j] + [shuf[i]] + row[j + 1:] for i, row in enumerate(Xs)]
        pred = predict_fn(Xp)
        if task == "classification":
            sc = roc_auc_score_py(ys, pred)
            drop = base_score - sc
        else:
            sc = -math.sqrt(sum((a - b) ** 2 for a, b in zip(ys, pred)) / len(ys))
            drop = base_score - sc  # positive = RMSE increased when permuted
        imps.append({"feature": fname, "importance_drop": round(drop, 5)})
    imps.sort(key=lambda d: -d["importance_drop"])
    return imps[:top_k]


# ---------------------------------------------------------------------------
# Tier 1 Sklearn / LightGBM / XGBoost Runner (auto-selected when installed)
# ---------------------------------------------------------------------------

def detect_ml_stack():
    avail = {}
    for pkg in ("numpy", "pandas", "sklearn", "lightgbm", "xgboost"):
        try:
            m = __import__(pkg)
            avail[pkg] = getattr(m, "__version__", "installed")
        except ImportError:
            avail[pkg] = None
    return avail


def run_sklearn_suite(X_tr, y_tr, X_va, y_va, feat_names, task, skewed_nonneg, seed=42):
    import numpy as np  # type: ignore
    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor, RandomForestClassifier, RandomForestRegressor  # type: ignore
    from sklearn.linear_model import LogisticRegression, Ridge  # type: ignore

    Xtr = np.asarray(X_tr, dtype=np.float64)
    Xva = np.asarray(X_va, dtype=np.float64)
    ytr = np.asarray(y_tr, dtype=np.int64 if task == "classification" else np.float64)
    yva = np.asarray(y_va, dtype=np.int64 if task == "classification" else np.float64)

    leaderboard = []
    best_model = None
    best_key = -1e18
    best_predict_fn = None

    def register(name, family, params, pred_tr, pred_va, predict_fn, elapsed):
        nonlocal best_model, best_key, best_predict_fn
        if task == "classification":
            m_tr = eval_classification(y_tr, list(pred_tr))
            m_va = eval_classification(y_va, list(pred_va))
            key = m_va["roc_auc"]
            gap = round(m_tr["roc_auc"] - m_va["roc_auc"], 4)
        else:
            m_tr = eval_regression(y_tr, list(pred_tr))
            m_va = eval_regression(y_va, list(pred_va), X_std=X_va)
            key = -m_va["rmse"]
            gap = round(m_tr["r2"] - m_va["r2"], 4)
        entry = {
            "model": name,
            "family": family,
            "params": params,
            "holdout_metrics": m_va,
            "train_primary": m_tr["roc_auc"] if task == "classification" else m_tr["rmse"],
            "overfit_gap": gap,
            "runtime_sec": round(elapsed, 2),
        }
        leaderboard.append(entry)
        if key > best_key:
            best_key = key
            best_model = entry
            best_predict_fn = predict_fn

    if task == "classification":
        prior = float(np.mean(ytr))
        register("Naive Baseline (Prior)", "baseline", {}, [prior] * len(ytr), [prior] * len(yva), lambda Z: [prior] * len(Z), 0.0)

        # Tuned L2 Logistic Regression
        t0 = time.time()
        best_lr, best_lr_auc, best_lr_p = None, -1.0, {}
        for C in (0.05, 0.3, 1.0, 5.0):
            clf = LogisticRegression(C=C, max_iter=500, random_state=seed)
            clf.fit(Xtr, ytr)
            pva = clf.predict_proba(Xva)[:, 1]
            auc = roc_auc_score_py(y_va, list(pva))
            if auc > best_lr_auc:
                best_lr, best_lr_auc, best_lr_p = clf, auc, {"C": C}
        register(
            "Logistic Regression (L2, tuned)", "linear", best_lr_p,
            best_lr.predict_proba(Xtr)[:, 1], best_lr.predict_proba(Xva)[:, 1],
            lambda Z, m=best_lr: list(m.predict_proba(np.asarray(Z, dtype=np.float64))[:, 1]),
            time.time() - t0,
        )

        # Tuned HistGradientBoostingClassifier
        t0 = time.time()
        best_hgb, best_hgb_auc, best_hgb_p = None, -1.0, {}
        for lr_rate, max_leaf, l2_reg in [(0.05, 15, 1.0), (0.08, 31, 1.0), (0.05, 31, 5.0), (0.10, 15, 5.0)]:
            clf = HistGradientBoostingClassifier(
                learning_rate=lr_rate, max_leaf_nodes=max_leaf, l2_regularization=l2_reg,
                max_iter=150, min_samples_leaf=20, random_state=seed,
            )
            clf.fit(Xtr, ytr)
            pva = clf.predict_proba(Xva)[:, 1]
            auc = roc_auc_score_py(y_va, list(pva))
            if auc > best_hgb_auc:
                best_hgb, best_hgb_auc, best_hgb_p = clf, auc, {"learning_rate": lr_rate, "max_leaf_nodes": max_leaf, "l2_regularization": l2_reg}
        register(
            "HistGradientBoosting (tuned)", "gbdt", best_hgb_p,
            best_hgb.predict_proba(Xtr)[:, 1], best_hgb.predict_proba(Xva)[:, 1],
            lambda Z, m=best_hgb: list(m.predict_proba(np.asarray(Z, dtype=np.float64))[:, 1]),
            time.time() - t0,
        )

        # RandomForest
        t0 = time.time()
        rf = RandomForestClassifier(n_estimators=120, max_depth=8, min_samples_leaf=10, n_jobs=-1, random_state=seed)
        rf.fit(Xtr, ytr)
        register(
            "Random Forest", "rf", {"n_estimators": 120, "max_depth": 8, "min_samples_leaf": 10},
            rf.predict_proba(Xtr)[:, 1], rf.predict_proba(Xva)[:, 1],
            lambda Z, m=rf: list(m.predict_proba(np.asarray(Z, dtype=np.float64))[:, 1]),
            time.time() - t0,
        )

        # Optional LightGBM
        try:
            import lightgbm as lgb  # type: ignore
            t0 = time.time()
            best_lgb, best_lgb_auc, best_lgb_p = None, -1.0, {}
            for lr_rate, nl, reg_l in [(0.05, 15, 1.0), (0.05, 31, 5.0)]:
                clf = lgb.LGBMClassifier(
                    learning_rate=lr_rate, num_leaves=nl, reg_lambda=reg_l,
                    n_estimators=200, min_child_samples=20, random_state=seed, verbose=-1,
                )
                clf.fit(Xtr, ytr)
                pva = clf.predict_proba(Xva)[:, 1]
                auc = roc_auc_score_py(y_va, list(pva))
                if auc > best_lgb_auc:
                    best_lgb, best_lgb_auc, best_lgb_p = clf, auc, {"learning_rate": lr_rate, "num_leaves": nl, "reg_lambda": reg_l}
            register(
                "LightGBM (tuned)", "lightgbm", best_lgb_p,
                best_lgb.predict_proba(Xtr)[:, 1], best_lgb.predict_proba(Xva)[:, 1],
                lambda Z, m=best_lgb: list(m.predict_proba(np.asarray(Z, dtype=np.float64))[:, 1]),
                time.time() - t0,
            )
        except ImportError:
            pass

        # Optional XGBoost
        try:
            import xgboost as xgb  # type: ignore
            t0 = time.time()
            clf = xgb.XGBClassifier(
                learning_rate=0.05, max_depth=4, n_estimators=200, reg_lambda=3.0,
                subsample=0.8, colsample_bytree=0.8, eval_metric="logloss", random_state=seed,
            )
            clf.fit(Xtr, ytr)
            register(
                "XGBoost", "xgboost", {"learning_rate": 0.05, "max_depth": 4, "reg_lambda": 3.0},
                clf.predict_proba(Xtr)[:, 1], clf.predict_proba(Xva)[:, 1],
                lambda Z, m=clf: list(m.predict_proba(np.asarray(Z, dtype=np.float64))[:, 1]),
                time.time() - t0,
            )
        except ImportError:
            pass
    else:
        mu = float(np.mean(ytr))
        register("Naive Baseline (Mean)", "baseline", {}, [mu] * len(ytr), [mu] * len(yva), lambda Z: [mu] * len(Z), 0.0)

        # Ridge (+ log1p variant if right-skewed non-negative)
        for use_log in ([False, True] if skewed_nonneg else [False]):
            t0 = time.time()
            ytr_t = np.log1p(np.maximum(0.0, ytr)) if use_log else ytr
            best_rg, best_rmse, best_p = None, 1e18, {}
            for alpha in (0.5, 5.0, 50.0, 200.0):
                reg = Ridge(alpha=alpha)
                reg.fit(Xtr, ytr_t)
                pva = np.expm1(np.clip(reg.predict(Xva), -20, 20)) if use_log else reg.predict(Xva)
                rmse = math.sqrt(float(np.mean((yva - pva) ** 2)))
                if rmse < best_rmse:
                    best_rg, best_rmse, best_p = reg, rmse, {"alpha": alpha, "log1p_target": use_log}
            ptr = np.expm1(np.clip(best_rg.predict(Xtr), -20, 20)) if use_log else best_rg.predict(Xtr)
            pva = np.expm1(np.clip(best_rg.predict(Xva), -20, 20)) if use_log else best_rg.predict(Xva)
            lbl = "Ridge (log1p, tuned)" if use_log else "Ridge (tuned)"
            register(
                lbl, "linear", best_p, ptr, pva,
                lambda Z, m=best_rg, ul=use_log: list(
                    np.expm1(np.clip(m.predict(np.asarray(Z, dtype=np.float64)), -20, 20))
                    if ul else m.predict(np.asarray(Z, dtype=np.float64))
                ),
                time.time() - t0,
            )

        # HistGradientBoostingRegressor (+ log1p variant if skewed)
        for use_log in ([False, True] if skewed_nonneg else [False]):
            t0 = time.time()
            ytr_t = np.log1p(np.maximum(0.0, ytr)) if use_log else ytr
            best_hg, best_rmse, best_p = None, 1e18, {}
            for lr_rate, max_leaf, l2_reg in [(0.05, 15, 1.0), (0.08, 31, 5.0)]:
                reg = HistGradientBoostingRegressor(
                    learning_rate=lr_rate, max_leaf_nodes=max_leaf, l2_regularization=l2_reg,
                    max_iter=150, min_samples_leaf=20, random_state=seed,
                )
                reg.fit(Xtr, ytr_t)
                pva = np.expm1(np.clip(reg.predict(Xva), -20, 20)) if use_log else reg.predict(Xva)
                rmse = math.sqrt(float(np.mean((yva - pva) ** 2)))
                if rmse < best_rmse:
                    best_hg, best_rmse, best_p = reg, rmse, {"learning_rate": lr_rate, "max_leaf_nodes": max_leaf, "l2_regularization": l2_reg, "log1p_target": use_log}
            ptr = np.expm1(np.clip(best_hg.predict(Xtr), -20, 20)) if use_log else best_hg.predict(Xtr)
            pva = np.expm1(np.clip(best_hg.predict(Xva), -20, 20)) if use_log else best_hg.predict(Xva)
            lbl = "HistGradientBoosting (log1p, tuned)" if use_log else "HistGradientBoosting (tuned)"
            register(
                lbl, "gbdt", best_p, ptr, pva,
                lambda Z, m=best_hg, ul=use_log: list(
                    np.expm1(np.clip(m.predict(np.asarray(Z, dtype=np.float64)), -20, 20))
                    if ul else m.predict(np.asarray(Z, dtype=np.float64))
                ),
                time.time() - t0,
            )

        t0 = time.time()
        rf = RandomForestRegressor(n_estimators=120, max_depth=8, min_samples_leaf=10, n_jobs=-1, random_state=seed)
        rf.fit(Xtr, ytr)
        register(
            "Random Forest", "rf", {"n_estimators": 120, "max_depth": 8, "min_samples_leaf": 10},
            rf.predict(Xtr), rf.predict(Xva),
            lambda Z, m=rf: list(m.predict(np.asarray(Z, dtype=np.float64))),
            time.time() - t0,
        )

    imps = permutation_importance(best_predict_fn, X_va, y_va, feat_names, task, seed=seed)
    return leaderboard, best_model, imps


def run_stdlib_suite(X_tr, y_tr, X_va, y_va, feat_names, task, skewed_nonneg, seed=42):
    leaderboard = []
    best_model = None
    best_key = -1e18
    best_predict_fn = None

    def register(name, family, params, pred_tr, pred_va, predict_fn, elapsed):
        nonlocal best_model, best_key, best_predict_fn
        if task == "classification":
            m_tr = eval_classification(y_tr, pred_tr)
            m_va = eval_classification(y_va, pred_va)
            key = m_va["roc_auc"]
            gap = round(m_tr["roc_auc"] - m_va["roc_auc"], 4)
        else:
            m_tr = eval_regression(y_tr, pred_tr)
            m_va = eval_regression(y_va, pred_va, X_std=X_va)
            key = -m_va["rmse"]
            gap = round(m_tr["r2"] - m_va["r2"], 4)
        entry = {
            "model": name,
            "family": family,
            "params": params,
            "holdout_metrics": m_va,
            "train_primary": m_tr["roc_auc"] if task == "classification" else m_tr["rmse"],
            "overfit_gap": gap,
            "runtime_sec": round(elapsed, 2),
        }
        leaderboard.append(entry)
        if key > best_key:
            best_key = key
            best_model = entry
            best_predict_fn = predict_fn

    if task == "classification":
        prior = sum(y_tr) / max(len(y_tr), 1)
        register("Naive Baseline (Prior)", "baseline", {}, [prior] * len(y_tr), [prior] * len(y_va), lambda Z: [prior] * len(Z), 0.0)

        t0 = time.time()
        best_lr, best_auc, best_p = None, -1.0, {}
        for l2 in (0.1, 1.0, 10.0):
            clf = StdlibLogisticRegression(l2=l2, lr=0.20, epochs=110)
            clf.fit(X_tr, y_tr)
            auc = roc_auc_score_py(y_va, clf.predict_proba(X_va))
            if auc > best_auc:
                best_lr, best_auc, best_p = clf, auc, {"l2": l2}
        register(
            "Logistic Regression (L2, tuned)", "linear", best_p,
            best_lr.predict_proba(X_tr), best_lr.predict_proba(X_va),
            best_lr.predict_proba, time.time() - t0,
        )

        t0 = time.time()
        best_gb, best_auc, best_p = None, -1.0, {}
        for depth, lr_rate, n_est in [(2, 0.12, 35), (3, 0.08, 45), (3, 0.12, 30)]:
            gb = StdlibGBDT(task="classification", n_estimators=n_est, lr=lr_rate, max_depth=depth, l2_leaf=5.0, seed=seed)
            gb.fit(X_tr, y_tr)
            auc = roc_auc_score_py(y_va, gb.predict(X_va))
            if auc > best_auc:
                best_gb, best_auc, best_p = gb, auc, {"max_depth": depth, "learning_rate": lr_rate, "n_estimators": n_est, "l2_leaf": 5.0}
        register(
            "Gradient Boosted Trees (tuned)", "gbdt", best_p,
            best_gb.predict(X_tr), best_gb.predict(X_va),
            best_gb.predict, time.time() - t0,
        )
    else:
        mu = sum(y_tr) / max(len(y_tr), 1)
        register("Naive Baseline (Mean)", "baseline", {}, [mu] * len(y_tr), [mu] * len(y_va), lambda Z: [mu] * len(Z), 0.0)

        for use_log in ([False, True] if skewed_nonneg else [False]):
            t0 = time.time()
            best_rg, best_rmse, best_p = None, 1e18, {}
            for alpha in (1.0, 10.0, 100.0):
                rg = StdlibRidgeRegression(alpha=alpha, log_target=use_log)
                rg.fit(X_tr, y_tr)
                pva = rg.predict(X_va)
                rmse = math.sqrt(sum((a - b) ** 2 for a, b in zip(y_va, pva)) / max(len(y_va), 1))
                if rmse < best_rmse:
                    best_rg, best_rmse, best_p = rg, rmse, {"alpha": alpha, "log1p_target": use_log}
            lbl = "Ridge Regression (log1p, tuned)" if use_log else "Ridge Regression (tuned)"
            register(
                lbl, "linear", best_p,
                best_rg.predict(X_tr), best_rg.predict(X_va),
                best_rg.predict, time.time() - t0,
            )

        for use_log in ([False, True] if skewed_nonneg else [False]):
            t0 = time.time()
            best_gb, best_rmse, best_p = None, 1e18, {}
            for depth, lr_rate, n_est in [(2, 0.12, 35), (3, 0.08, 45)]:
                gb = StdlibGBDT(task="regression", n_estimators=n_est, lr=lr_rate, max_depth=depth, l2_leaf=5.0, log_target=use_log, seed=seed)
                gb.fit(X_tr, y_tr)
                pva = gb.predict(X_va)
                rmse = math.sqrt(sum((a - b) ** 2 for a, b in zip(y_va, pva)) / max(len(y_va), 1))
                if rmse < best_rmse:
                    best_gb, best_rmse, best_p = gb, rmse, {"max_depth": depth, "learning_rate": lr_rate, "n_estimators": n_est, "log1p_target": use_log}
            lbl = "Gradient Boosted Trees (log1p, tuned)" if use_log else "Gradient Boosted Trees (tuned)"
            register(
                lbl, "gbdt", best_p,
                best_gb.predict(X_tr), best_gb.predict(X_va),
                best_gb.predict, time.time() - t0,
            )

    imps = permutation_importance(best_predict_fn, X_va, y_va, feat_names, task, seed=seed)
    return leaderboard, best_model, imps


# ---------------------------------------------------------------------------
# BQML Fallback SQL + Standalone Production Python Script Generator
# ---------------------------------------------------------------------------

def build_bqml_sql(project, dataset, target_col, task, archetype, feature_sql=None):
    model_type = "BOOSTED_TREE_CLASSIFIER" if task == "classification" else "BOOSTED_TREE_REGRESSOR"
    model_fqn = f"`{project}.{dataset}.retail_{archetype}_baseline_model`"
    src = feature_sql.strip().rstrip(";") if feature_sql else f"SELECT * FROM `{project}.{dataset}.<feature_table>`"
    return f"""-- Ready-to-run BigQuery ML fallback ({model_type})
CREATE OR REPLACE MODEL {model_fqn}
OPTIONS(
  model_type = '{model_type}',
  input_label_cols = ['{target_col}'],
  data_split_method = 'SEQ',
  auto_class_weights = {'TRUE' if task == 'classification' else 'FALSE'},
  max_iterations = 50,
  learn_rate = 0.08,
  l2_reg = 3.0,
  enable_global_explain = TRUE
) AS
{src};

-- Evaluate on temporal holdout & inspect feature attributions
SELECT * FROM ML.EVALUATE(MODEL {model_fqn});
SELECT * FROM ML.GLOBAL_EXPLAIN(MODEL {model_fqn});
"""


def generate_standalone_script(
    output_path,
    archetype,
    task,
    target_col,
    time_col,
    group_col,
    num_cols,
    cat_cols,
    quarantined_cols,
    best_model,
    feature_sql=None,
):
    is_clf = task == "classification"
    best_family = (best_model or {}).get("family", "gbdt")
    best_params = (best_model or {}).get("params", {})
    use_log = bool(best_params.get("log1p_target", False))
    sql_block = (feature_sql or "-- Supply your BigQuery feature-extraction SELECT query here").replace('"""', '\\"\\"\\"')

    script = f'''#!/usr/bin/env python3
"""Standalone Retail ML Training & Evaluation Pipeline ({archetype.upper()} — {task}).

Auto-generated by retail-data-scientist skill.
Winning prototype family: {best_model.get("model", "HistGradientBoosting") if best_model else "HistGradientBoosting"}
Tuned params: {json.dumps(best_params)}
Quarantined leakage columns (excluded): {json.dumps(quarantined_cols)}

Usage:
  python3 {os.path.basename(output_path)} --input-csv modelling_dataset.csv --output-model model.joblib
  python3 {os.path.basename(output_path)} --bq-project YOUR_PROJECT --bq-location us-central1 --output-model model.joblib
"""

import argparse
import json
import os
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoosting{"Classifier" if is_clf else "Regressor"}
from sklearn.impute import SimpleImputer
from sklearn.linear_model import {"LogisticRegression" if is_clf else "Ridge"}
from sklearn.metrics import (
    {"average_precision_score, brier_score_loss, f1_score, log_loss, roc_auc_score" if is_clf else "mean_absolute_error, mean_squared_error, r2_score"},
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, OrdinalEncoder, StandardScaler

TARGET_COL = {target_col!r}
TIME_COL = {time_col!r}
GROUP_COL = {group_col!r}
NUMERIC_FEATURES = {json.dumps(num_cols, indent=4)}
CATEGORICAL_FEATURES = {json.dumps(cat_cols, indent=4)}
QUARANTINED_LEAKAGE_COLS = {json.dumps(quarantined_cols, indent=4)}
USE_LOG1P_TARGET = {use_log!r}

BIGQUERY_FEATURE_SQL = """
{sql_block}
"""


def load_data(args) -> pd.DataFrame:
    if args.input_csv:
        return pd.read_csv(args.input_csv)
    if args.bq_project:
        from google.cloud import bigquery
        client = bigquery.Client(project=args.bq_project)
        return client.query(BIGQUERY_FEATURE_SQL, location=args.bq_location).to_dataframe()
    raise SystemExit("Provide either --input-csv <path> or --bq-project <gcp-project>.")


def split_train_val(df: pd.DataFrame, val_frac: float = 0.20):
    """Leak-safe chronological split (preferred) or group-aware holdout."""
    df = df.dropna(subset=[TARGET_COL]).copy()
    if TIME_COL and TIME_COL in df.columns:
        uniq_dates = sorted(df[TIME_COL].astype(str).unique())
        if 2 <= len(uniq_dates) <= 12:
            val_date = uniq_dates[-1]
            tr = df[df[TIME_COL].astype(str) != val_date].copy()
            va = df[df[TIME_COL].astype(str) == val_date].copy()
            if len(tr) > 0 and len(va) > 0:
                return tr, va
        df = df.sort_values(TIME_COL).reset_index(drop=True)
        cut = int(len(df) * (1.0 - val_frac))
        return df.iloc[:cut].copy(), df.iloc[cut:].copy()
    if GROUP_COL and GROUP_COL in df.columns:
        groups = df[GROUP_COL].drop_duplicates().sample(frac=1.0, random_state=42).tolist()
        cut = int(len(groups) * (1.0 - val_frac))
        tr_g = set(groups[:cut])
        return df[df[GROUP_COL].isin(tr_g)].copy(), df[~df[GROUP_COL].isin(tr_g)].copy()
    from sklearn.model_selection import train_test_split
    strat = df[TARGET_COL] if {is_clf!r} else None
    return train_test_split(df, test_size=val_frac, random_state=42, stratify=strat)


def build_pipeline(model_choice: str = {best_family!r}):
    num_pipe = Pipeline([
        ("impute", SimpleImputer(strategy="median", add_indicator=True)),
        ("scale", StandardScaler()),
    ])
    if model_choice == "linear":
        cat_pipe = Pipeline([
            ("impute", SimpleImputer(strategy="constant", fill_value="__MISSING__")),
            ("ohe", OneHotEncoder(handle_unknown="ignore", max_categories=15)),
        ])
        est = {"LogisticRegression(C=" + str(best_params.get("C", 1.0)) + ", max_iter=1000, random_state=42)" if is_clf else "Ridge(alpha=" + str(best_params.get("alpha", 10.0)) + ")"}
    else:
        cat_pipe = Pipeline([
            ("impute", SimpleImputer(strategy="constant", fill_value="__MISSING__")),
            ("ord", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1)),
        ])
        est = HistGradientBoosting{"Classifier" if is_clf else "Regressor"}(
            learning_rate={best_params.get("learning_rate", 0.08)},
            max_leaf_nodes={best_params.get("max_leaf_nodes", 31)},
            l2_regularization={best_params.get("l2_regularization", 3.0)},
            max_iter=200,
            min_samples_leaf=20,
            random_state=42,
        )
    pre = ColumnTransformer(
        transformers=[
            ("num", num_pipe, [c for c in NUMERIC_FEATURES]),
            ("cat", cat_pipe, [c for c in CATEGORICAL_FEATURES]),
        ],
        remainder="drop",
    )
    return Pipeline([("prep", pre), ("model", est)])


def evaluate(y_true, y_pred):
    {"y_t = np.asarray(y_true, dtype=int); y_p = np.asarray(y_pred, dtype=float)" if is_clf else "y_t = np.asarray(y_true, dtype=float); y_p = np.asarray(y_pred, dtype=float)"}
    {"n10 = max(1, int(round(0.10 * len(y_t)))); order = np.argsort(-y_p); top10_rate = y_t[order[:n10]].mean(); base_rate = max(y_t.mean(), 1e-9)" if is_clf else "wape = np.sum(np.abs(y_t - y_p)) / max(np.sum(np.abs(y_t)), 1e-9)"}
    return {{
        {'"roc_auc": round(float(roc_auc_score(y_t, y_p)), 4), "pr_auc": round(float(average_precision_score(y_t, y_p)), 4), "log_loss": round(float(log_loss(y_t, np.clip(y_p, 1e-6, 1 - 1e-6))), 4), "brier": round(float(brier_score_loss(y_t, y_p)), 4), "top_10pct_lift": round(float(top10_rate / base_rate), 2)' if is_clf else '"rmse": round(float(np.sqrt(mean_squared_error(y_t, y_p))), 4), "mae": round(float(mean_absolute_error(y_t, y_p)), 4), "wape_pct": round(float(100.0 * wape), 2), "r2": round(float(r2_score(y_t, y_p)), 4)'}
    }}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-csv", default=None)
    parser.add_argument("--bq-project", default=None)
    parser.add_argument("--bq-location", default="us-central1")
    parser.add_argument("--output-model", default=None)
    args = parser.parse_args()

    df = load_data(args)
    # Enforce leakage quarantine
    df = df.drop(columns=[c for c in QUARANTINED_LEAKAGE_COLS if c in df.columns], errors="ignore")
    tr, va = split_train_val(df)

    feats = [c for c in NUMERIC_FEATURES + CATEGORICAL_FEATURES if c in df.columns]
    X_tr, y_tr = tr[feats], tr[TARGET_COL]
    X_va, y_va = va[feats], va[TARGET_COL]

    pipe = build_pipeline()
    if USE_LOG1P_TARGET and not {is_clf!r}:
        pipe.fit(X_tr, np.log1p(np.maximum(0.0, y_tr)))
        pred_va = np.expm1(np.clip(pipe.predict(X_va), -20, 20))
    else:
        pipe.fit(X_tr, y_tr)
        pred_va = pipe.predict_proba(X_va)[:, 1] if {is_clf!r} else pipe.predict(X_va)

    metrics = evaluate(y_va, pred_va)
    print(json.dumps({{"n_train": len(tr), "n_val": len(va), "holdout_metrics": metrics}}, indent=2))

    if args.output_model:
        import joblib
        joblib.dump({{"pipeline": pipe, "features": feats, "metrics": metrics, "use_log1p": USE_LOG1P_TARGET}}, args.output_model)
        print(f"Saved model artifact to {{args.output_model}}")


if __name__ == "__main__":
    main()
'''
    parent = os.path.dirname(os.path.abspath(output_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(script)
    return output_path


# ---------------------------------------------------------------------------
# Main Orchestrator
# ---------------------------------------------------------------------------

def split_rows_leaksafe(rows, time_col=None, group_col=None, val_frac=0.20, seed=42):
    if time_col:
        valid = [r for r in rows if r.get(time_col) not in (None, "")]
        if len(valid) >= 0.8 * len(rows):
            uniq_dates = sorted({str(r.get(time_col)) for r in valid})
            # If discrete cohort cutoffs (e.g. 2-12 cutoff dates), never split a single cutoff across train/val
            if 2 <= len(uniq_dates) <= 12:
                # Pick newest cutoff(s) whose share is closest to val_frac (at least 10%, at most 55%)
                best_k = 1
                best_diff = 1e9
                for k in range(1, len(uniq_dates)):
                    val_dates = set(uniq_dates[-k:])
                    frac = sum(1 for r in valid if str(r.get(time_col)) in val_dates) / len(valid)
                    if 0.08 <= frac <= 0.60 and abs(frac - val_frac) < best_diff:
                        best_diff = abs(frac - val_frac)
                        best_k = k
                val_dates = set(uniq_dates[-best_k:])
                tr = [r for r in valid if str(r.get(time_col)) not in val_dates]
                va = [r for r in valid if str(r.get(time_col)) in val_dates]
                if tr and va:
                    return tr, va, {
                        "strategy": "chronological_cutoff_boundary",
                        "time_col": time_col,
                        "train_max": max(str(r.get(time_col)) for r in tr),
                        "val_min": min(str(r.get(time_col)) for r in va),
                    }
            srt = sorted(valid, key=lambda r: str(r.get(time_col)))
            cut = int(len(srt) * (1.0 - val_frac))
            tr, va = srt[:cut], srt[cut:]
            tr_max = str(tr[-1].get(time_col)) if tr else ""
            va_min = str(va[0].get(time_col)) if va else ""
            return tr, va, {
                "strategy": "chronological_out_of_time",
                "time_col": time_col,
                "train_max": tr_max,
                "val_min": va_min,
            }
    if group_col:
        groups = list({str(r.get(group_col)) for r in rows})
        rng = random.Random(seed)
        rng.shuffle(groups)
        cut = int(len(groups) * (1.0 - val_frac))
        tr_g = set(groups[:cut])
        tr = [r for r in rows if str(r.get(group_col)) in tr_g]
        va = [r for r in rows if str(r.get(group_col)) not in tr_g]
        return tr, va, {"strategy": "group_holdout", "group_col": group_col, "n_groups": len(groups)}

    rng = random.Random(seed)
    idx = list(range(len(rows)))
    rng.shuffle(idx)
    cut = int(len(idx) * (1.0 - val_frac))
    tr = [rows[i] for i in idx[:cut]]
    va = [rows[i] for i in idx[cut:]]
    return tr, va, {"strategy": "random_holdout_warning_no_time_col"}


def main():
    parser = argparse.ArgumentParser(
        description="Retail Data Scientist — Rapid Topology Audit, Statistical Diagnostics & Supervised ML Benchmark"
    )
    parser.add_argument("--mode", choices=["topology", "audit", "evaluate"], default="evaluate")
    parser.add_argument("--archetype", choices=sorted(ARCHETYPE_EXPECTED_DOMAINS.keys()), default="general")
    parser.add_argument("--input", default=None, help="Path to CSV/CSV.GZ/JSON/JSONL/BQ-REST data file")
    parser.add_argument("--data-dir", default=None, help="Cache directory for BigQuery MCP offline mode")
    parser.add_argument("--sql-file", default=None, help="Optional single-statement BigQuery SQL file")
    parser.add_argument("--project", default=os.environ.get("BQ_PROJECT_ID", "your-gcp-project-id"))
    parser.add_argument("--dataset", default=os.environ.get("BQ_DATASET", "analytics"))
    parser.add_argument("--location", default=os.environ.get("BQ_LOCATION", "us-central1"))
    parser.add_argument("--target", default=None, help="Target column name")
    parser.add_argument("--task", choices=["auto", "classification", "regression"], default="auto")
    parser.add_argument("--time-col", default=None, help="Chronological column for leak-safe out-of-time split")
    parser.add_argument("--group-col", default=None, help="Entity ID column for group-aware split")
    parser.add_argument("--drop-cols", default="", help="Comma-separated columns to exclude")
    parser.add_argument("--keep-cols", default="", help="Comma-separated columns exempt from auto leakage quarantine")
    parser.add_argument("--max-rows", type=int, default=20000, help="Max rows to evaluate for fast turnaround")
    parser.add_argument("--val-frac", type=float, default=0.20)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--export-script", default=None, help="Write standalone reproducible Python training script here")
    args = parser.parse_args()

    feature_sql = None
    if args.sql_file and os.path.exists(args.sql_file):
        with open(args.sql_file, "r", encoding="utf-8") as f:
            feature_sql = f.read()

    # Load rows from --input, --data-dir cache, or live BigQuery (emitting NEED_DATA cleanly if unauth)
    rows = None
    if args.input:
        rows = load_rows_file(args.input, max_rows=args.max_rows)
    elif args.data_dir:
        for cand in ("dataset.json", "dataset.csv", "dataset.jsonl", "topology.json", "topology.csv"):
            p = os.path.join(args.data_dir, cand)
            if os.path.exists(p):
                rows = load_rows_file(p, max_rows=args.max_rows)
                break
        if rows is None:
            target_file = os.path.join(args.data_dir, "topology.json" if args.mode == "topology" else "dataset.json")
            os.makedirs(args.data_dir, exist_ok=True)
            sql_to_run = feature_sql
            if args.mode == "topology" and not sql_to_run:
                validate_ident(args.project, "project")
                validate_ident(args.location, "location")
                sql_to_run = (
                    f"SELECT table_schema, table_name, column_name, data_type "
                    f"FROM `{args.project}`.`region-{args.location}`.INFORMATION_SCHEMA.COLUMNS "
                    f"ORDER BY table_schema, table_name, ordinal_position"
                )
            print(json.dumps({
                "status": "NEED_DATA",
                "mode": args.mode,
                "instruction": "Execute the SQL below via execute_sql_readonly (or bq) and save the raw output to save_result_to, then re-run this exact command.",
                "queries": [{"name": args.mode, "save_result_to": target_file, "sql": sql_to_run or "<supply --sql-file or extract feature table>"}],
            }, indent=2))
            return
    elif feature_sql:
        try:
            rows = run_bq_query(feature_sql, args.project, args.location, max_rows=args.max_rows)
        except BqUnavailableError as exc:
            out_dir = args.data_dir or "/tmp/retail_ds_data"
            os.makedirs(out_dir, exist_ok=True)
            print(json.dumps({
                "status": "NEED_DATA",
                "reason": str(exc),
                "instruction": "Local bq/SDK auth unavailable. Execute via BigQuery MCP execute_sql_readonly, save output to save_result_to, and re-run with --input.",
                "queries": [{"name": args.mode, "save_result_to": os.path.join(out_dir, "dataset.json"), "sql": feature_sql}],
            }, indent=2))
            return
    else:
        raise SystemExit("Provide --input <file>, --data-dir <dir>, or --sql-file <sql>.")

    if args.mode == "topology":
        print(json.dumps(analyze_topology(rows, archetype=args.archetype), indent=2))
        return

    if not args.target:
        raise SystemExit("--target <column_name> is required for --mode audit or evaluate.")
    if not rows:
        raise SystemExit("Input dataset contains 0 rows.")
    if args.target not in rows[0]:
        raise SystemExit(f"Target column {args.target!r} not found. Available: {list(rows[0].keys())[:25]}")

    # Filter rows with valid target
    clean_rows = []
    raw_targets = []
    for r in rows:
        tv = parse_float(r.get(args.target))
        if tv is not None:
            clean_rows.append(r)
            raw_targets.append(tv)
    dropped_null_target = len(rows) - len(clean_rows)
    if len(clean_rows) < 30:
        raise SystemExit(f"Too few valid rows after dropping null targets ({len(clean_rows)}).")

    # Detect classification vs regression
    uniq_t = sorted(set(raw_targets))
    if args.task == "auto":
        task = "classification" if (len(uniq_t) == 2 and set(uniq_t).issubset({0.0, 1.0})) else "regression"
    else:
        task = args.task

    if task == "classification":
        if not set(uniq_t).issubset({0.0, 1.0}):
            raise SystemExit(f"Classification requires binary 0/1 target; got unique values {uniq_t[:10]}")
        y_all = [int(v) for v in raw_targets]
    else:
        y_all = raw_targets

    drop_cols = [c.strip() for c in args.drop_cols.split(",") if c.strip()]
    keep_cols = {c.strip() for c in args.keep_cols.split(",") if c.strip()}
    num_cols, cat_cols, id_cols, date_cols, detected_time_col = auto_detect_columns(
        clean_rows, args.target, time_col=args.time_col, group_col=args.group_col, drop_cols=drop_cols
    )

    # Leak-safe train / holdout split
    tr_rows, va_rows, split_info = split_rows_leaksafe(
        clean_rows, time_col=detected_time_col, group_col=args.group_col, val_frac=args.val_frac, seed=args.seed
    )
    y_tr = [int(parse_float(r[args.target])) if task == "classification" else parse_float(r[args.target]) for r in tr_rows]
    y_va = [int(parse_float(r[args.target])) if task == "classification" else parse_float(r[args.target]) for r in va_rows]

    # Target summary
    if task == "classification":
        tr_pos = sum(y_tr) / max(len(y_tr), 1)
        va_pos = sum(y_va) / max(len(y_va), 1)
        imbalance_ratio = round(max(tr_pos, 1 - tr_pos) / max(min(tr_pos, 1 - tr_pos), 1e-6), 2)
        target_summary = {
            "task": "classification",
            "train_positive_rate_pct": round(100.0 * tr_pos, 2),
            "holdout_positive_rate_pct": round(100.0 * va_pos, 2),
            "target_rate_shift_pts": round(100.0 * (va_pos - tr_pos), 2),
            "imbalance_ratio": imbalance_ratio,
            "class_imbalance_flag": bool(tr_pos < 0.15 or tr_pos > 0.85),
        }
        skewed_nonneg = False
    else:
        mu, sd, skew, kurt = mean_std_skew_kurt(y_tr)
        srt_y = sorted(y_tr)
        zero_pct = 100.0 * sum(1 for v in y_tr if v == 0.0) / max(len(y_tr), 1)
        nonneg = min(y_tr) >= 0.0
        skewed_nonneg = bool(nonneg and abs(skew) >= 1.2)
        target_summary = {
            "task": "regression",
            "mean": round(mu, 4),
            "median": round(quantile_sorted(srt_y, 0.5), 4),
            "std": round(sd, 4),
            "p95": round(quantile_sorted(srt_y, 0.95), 4),
            "zero_pct": round(zero_pct, 2),
            "skewness": round(skew, 2),
            "excess_kurtosis": round(kurt, 2),
            "recommend_log1p_or_tweedie": skewed_nonneg,
        }

    # Per-feature audit + Leakage Quarantine
    feature_audit = []
    quarantined = []
    snapshot_warnings = []
    clean_num_cols = []
    clean_cat_cols = []

    for c in num_cols:
        tr_raw = [parse_float(r.get(c)) for r in tr_rows]
        va_raw = [parse_float(r.get(c)) for r in va_rows]
        tr_ok = [v for v in tr_raw if v is not None]
        va_ok = [v for v in va_raw if v is not None]
        null_pct = round(100.0 * (len(tr_raw) - len(tr_ok)) / max(len(tr_raw), 1), 2)
        zero_pct = round(100.0 * sum(1 for v in tr_ok if v == 0.0) / max(len(tr_ok), 1), 2)
        mu, sd, skew, kurt = mean_std_skew_kurt(tr_ok)
        srt = sorted(tr_ok)
        q1, q3 = quantile_sorted(srt, 0.25), quantile_sorted(srt, 0.75)
        iqr = q3 - q1
        out_pct = round(100.0 * sum(1 for v in tr_ok if iqr > 0 and (v < q1 - 1.5 * iqr or v > q3 + 1.5 * iqr)) / max(len(tr_ok), 1), 2)
        psi = round(compute_psi(tr_ok, va_ok), 3)

        # Univariate signal on train
        med = quantile_sorted(srt, 0.5) if srt else 0.0
        tr_fill = [v if v is not None else med for v in tr_raw]
        if task == "classification":
            uni_auc = roc_auc_score_py(y_tr, tr_fill)
            uni_signal = round(max(uni_auc, 1.0 - uni_auc), 4)
            sig_label = "univariate_auc"
            leak_stat = uni_signal >= 0.97
        else:
            uni_r = abs(pearson_r(tr_fill, y_tr))
            uni_signal = round(uni_r, 4)
            sig_label = "abs_pearson_r"
            leak_stat = uni_signal >= 0.94

        name_leak, leak_reason = is_name_leakage(c, args.target)
        snap_w = is_snapshot_warning(c)
        if snap_w:
            snapshot_warnings.append(snap_w)

        flags = []
        if null_pct >= 20.0:
            flags.append(f"HIGH_NULL({null_pct}%)")
        if zero_pct >= 50.0:
            flags.append(f"ZERO_INFLATED({zero_pct}%)")
        if abs(skew) >= 2.0:
            flags.append(f"HEAVY_SKEW({skew:.1f})")
        if psi >= 0.25:
            flags.append(f"MAJOR_DRIFT(PSI={psi})")
        elif psi >= 0.10:
            flags.append(f"MODERATE_DRIFT(PSI={psi})")

        if (name_leak or leak_stat) and c not in keep_cols:
            reason = leak_reason if name_leak else f"Suspiciously high {sig_label}={uni_signal} (likely target leakage)"
            quarantined.append({"column": c, "reason": reason})
            flags.append("QUARANTINED_LEAKAGE")
        else:
            clean_num_cols.append(c)

        feature_audit.append({
            "column": c,
            "type": "numeric",
            "null_pct": null_pct,
            "zero_pct": zero_pct,
            "skewness": round(skew, 2),
            "outlier_iqr_pct": out_pct,
            "psi_train_vs_val": psi,
            sig_label: uni_signal,
            "flags": flags,
        })

    for c in cat_cols:
        tr_vals = [str(r.get(c)).strip() for r in tr_rows if r.get(c) not in (None, "") and str(r.get(c)).strip().lower() not in NULL_STRINGS]
        null_pct = round(100.0 * (len(tr_rows) - len(tr_vals)) / max(len(tr_rows), 1), 2)
        uniq = len(set(tr_vals))
        name_leak, leak_reason = is_name_leakage(c, args.target)
        snap_w = is_snapshot_warning(c)
        if snap_w:
            snapshot_warnings.append(snap_w)
        flags = []
        if null_pct >= 20.0:
            flags.append(f"HIGH_NULL({null_pct}%)")
        if (name_leak) and c not in keep_cols:
            quarantined.append({"column": c, "reason": leak_reason})
            flags.append("QUARANTINED_LEAKAGE")
        else:
            clean_cat_cols.append(c)
        feature_audit.append({
            "column": c,
            "type": "categorical",
            "null_pct": null_pct,
            "cardinality": uniq,
            "flags": flags,
        })

    # Fit preprocessor on train only
    prep = TabularPreprocessor(clean_num_cols, clean_cat_cols).fit(tr_rows)
    X_tr = prep.transform(tr_rows, scale=True)
    X_va = prep.transform(va_rows, scale=True)

    # VIF & Multicollinearity on standardized numeric train columns
    num_only_tr = [[row[j] for j in range(len(clean_num_cols))] for row in X_tr]
    # Note: indices of clean_num_cols in prep.feature_names may shift because of __is_null flags
    num_idx = [prep.feature_names.index(c) for c in clean_num_cols]
    num_only_tr = [[row[j] for j in num_idx] for row in X_tr]
    vifs, high_corr_pairs = compute_vif_and_corr_pairs(clean_num_cols, num_only_tr)
    for fa in feature_audit:
        if fa["column"] in vifs:
            fa["vif"] = vifs[fa["column"]]
            if vifs[fa["column"]] >= 10.0:
                fa["flags"].append(f"HIGH_VIF({vifs[fa['column']]})")

    # Missing-domain checklist for this archetype
    arch_spec = ARCHETYPE_EXPECTED_DOMAINS.get(args.archetype, ARCHETYPE_EXPECTED_DOMAINS["general"])
    audit_report = {
        "archetype": args.archetype,
        "dataset_shape": {
            "total_rows_loaded": len(rows),
            "rows_dropped_null_target": dropped_null_target,
            "n_train": len(tr_rows),
            "n_holdout": len(va_rows),
            "n_numeric_features": len(clean_num_cols),
            "n_categorical_features": len(clean_cat_cols),
            "n_model_columns_encoded": len(prep.feature_names),
            "excluded_id_or_constant_cols": [{"column": c, "reason": r} for c, r in id_cols],
            "excluded_date_cols": date_cols,
        },
        "split_info": split_info,
        "target_summary": target_summary,
        "quarantined_leakage_columns": quarantined,
        "snapshot_leakage_warnings": snapshot_warnings,
        "multicollinearity": {
            "high_vif_features_gt10": {k: v for k, v in vifs.items() if v >= 10.0},
            "high_corr_pairs_gt085": high_corr_pairs,
        },
        "drift_warnings_psi_gt010": [
            {"column": fa["column"], "psi": fa["psi_train_vs_val"]}
            for fa in feature_audit
            if fa.get("psi_train_vs_val", 0.0) >= 0.10
        ],
        "expected_high_lift_domains_checklist": [
            {"domain": d, "why_it_matters": why} for d, why in arch_spec["high_lift"]
        ],
        "feature_audit": feature_audit,
    }

    if args.mode == "audit":
        print(json.dumps(audit_report, indent=2))
        return

    # Mode == evaluate: Run Hybrid ML Suite
    ml_stack = detect_ml_stack()
    if ml_stack.get("sklearn") and ml_stack.get("numpy"):
        backend = "sklearn_native"
        leaderboard, best_model, top_importances = run_sklearn_suite(
            X_tr, y_tr, X_va, y_va, prep.feature_names, task, skewed_nonneg, seed=args.seed
        )
    else:
        backend = "python_stdlib_fallback"
        leaderboard, best_model, top_importances = run_stdlib_suite(
            X_tr, y_tr, X_va, y_va, prep.feature_names, task, skewed_nonneg, seed=args.seed
        )

    # Export standalone reproducible Python script if requested
    exported_script_path = None
    if args.export_script:
        exported_script_path = generate_standalone_script(
            output_path=args.export_script,
            archetype=args.archetype,
            task=task,
            target_col=args.target,
            time_col=detected_time_col,
            group_col=args.group_col,
            num_cols=clean_num_cols,
            cat_cols=clean_cat_cols,
            quarantined_cols=[q["column"] for q in quarantined],
            best_model=best_model,
            feature_sql=feature_sql,
        )

    # Compact executive verdict summary
    base_entry = leaderboard[0]
    if task == "classification":
        b_auc = base_entry["holdout_metrics"]["roc_auc"]
        w_auc = best_model["holdout_metrics"]["roc_auc"]
        lift10 = best_model["holdout_metrics"]["top_10pct_lift"]
        cap20 = best_model["holdout_metrics"]["top_20pct_capture_pct"]
        feas = "READY_FOR_PILOT" if w_auc >= 0.72 else ("VIABLE_WITH_FEATURE_GAPS" if w_auc >= 0.62 else "WEAK_SIGNAL_NEEDS_NEW_DATA")
        headline = f"{feas}: {best_model['model']} achieves {w_auc:.3f} ROC-AUC (+{w_auc - b_auc:.3f} vs baseline), {lift10:.2f}x Top-Decile Lift ({cap20:.1f}% capture in top 20%)."
    else:
        b_rmse = base_entry["holdout_metrics"]["rmse"]
        w_rmse = best_model["holdout_metrics"]["rmse"]
        w_r2 = best_model["holdout_metrics"]["r2"]
        w_wape = best_model["holdout_metrics"]["wape_pct"]
        rmse_imp = 100.0 * (b_rmse - w_rmse) / max(b_rmse, 1e-9)
        feas = "READY_FOR_PILOT" if w_r2 >= 0.35 else ("VIABLE_WITH_FEATURE_GAPS" if w_r2 >= 0.15 else "WEAK_SIGNAL_NEEDS_NEW_DATA")
        headline = f"{feas}: {best_model['model']} cuts RMSE by {rmse_imp:.1f}% vs baseline (RMSE={w_rmse:.3f}, WAPE={w_wape:.1f}%, R2={w_r2:.3f})."

    result = {
        "executive_verdict": headline,
        "execution_backend": backend,
        "detected_ml_stack": ml_stack,
        "audit": audit_report,
        "model_leaderboard": leaderboard,
        "winning_model": best_model,
        "top_permutation_importances": top_importances,
        "exported_script_path": exported_script_path,
        "bqml_fallback_sql": build_bqml_sql(args.project, args.dataset, args.target, task, args.archetype, feature_sql),
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
