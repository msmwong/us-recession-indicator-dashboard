#!/usr/bin/env python3
"""
US Recession Indicator Monitor — Zero-Dependency Data Pipeline & Dashboard Builder.

Modeled after us-labour-market-dashboard & us-global-inflation-dashboard.
Tracks BOTH Economic-Based Indicators and Market-Based Indicators with the
highest historical explanatory power for looming US recessions, using live
official data from FRED (Federal Reserve Bank of St. Louis) and OECD SDMX:

  Economic-Based Pillar (Real Economy, Labour, Production & Credit Supply):
    - Sahm Rule Recession Indicator (SAHMREALTIME) + Unemployment Rate (UNRATE)
    - Chauvet-Piger Smoothed US Recession Probabilities (RECPROUSM156N)
    - Chicago Fed National Activity Index (CFNAI, CFNAIMA3)
    - Weekly Initial & Continued Jobless Claims (ICSA, IC4WSA, CCSA)
    - OECD US Composite Leading Indicator (Amplitude-Adjusted CLI)
    - Temporary Help Services Employment (TEMPHELPS)
    - Housing Building Permits (PERMIT), Core Capital Goods Orders (NEWORDER),
      Mfg Avg Weekly Hours (AWHMAN), UMich Consumer Sentiment (UMCSENT)
    - Fed SLOOS Bank Lending Standards — Net % Tightening C&I Loans (DRTSCILM)
    - NBER "Big Four" Coincident Core: Real Personal Income ex-Transfers (W875RX1),
      Nonfarm Payrolls (PAYEMS), Industrial Production (INDPRO), Real Mfg &
      Trade Sales (CMRMTSPL) + Real Retail Sales (RRSFS) & Real GDP (GDPC1)

  Market-Based Pillar (Yield Curve, Credit Spreads, Financial Conditions & Equities):
    - Treasury Yield Curve: 10Y-3M (T10Y3M), 10Y-2Y (T10Y2Y), 10Y (DGS10),
      2Y (DGS2), 3M (DGS3MO), Effective Fed Funds (DFF) + NY Fed Estrella-Mishkin
      12-Month Probit Recession Probability & Post-Inversion Un-Inversion Tracker
    - Corporate Credit Spreads: ICE BofA HY OAS (BAMLH0A0HYM2), IG OAS (BAMLC0A0CM),
      CCC & Lower OAS (BAMLH0A3HYC), Moody's Baa-10Y Spread (BAA10Y)
    - Financial Conditions & Stress: Chicago Fed NFCI (NFCI, ANFCI),
      St. Louis Fed Financial Stress Index (STLFSI4)
    - Equities, Volatility & Commodities: S&P 500 (SP500), Nasdaq Composite
      (NASDAQCOM), CBOE VIX (VIXCLS), WTI Crude Oil (DCOILWTICO)
    - NBER Recession Dates (USREC) for historical shading & ROC-AUC validation

Outputs:
  - data/recession_data.json
  - data/weekly_email.html (Gmail-safe inline-CSS weekly digest)
  - index.html
  - us_recession_indicator_dashboard.html
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import html as html_lib
import http.server
import io
import json
import math
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

START_DATE = "2000-01-01"
REPO_OWNER = "msmwong"
REPO_NAME = "us-recession-indicator-dashboard"
WORKFLOW_FILE = "weekly-update.yml"
DASHBOARD_URL = f"https://{REPO_OWNER}.github.io/{REPO_NAME}/"

FRED_BATCH_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_ids}"
FRED_SINGLE_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cosd={start_date}"
OECD_US_CLI_URL = (
    "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_CLI,4.1/"
    "USA.M.LI...AA...H?startPeriod=2000-01&format=csvfile"
)

# Batched by frequency (<=10 series per batch) so FRED returns compact CSV/ZIP in 5 fast requests.
FRED_BATCHES: List[Tuple[str, List[str]]] = [
    (
        "Monthly Economic Core",
        [
            "USREC", "SAHMREALTIME", "UNRATE", "TEMPHELPS", "PAYEMS",
            "INDPRO", "W875RX1", "CMRMTSPL", "RRSFS", "CFNAI",
        ],
    ),
    (
        "Monthly Leading & Models",
        [
            "CFNAIMA3", "RECPROUSM156N", "PERMIT", "NEWORDER", "AWHMAN", "UMCSENT",
        ],
    ),
    (
        "Quarterly Credit & GDP",
        ["DRTSCILM", "GDPC1"],
    ),
    (
        "Weekly Claims & Financial Conditions",
        ["ICSA", "IC4WSA", "CCSA", "NFCI", "ANFCI", "STLFSI4"],
    ),
    (
        "Daily Yield Curve & Rates",
        ["T10Y3M", "T10Y2Y", "DGS10", "DGS2", "DGS3MO", "DFF"],
    ),
    (
        "Daily Credit, Equities & Vol",
        ["BAMLH0A0HYM2", "BAMLC0A0CM", "BAMLH0A3HYC", "BAA10Y", "VIXCLS", "SP500", "NASDAQCOM", "DCOILWTICO"],
    ),
]

FRED_META: Dict[str, Dict[str, str]] = {
    "USREC": {"name": "NBER US Recession Indicator", "pillar": "Benchmark", "freq": "Monthly"},
    "SAHMREALTIME": {"name": "Sahm Rule Recession Indicator", "pillar": "Economic", "freq": "Monthly"},
    "UNRATE": {"name": "Unemployment Rate (U-3)", "pillar": "Economic", "freq": "Monthly"},
    "TEMPHELPS": {"name": "Temporary Help Services Employment", "pillar": "Economic", "freq": "Monthly"},
    "PAYEMS": {"name": "Total Nonfarm Payrolls", "pillar": "Economic", "freq": "Monthly"},
    "INDPRO": {"name": "Industrial Production Index", "pillar": "Economic", "freq": "Monthly"},
    "W875RX1": {"name": "Real Personal Income ex-Transfers", "pillar": "Economic", "freq": "Monthly"},
    "CMRMTSPL": {"name": "Real Mfg & Trade Industries Sales", "pillar": "Economic", "freq": "Monthly"},
    "RRSFS": {"name": "Advance Real Retail & Food Services Sales", "pillar": "Economic", "freq": "Monthly"},
    "CFNAI": {"name": "Chicago Fed National Activity Index", "pillar": "Economic", "freq": "Monthly"},
    "CFNAIMA3": {"name": "Chicago Fed National Activity Index (3M MA)", "pillar": "Economic", "freq": "Monthly"},
    "RECPROUSM156N": {"name": "Chauvet-Piger Smoothed US Recession Prob", "pillar": "Economic", "freq": "Monthly"},
    "PERMIT": {"name": "New Private Housing Units Authorized (Permits)", "pillar": "Economic", "freq": "Monthly"},
    "NEWORDER": {"name": "Core Capital Goods New Orders (ex-Aircraft)", "pillar": "Economic", "freq": "Monthly"},
    "AWHMAN": {"name": "Avg Weekly Hours: Manufacturing", "pillar": "Economic", "freq": "Monthly"},
    "UMCSENT": {"name": "UMich Consumer Sentiment Index", "pillar": "Economic", "freq": "Monthly"},
    "DRTSCILM": {"name": "Fed SLOOS Net % Tightening C&I Loans", "pillar": "Economic", "freq": "Quarterly"},
    "GDPC1": {"name": "Real Gross Domestic Product", "pillar": "Economic", "freq": "Quarterly"},
    "ICSA": {"name": "Initial Jobless Claims", "pillar": "Economic", "freq": "Weekly"},
    "IC4WSA": {"name": "4-Week Moving Average Initial Claims", "pillar": "Economic", "freq": "Weekly"},
    "CCSA": {"name": "Continued Jobless Claims", "pillar": "Economic", "freq": "Weekly"},
    "NFCI": {"name": "Chicago Fed National Financial Conditions Index", "pillar": "Market", "freq": "Weekly"},
    "ANFCI": {"name": "Chicago Fed Adjusted NFCI", "pillar": "Market", "freq": "Weekly"},
    "STLFSI4": {"name": "St. Louis Fed Financial Stress Index", "pillar": "Market", "freq": "Weekly"},
    "T10Y3M": {"name": "10Y minus 3M Treasury Yield Spread", "pillar": "Market", "freq": "Daily"},
    "T10Y2Y": {"name": "10Y minus 2Y Treasury Yield Spread", "pillar": "Market", "freq": "Daily"},
    "DGS10": {"name": "10-Year Treasury Constant Maturity Yield", "pillar": "Market", "freq": "Daily"},
    "DGS2": {"name": "2-Year Treasury Constant Maturity Yield", "pillar": "Market", "freq": "Daily"},
    "DGS3MO": {"name": "3-Month Treasury Constant Maturity Yield", "pillar": "Market", "freq": "Daily"},
    "DFF": {"name": "Effective Federal Funds Rate", "pillar": "Market", "freq": "Daily"},
    "BAMLH0A0HYM2": {"name": "ICE BofA US High Yield OAS", "pillar": "Market", "freq": "Daily"},
    "BAMLC0A0CM": {"name": "ICE BofA US Investment Grade Corporate OAS", "pillar": "Market", "freq": "Daily"},
    "BAMLH0A3HYC": {"name": "ICE BofA US High Yield CCC & Lower OAS", "pillar": "Market", "freq": "Daily"},
    "BAA10Y": {"name": "Moody's Baa Corporate Yield Spread vs 10Y", "pillar": "Market", "freq": "Daily"},
    "VIXCLS": {"name": "CBOE Volatility Index (VIX)", "pillar": "Market", "freq": "Daily"},
    "SP500": {"name": "S&P 500 Index", "pillar": "Market", "freq": "Daily"},
    "NASDAQCOM": {"name": "Nasdaq Composite Index", "pillar": "Market", "freq": "Daily"},
    "DCOILWTICO": {"name": "WTI Crude Oil Spot Price", "pillar": "Market", "freq": "Daily"},
}


def fetch_bytes(
    url: str,
    timeout: int = 35,
    label: str = "",
    user_agent: Optional[str] = None,
) -> Tuple[bytes, str]:
    """Fetch raw bytes using curl (HTTP/1.1 with retry, HTTP/2 fallback), then urllib."""
    curl_bin = shutil.which("curl")
    errors: List[str] = []

    if curl_bin:
        attempts = [
            ("--http1.1", "curl/http1.1", 1, 1.5),
            ("--http1.1", "curl/http1.1", 2, 3.5),
            ("--http2", "curl/http2", 1, 5.0),
            ("--http1.1", "curl/http1.1", 3, 0.0),
        ]
        for proto_flag, transport, attempt, delay in attempts:
            cmd = [
                curl_bin,
                "-fsSL",
                proto_flag,
                "--connect-timeout",
                "12",
                "--max-time",
                str(timeout),
            ]
            if user_agent:
                cmd.extend(["-H", f"User-Agent: {user_agent}"])
            cmd.append(url)
            try:
                proc = subprocess.run(cmd, capture_output=True, timeout=timeout + 6)
            except subprocess.TimeoutExpired:
                errors.append(f"{transport}#{attempt}: timeout")
                if delay > 0:
                    time.sleep(delay)
                continue
            if proc.returncode == 0 and proc.stdout:
                return proc.stdout, transport
            err = (
                proc.stderr.decode("utf-8", errors="replace")
                if proc.stderr
                else f"exit {proc.returncode}"
            ).strip()
            errors.append(f"{transport}#{attempt}: {err[:120]}")
            if delay > 0:
                time.sleep(delay)

    req = urllib.request.Request(url, headers={"User-Agent": user_agent or "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = resp.read()
            if data:
                return data, "urllib"
    except Exception as exc:
        errors.append(f"urllib: {exc}")

    raise RuntimeError(f"Failed to fetch {label or url}: " + " | ".join(errors))


def parse_fred_csv_or_zip(raw: bytes, start_date: str = START_DATE) -> Dict[str, List[Tuple[str, float]]]:
    """Parse single CSV, multi-column CSV, or FRED multi-frequency ZIP into {series_id: [(date, val)]}."""
    out: Dict[str, List[Tuple[str, float]]] = {}

    def _parse_csv(txt: str) -> None:
        reader = csv.reader(io.StringIO(txt, newline=""))
        hdr = next(reader, None)
        if not hdr or len(hdr) < 2:
            return
        cols = [c.strip() for c in hdr[1:]]
        for c in cols:
            out.setdefault(c, [])
        for row in reader:
            if not row:
                continue
            d = row[0].strip()
            if not d or d < start_date:
                continue
            for idx, col in enumerate(cols, 1):
                if idx < len(row):
                    vstr = row[idx].strip()
                    if not vstr or vstr == ".":
                        continue
                    try:
                        val = float(vstr)
                        if math.isfinite(val):
                            out[col].append((d, val))
                    except ValueError:
                        continue

    if raw[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            for name in zf.namelist():
                if name.lower().endswith(".csv"):
                    _parse_csv(zf.read(name).decode("utf-8", errors="replace"))
    else:
        _parse_csv(raw.decode("utf-8", errors="replace"))

    for k in out:
        out[k].sort(key=lambda x: x[0])
    return out


def parse_oecd_cli_csv(csv_text: str, start_date: str = START_DATE) -> List[Tuple[str, float]]:
    """Parse OECD SDMX CSV for Amplitude-Adjusted US Composite Leading Indicator."""
    rows: List[Tuple[str, float]] = []
    reader = csv.DictReader(io.StringIO(csv_text, newline=""))
    for r in reader:
        tp = (r.get("TIME_PERIOD") or "").strip()
        ov = (r.get("OBS_VALUE") or "").strip()
        if not tp or not ov or len(tp) < 7:
            continue
        iso = f"{tp[:7]}-01"
        if iso < start_date:
            continue
        try:
            val = float(ov)
            if math.isfinite(val):
                rows.append((iso, val))
        except ValueError:
            continue
    rows.sort(key=lambda x: x[0])
    return rows


def rnum(val: Optional[float], digits: int = 2) -> Optional[float]:
    if val is None or not math.isfinite(val):
        return None
    res = round(val, digits)
    return 0.0 if res == 0.0 else res


def clamp(val: float, lo: float = 0.0, hi: float = 100.0) -> float:
    return max(lo, min(hi, val))


def linear_score(
    val: Optional[float],
    low_val: float,
    high_val: float,
    invert: bool = False,
) -> Optional[float]:
    """
    Map a raw indicator value linearly to [0, 100] recession stress score.
    - If invert=False: higher value = higher stress (low_val -> 0, high_val -> 100).
    - If invert=True:  lower value = higher stress (high_val -> 0, low_val -> 100).
    """
    if val is None or not math.isfinite(val):
        return None
    if high_val == low_val:
        return 50.0
    if not invert:
        frac = (val - low_val) / (high_val - low_val)
    else:
        frac = (high_val - val) / (high_val - low_val)
    return clamp(frac * 100.0, 0.0, 100.0)


def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def nyfed_probit_prob(spread_10y3m: Optional[float]) -> Optional[float]:
    """
    Estrella & Mishkin (1998) / NY Fed 12-month-ahead US recession probit model:
      P(Recession_{t+12}) = Phi(-0.6045 - 0.7374 * Spread_10Y3M)
    Returns probability in percent [0, 100].
    """
    if spread_10y3m is None or not math.isfinite(spread_10y3m):
        return None
    z = -0.6045 - 0.7374 * spread_10y3m
    return norm_cdf(z) * 100.0


def classify_risk(score: Optional[float]) -> Dict[str, str]:
    """Map 0-100 recession stress score into a 4-tier regime badge."""
    if score is None or not math.isfinite(score):
        return {"code": "na", "label": "N/A", "pill": "pill-neutral"}
    if score >= 75.0:
        return {"code": "alert", "label": "Recession Alert", "pill": "pill-alert"}
    if score >= 50.0:
        return {"code": "warn", "label": "Warning", "pill": "pill-warn"}
    if score >= 25.0:
        return {"code": "watch", "label": "Watch", "pill": "pill-cool"}
    return {"code": "clear", "label": "Expansion / Clear", "pill": "pill-ok"}


def classify_composite_regime(score: Optional[float]) -> Dict[str, str]:
    if score is None or not math.isfinite(score):
        return {"code": "na", "label": "N/A", "pill": "pill-neutral"}
    if score >= 65.0:
        return {"code": "alert", "label": "High Recession Risk", "pill": "pill-alert"}
    if score >= 45.0:
        return {"code": "warn", "label": "Elevated / Late-Cycle", "pill": "pill-warn"}
    if score >= 25.0:
        return {"code": "watch", "label": "Moderate Caution", "pill": "pill-cool"}
    return {"code": "clear", "label": "Low Risk / Expansion", "pill": "pill-ok"}


def extract_recession_spans(usrec: List[Tuple[str, float]]) -> List[Dict[str, str]]:
    spans: List[Dict[str, str]] = []
    in_rec = False
    start_d = ""
    last_d = ""
    for d, v in usrec:
        if v >= 0.5 and not in_rec:
            in_rec = True
            start_d = d
            last_d = d
        elif v >= 0.5 and in_rec:
            last_d = d
        elif v < 0.5 and in_rec:
            spans.append({"start": start_d, "end": d})
            in_rec = False
    if in_rec:
        spans.append({"start": start_d, "end": last_d})
    return spans


def to_monthly_avg(obs: List[Tuple[str, float]]) -> Dict[str, float]:
    buckets: Dict[str, List[float]] = {}
    for d, v in obs:
        ym = f"{d[:7]}-01"
        buckets.setdefault(ym, []).append(v)
    return {ym: sum(vs) / len(vs) for ym, vs in buckets.items()}


def to_monthly_last(obs: List[Tuple[str, float]]) -> Dict[str, float]:
    out: Dict[str, float] = {}
    for d, v in obs:
        ym = f"{d[:7]}-01"
        out[ym] = v
    return out


def forward_fill_monthly(monthly_map: Dict[str, float], months: List[str], max_gap: int = 4) -> Dict[str, Optional[float]]:
    out: Dict[str, Optional[float]] = {}
    last_val: Optional[float] = None
    gap = 0
    for m in months:
        if m in monthly_map:
            last_val = monthly_map[m]
            gap = 0
            out[m] = last_val
        elif last_val is not None and gap < max_gap:
            gap += 1
            out[m] = last_val
        else:
            out[m] = None
    return out


def compute_yoy_map(monthly_map: Dict[str, float]) -> Dict[str, float]:
    out: Dict[str, float] = {}
    for d, v in monthly_map.items():
        y, mo, _ = d.split("-")
        prev_d = f"{int(y) - 1:04d}-{mo}-01"
        pv = monthly_map.get(prev_d)
        if pv is not None and pv != 0:
            out[d] = ((v / pv) - 1.0) * 100.0
    return out


def shift_month(iso_ym01: str, delta_months: int) -> str:
    y, m, _ = iso_ym01.split("-")
    idx = int(y) * 12 + (int(m) - 1) + delta_months
    ny, nm = divmod(idx, 12)
    return f"{ny:04d}-{nm + 1:02d}-01"


def compute_roc_auc(scores: List[float], labels: List[int]) -> Optional[float]:
    """Compute exact Mann-Whitney U / ROC-AUC in pure Python (0.5 = random, 1.0 = perfect)."""
    pos = [s for s, y in zip(scores, labels) if y == 1]
    neg = [s for s, y in zip(scores, labels) if y == 0]
    if len(pos) < 3 or len(neg) < 10:
        return None
    wins = 0.0
    for p in pos:
        for n in neg:
            if p > n:
                wins += 1.0
            elif p == n:
                wins += 0.5
    return wins / (len(pos) * len(neg))


def trailing_peak_max(series_map: Dict[str, Optional[float]], months: List[str], window: int) -> Dict[str, Optional[float]]:
    out: Dict[str, Optional[float]] = {}
    for i, m in enumerate(months):
        sl = [series_map.get(months[j]) for j in range(max(0, i - window + 1), i + 1)]
        vals = [v for v in sl if v is not None]
        out[m] = max(vals) if vals else None
    return out


def trailing_min(series_map: Dict[str, Optional[float]], months: List[str], window: int) -> Dict[str, Optional[float]]:
    out: Dict[str, Optional[float]] = {}
    for i, m in enumerate(months):
        sl = [series_map.get(months[j]) for j in range(max(0, i - window + 1), i + 1)]
        vals = [v for v in sl if v is not None]
        out[m] = min(vals) if vals else None
    return out


def rolling_mean_list(vals: List[Optional[float]], window: int) -> List[Optional[float]]:
    out: List[Optional[float]] = []
    for i in range(len(vals)):
        if i + 1 < window:
            out.append(None)
            continue
        sl = vals[i + 1 - window : i + 1]
        if any(v is None for v in sl):
            out.append(None)
        else:
            out.append(sum(v for v in sl if v is not None) / window)
    return out


def weighted_average(items: List[Tuple[Optional[float], float]]) -> Optional[float]:
    num = 0.0
    den = 0.0
    for val, w in items:
        if val is not None and math.isfinite(val):
            num += val * w
            den += w
    return (num / den) if den > 0 else None


def latest_obs(obs: List[Tuple[str, float]]) -> Tuple[Optional[str], Optional[float]]:
    return obs[-1] if obs else (None, None)


def build_dataset(
    fred_raw: Dict[str, List[Tuple[str, float]]],
    oecd_cli: List[Tuple[str, float]],
    transports: Dict[str, str],
) -> Dict[str, Any]:
    now_utc = dt.datetime.now(dt.timezone.utc)
    now_hkt = now_utc + dt.timedelta(hours=8)

    usrec_obs = fred_raw["USREC"]
    recessions = extract_recession_spans(usrec_obs)
    usrec_map = {f"{d[:7]}-01": 1 if v >= 0.5 else 0 for d, v in usrec_obs}

    # Build canonical monthly spine from 2000-01-01 to latest available month across all sources
    all_month_candidates: List[str] = []
    for obs in fred_raw.values():
        if obs:
            all_month_candidates.append(f"{obs[-1][0][:7]}-01")
    if oecd_cli:
        all_month_candidates.append(f"{oecd_cli[-1][0][:7]}-01")
    max_month = max(all_month_candidates)
    months: List[str] = []
    cur = "2000-01-01"
    while cur <= max_month:
        months.append(cur)
        cur = shift_month(cur, 1)

    # Monthly maps for Economic Pillar
    sahm_m = to_monthly_last(fred_raw["SAHMREALTIME"])
    unrate_m = to_monthly_last(fred_raw["UNRATE"])
    recpro_m = to_monthly_last(fred_raw["RECPROUSM156N"])
    cfnai_m = to_monthly_last(fred_raw["CFNAI"])
    cfnai3_m = to_monthly_last(fred_raw["CFNAIMA3"])
    ic4w_m = to_monthly_avg(fred_raw["IC4WSA"])
    ic4w_yoy_m = compute_yoy_map(ic4w_m)
    ccsa_m = to_monthly_avg(fred_raw["CCSA"])
    ccsa_yoy_m = compute_yoy_map(ccsa_m)
    temp_m = to_monthly_last(fred_raw["TEMPHELPS"])
    temp_yoy_m = compute_yoy_map(temp_m)
    permit_m = to_monthly_last(fred_raw["PERMIT"])
    permit_yoy_m = compute_yoy_map(permit_m)
    neworder_m = to_monthly_last(fred_raw["NEWORDER"])
    neworder_yoy_m = compute_yoy_map(neworder_m)
    awhman_m = to_monthly_last(fred_raw["AWHMAN"])
    umcsent_m = to_monthly_last(fred_raw["UMCSENT"])
    sloos_raw_m = to_monthly_last(fred_raw["DRTSCILM"])
    sloos_m = forward_fill_monthly(sloos_raw_m, months, max_gap=4)
    cli_m = to_monthly_last(oecd_cli)

    # NBER Big 4 Coincident series (YoY %)
    payems_m = to_monthly_last(fred_raw["PAYEMS"])
    payems_yoy = compute_yoy_map(payems_m)
    indpro_m = to_monthly_last(fred_raw["INDPRO"])
    indpro_yoy = compute_yoy_map(indpro_m)
    inc_m = to_monthly_last(fred_raw["W875RX1"])
    inc_yoy = compute_yoy_map(inc_m)
    sales_m = to_monthly_last(fred_raw["CMRMTSPL"])
    sales_yoy = compute_yoy_map(sales_m)
    retail_m = to_monthly_last(fred_raw["RRSFS"])
    retail_yoy = compute_yoy_map(retail_m)
    gdpc1_m = to_monthly_last(fred_raw["GDPC1"])
    gdpc1_yoy = compute_yoy_map(gdpc1_m)

    # Monthly maps for Market Pillar (using monthly average for spreads/vol/FCI, month-end for equities)
    t10y3m_m = to_monthly_avg(fred_raw["T10Y3M"])
    t10y2y_m = to_monthly_avg(fred_raw["T10Y2Y"])
    dgs10_m = to_monthly_avg(fred_raw["DGS10"])
    dgs2_m = to_monthly_avg(fred_raw["DGS2"])
    dgs3m_m = to_monthly_avg(fred_raw["DGS3MO"])
    dff_m = to_monthly_avg(fred_raw["DFF"])
    t10yff_m = {m: dgs10_m[m] - dff_m[m] for m in months if m in dgs10_m and m in dff_m}
    hy_m = to_monthly_avg(fred_raw["BAMLH0A0HYM2"])
    ig_m = to_monthly_avg(fred_raw["BAMLC0A0CM"])
    ccc_m = to_monthly_avg(fred_raw["BAMLH0A3HYC"])
    baa10y_m = to_monthly_avg(fred_raw["BAA10Y"])
    nfci_m = to_monthly_avg(fred_raw["NFCI"])
    anfci_m = to_monthly_avg(fred_raw["ANFCI"])
    stlfsi_m = to_monthly_avg(fred_raw["STLFSI4"])
    vix_m = to_monthly_avg(fred_raw["VIXCLS"])
    sp500_m = to_monthly_last(fred_raw["SP500"])
    nasdaq_m = to_monthly_last(fred_raw["NASDAQCOM"])
    wti_m = to_monthly_avg(fred_raw["DCOILWTICO"])
    wti_yoy_m = compute_yoy_map(wti_m)

    # Forward-fill slow-reporting monthly series by 1-2 months at the tail so the latest composite
    # reflects the freshest available print of every indicator cleanly.
    sahm_ff = forward_fill_monthly(sahm_m, months, max_gap=2)
    recpro_ff = forward_fill_monthly(recpro_m, months, max_gap=3)
    cfnai3_ff = forward_fill_monthly(cfnai3_m, months, max_gap=3)
    ic4w_yoy_ff = forward_fill_monthly(ic4w_yoy_m, months, max_gap=2)
    temp_yoy_ff = forward_fill_monthly(temp_yoy_m, months, max_gap=2)
    permit_yoy_ff = forward_fill_monthly(permit_yoy_m, months, max_gap=3)
    neworder_yoy_ff = forward_fill_monthly(neworder_yoy_m, months, max_gap=3)
    umcsent_ff = forward_fill_monthly(umcsent_m, months, max_gap=3)
    cli_ff = forward_fill_monthly(cli_m, months, max_gap=2)

    # Precompute NY Fed 12M Probit probability & 12M trailing peak (captures un-inversion danger!)
    probit_m: Dict[str, Optional[float]] = {m: nyfed_probit_prob(t10y3m_m.get(m)) for m in months}
    probit_peak12_m = trailing_peak_max(probit_m, months, 12)
    t10y2y_min12_m = trailing_min({m: t10y2y_m.get(m) for m in months}, months, 12)

    # Equity drawdown from trailing 12M peak (uses SP500 where available, NASDAQCOM pre-2016)
    eq_dd_m: Dict[str, Optional[float]] = {}
    eq_yoy_m: Dict[str, Optional[float]] = {}
    for i, m in enumerate(months):
        src = sp500_m if m in sp500_m else nasdaq_m
        cur_p = src.get(m)
        if cur_p is None:
            eq_dd_m[m] = None
            eq_yoy_m[m] = None
            continue
        win_vals = [src.get(months[j]) for j in range(max(0, i - 11), i + 1)]
        win_vals = [v for v in win_vals if v is not None]
        pk = max(win_vals) if win_vals else cur_p
        eq_dd_m[m] = ((cur_p / pk) - 1.0) * 100.0 if pk > 0 else 0.0
        prev_p = src.get(shift_month(m, -12))
        eq_yoy_m[m] = ((cur_p / prev_p) - 1.0) * 100.0 if (prev_p and prev_p > 0) else None

    # Compute monthly historical component scores (0-100) + Economic, Market & Composite Scores
    composite_rows: List[Dict[str, Any]] = []
    hist_comp_scores: Dict[str, Dict[str, Optional[float]]] = {
        k: {}
        for k in (
            "sahm", "recpro", "cfnai3", "claims_yoy", "oecd_cli",
            "temp_yoy", "cyclical", "sloos",
            "yc_10y3m", "yc_10y2y", "credit_broad", "credit_ccc",
            "nfci", "stlfsi", "equity_dd", "vix",
            "econ", "market", "overall",
        )
    }

    for i, m in enumerate(months):
        # --- Economic Pillar Component Scores (0-100) ---
        s_sahm = linear_score(sahm_ff.get(m), 0.05, 0.50, invert=False)
        s_recpro = linear_score(recpro_ff.get(m), 2.0, 45.0, invert=False)
        s_cfnai3 = linear_score(cfnai3_ff.get(m), -0.75, 0.15, invert=True)
        s_claims = linear_score(ic4w_yoy_ff.get(m), 0.0, 22.0, invert=False)

        cli_v = cli_ff.get(m)
        cli_6m_prev = cli_ff.get(shift_month(m, -6))
        cli_6m_chg = (cli_v - cli_6m_prev) if (cli_v is not None and cli_6m_prev is not None) else None
        s_cli_lvl = linear_score(cli_v, 98.8, 100.8, invert=True)
        s_cli_mom = linear_score(cli_6m_chg, -1.2, 0.5, invert=True)
        s_cli = weighted_average([(s_cli_lvl, 0.6), (s_cli_mom, 0.4)])

        s_temp = linear_score(temp_yoy_ff.get(m), -7.5, 2.0, invert=True)
        s_permit = linear_score(permit_yoy_ff.get(m), -25.0, 5.0, invert=True)
        s_capex = linear_score(neworder_yoy_ff.get(m), -8.0, 4.0, invert=True)
        s_sent = linear_score(umcsent_ff.get(m), 55.0, 88.0, invert=True)
        s_cyclical = weighted_average([(s_permit, 0.45), (s_capex, 0.35), (s_sent, 0.20)])
        s_sloos = linear_score(sloos_m.get(m), 0.0, 50.0, invert=False)

        econ_score = weighted_average([
            (s_sahm, 0.18),
            (s_recpro, 0.14),
            (s_cfnai3, 0.14),
            (s_claims, 0.12),
            (s_cli, 0.12),
            (s_temp, 0.10),
            (s_cyclical, 0.10),
            (s_sloos, 0.10),
        ])

        # --- Market Pillar Component Scores (0-100) ---
        # Yield Curve 10Y-3M: blends current probit (60%) + trailing 12M peak probit (40%)
        # so un-inversion right before recession start does NOT falsely drop risk to 0!
        p_now = probit_m.get(m)
        p_pk12 = probit_peak12_m.get(m)
        p_eff = weighted_average([(p_now, 0.60), (p_pk12, 0.40)])
        s_yc10y3m = linear_score(p_eff, 10.0, 55.0, invert=False)

        # 10Y-2Y curve: blends current spread (60%) + 12M trailing trough (40%)
        sp2_now = t10y2y_m.get(m)
        sp2_min12 = t10y2y_min12_m.get(m)
        sp2_eff = weighted_average([(sp2_now, 0.60), (sp2_min12, 0.40)])
        s_yc10y2y = linear_score(sp2_eff, -0.50, 0.80, invert=True)

        # Broad Credit Spreads: HY OAS (when available) + long-history Moody's Baa-10Y
        s_hy = linear_score(hy_m.get(m), 3.20, 6.50, invert=False)
        s_baa = linear_score(baa10y_m.get(m), 1.80, 3.60, invert=False)
        s_credit_broad = weighted_average([(s_hy, 0.65), (s_baa, 0.35)]) if s_hy is not None else s_baa

        # Credit Tier Distress: CCC OAS (when available) else fallback to Baa spread
        s_ccc = linear_score(ccc_m.get(m), 7.50, 14.50, invert=False)
        s_nfci = linear_score(nfci_m.get(m), -0.45, 0.55, invert=False)
        s_stlfsi = linear_score(stlfsi_m.get(m), -0.50, 1.25, invert=False)
        s_eq = linear_score(eq_dd_m.get(m), -22.0, -2.0, invert=True)
        s_vix = linear_score(vix_m.get(m), 14.0, 32.0, invert=False)

        market_score = weighted_average([
            (s_yc10y3m, 0.20),
            (s_yc10y2y, 0.14),
            (s_credit_broad, 0.16),
            (s_ccc, 0.10),
            (s_nfci, 0.12),
            (s_stlfsi, 0.10),
            (s_eq, 0.10),
            (s_vix, 0.08),
        ])

        overall_score = weighted_average([(econ_score, 0.50), (market_score, 0.50)])

        for k, val in (
            ("sahm", s_sahm), ("recpro", s_recpro), ("cfnai3", s_cfnai3),
            ("claims_yoy", s_claims), ("oecd_cli", s_cli), ("temp_yoy", s_temp),
            ("cyclical", s_cyclical), ("sloos", s_sloos),
            ("yc_10y3m", s_yc10y3m), ("yc_10y2y", s_yc10y2y),
            ("credit_broad", s_credit_broad), ("credit_ccc", s_ccc),
            ("nfci", s_nfci), ("stlfsi", s_stlfsi), ("equity_dd", s_eq), ("vix", s_vix),
            ("econ", econ_score), ("market", market_score), ("overall", overall_score),
        ):
            hist_comp_scores[k][m] = val

        composite_rows.append({
            "date": m,
            "overall": rnum(overall_score, 1),
            "econ": rnum(econ_score, 1),
            "market": rnum(market_score, 1),
            "usrec": usrec_map.get(m, 0),
        })

    # Compute Empirical Historical Explanatory Power (ROC-AUC vs. NBER Recessions, 2000-present)
    # Evaluates BOTH:
    #   - Leading AUC: predicts recession starting/occurring within next 1..12 months
    #   - Coincident AUC: detects active NBER recession month (t)
    lead12_labels: Dict[str, int] = {}
    for i, m in enumerate(months):
        if i + 12 >= len(months):
            continue
        any_rec = any(usrec_map.get(months[j], 0) == 1 for j in range(i + 1, min(len(months), i + 13)))
        lead12_labels[m] = 1 if any_rec else 0

    validation_specs = [
        ("overall", "Composite Risk Index (50/50)", "Composite", "Overall"),
        ("market", "Market Pillar Composite", "Market", "Leading"),
        ("econ", "Economic Pillar Composite", "Economic", "Coincident/Lead"),
        ("yc_10y3m", "10Y-3M Yield Curve Probit", "Market", "12M Leading"),
        ("yc_10y2y", "10Y-2Y Yield Curve Spread", "Market", "12M Leading"),
        ("sloos", "Fed SLOOS Bank Tightening", "Economic", "6-12M Leading"),
        ("oecd_cli", "OECD US Leading Indicator", "Economic", "6-9M Leading"),
        ("temp_yoy", "Temp Help Employment YoY", "Economic", "3-9M Leading"),
        ("cyclical", "Permits / CapEx / UMich", "Economic", "6-12M Leading"),
        ("credit_broad", "Corporate Credit Spreads", "Market", "3-6M Leading"),
        ("nfci", "Chicago Fed NFCI Conditions", "Market", "3-6M Leading"),
        ("stlfsi", "St. Louis Fed Stress Index", "Market", "3-6M Leading"),
        ("claims_yoy", "Initial Claims 4W YoY Surge", "Economic", "1-4M Leading"),
        ("sahm", "Sahm Rule Indicator", "Economic", "Real-Time"),
        ("cfnai3", "Chicago Fed CFNAI (3M MA)", "Economic", "Real-Time"),
        ("recpro", "Chauvet-Piger Rec Prob", "Economic", "Real-Time"),
        ("equity_dd", "Equity Drawdown (52W)", "Market", "3-6M Leading"),
        ("vix", "CBOE VIX Implied Volatility", "Market", "1-4M Leading"),
    ]
    validation_rows: List[Dict[str, Any]] = []
    auc_lookup: Dict[str, Dict[str, Optional[float]]] = {}
    for key, label, pillar, horizon in validation_specs:
        s_lead, y_lead = [], []
        s_coin, y_coin = [], []
        for m in months:
            sv = hist_comp_scores[key].get(m)
            if sv is None:
                continue
            if m in lead12_labels:
                s_lead.append(sv)
                y_lead.append(lead12_labels[m])
            if m in usrec_map:
                s_coin.append(sv)
                y_coin.append(usrec_map[m])
        auc_lead = compute_roc_auc(s_lead, y_lead)
        auc_coin = compute_roc_auc(s_coin, y_coin)
        best_auc = max([v for v in (auc_lead, auc_coin) if v is not None], default=None)
        auc_lookup[key] = {
            "lead12": rnum(auc_lead, 3),
            "coincident": rnum(auc_coin, 3),
            "best": rnum(best_auc, 3),
        }
        validation_rows.append({
            "key": key,
            "label": label,
            "pillar": pillar,
            "horizon": horizon,
            "auc_lead12": rnum(auc_lead, 3),
            "auc_coincident": rnum(auc_coin, 3),
            "auc_best": rnum(best_auc, 3),
        })
    validation_rows.sort(key=lambda r: (r["auc_best"] or 0.0), reverse=True)

    # Latest high-resolution snapshot values for KPI cards & Scorecard (using exact latest daily/weekly/monthly dates)
    d_sahm, v_sahm = latest_obs(fred_raw["SAHMREALTIME"])
    d_unrate, v_unrate = latest_obs(fred_raw["UNRATE"])
    d_recpro, v_recpro = latest_obs(fred_raw["RECPROUSM156N"])
    d_cfnai3, v_cfnai3 = latest_obs(fred_raw["CFNAIMA3"])
    d_cfnai, v_cfnai = latest_obs(fred_raw["CFNAI"])
    d_icsa, v_icsa = latest_obs(fred_raw["ICSA"])
    d_ic4w, v_ic4w = latest_obs(fred_raw["IC4WSA"])
    d_ccsa, v_ccsa = latest_obs(fred_raw["CCSA"])
    ic4w_obs = fred_raw["IC4WSA"]
    v_ic4w_yoy = None
    if len(ic4w_obs) > 52 and ic4w_obs[-53][1] > 0:
        v_ic4w_yoy = ((ic4w_obs[-1][1] / ic4w_obs[-53][1]) - 1.0) * 100.0
    d_cli, v_cli = latest_obs(oecd_cli)
    v_cli_6m = (v_cli - cli_m[shift_month(d_cli, -6)]) if (d_cli and shift_month(d_cli, -6) in cli_m) else None
    d_temp, v_temp = latest_obs(fred_raw["TEMPHELPS"])
    v_temp_yoy = temp_yoy_m.get(f"{d_temp[:7]}-01") if d_temp else None
    d_permit, v_permit = latest_obs(fred_raw["PERMIT"])
    v_permit_yoy = permit_yoy_m.get(f"{d_permit[:7]}-01") if d_permit else None
    d_neworder, v_neworder = latest_obs(fred_raw["NEWORDER"])
    v_neworder_yoy = neworder_yoy_m.get(f"{d_neworder[:7]}-01") if d_neworder else None
    d_awhman, v_awhman = latest_obs(fred_raw["AWHMAN"])
    d_umcsent, v_umcsent = latest_obs(fred_raw["UMCSENT"])
    d_sloos, v_sloos = latest_obs(fred_raw["DRTSCILM"])

    d_t10y3m, v_t10y3m = latest_obs(fred_raw["T10Y3M"])
    d_t10y2y, v_t10y2y = latest_obs(fred_raw["T10Y2Y"])
    d_dgs10, v_dgs10 = latest_obs(fred_raw["DGS10"])
    d_dgs2, v_dgs2 = latest_obs(fred_raw["DGS2"])
    d_dgs3m, v_dgs3m = latest_obs(fred_raw["DGS3MO"])
    d_dff, v_dff = latest_obs(fred_raw["DFF"])
    v_t10yff = (v_dgs10 - v_dff) if (v_dgs10 is not None and v_dff is not None) else None
    v_probit_now = nyfed_probit_prob(v_t10y3m)
    v_probit_pk12 = probit_peak12_m.get(months[-1])
    d_hy, v_hy = latest_obs(fred_raw["BAMLH0A0HYM2"])
    d_ig, v_ig = latest_obs(fred_raw["BAMLC0A0CM"])
    d_ccc, v_ccc = latest_obs(fred_raw["BAMLH0A3HYC"])
    d_baa, v_baa = latest_obs(fred_raw["BAA10Y"])
    d_nfci, v_nfci = latest_obs(fred_raw["NFCI"])
    d_anfci, v_anfci = latest_obs(fred_raw["ANFCI"])
    d_stlfsi, v_stlfsi = latest_obs(fred_raw["STLFSI4"])
    d_vix, v_vix = latest_obs(fred_raw["VIXCLS"])
    vix_obs = fred_raw["VIXCLS"]
    v_vix_ma20 = (
        sum(v for _, v in vix_obs[-20:]) / 20.0
        if len(vix_obs) >= 20
        else v_vix
    )
    d_sp500, v_sp500 = latest_obs(fred_raw["SP500"])
    sp_obs = fred_raw["SP500"]
    sp_52w_hi = max(v for _, v in sp_obs[-252:]) if sp_obs else None
    v_sp_dd = ((v_sp500 / sp_52w_hi) - 1.0) * 100.0 if (v_sp500 and sp_52w_hi) else None
    v_sp_yoy = ((v_sp500 / sp_obs[-253][1]) - 1.0) * 100.0 if len(sp_obs) > 252 else None
    d_wti, v_wti = latest_obs(fred_raw["DCOILWTICO"])

    # Live high-frequency component scores for the 16-row scorecard
    sc_sahm = linear_score(v_sahm, 0.05, 0.50, invert=False)
    sc_recpro = linear_score(v_recpro, 2.0, 45.0, invert=False)
    sc_cfnai3 = linear_score(v_cfnai3, -0.75, 0.15, invert=True)
    sc_claims = linear_score(v_ic4w_yoy, 0.0, 22.0, invert=False)
    sc_cli = weighted_average([
        (linear_score(v_cli, 98.8, 100.8, invert=True), 0.6),
        (linear_score(v_cli_6m, -1.2, 0.5, invert=True), 0.4),
    ])
    sc_temp = linear_score(v_temp_yoy, -7.5, 2.0, invert=True)
    sc_cyclical = weighted_average([
        (linear_score(v_permit_yoy, -25.0, 5.0, invert=True), 0.45),
        (linear_score(v_neworder_yoy, -8.0, 4.0, invert=True), 0.35),
        (linear_score(v_umcsent, 55.0, 88.0, invert=True), 0.20),
    ])
    sc_sloos = linear_score(v_sloos, 0.0, 50.0, invert=False)

    sc_yc10y3m = linear_score(weighted_average([(v_probit_now, 0.60), (v_probit_pk12, 0.40)]), 10.0, 55.0, invert=False)
    sp2_min12_now = t10y2y_min12_m.get(months[-1])
    sc_yc10y2y = linear_score(weighted_average([(v_t10y2y, 0.60), (sp2_min12_now, 0.40)]), -0.50, 0.80, invert=True)
    sc_credit_broad = weighted_average([
        (linear_score(v_hy, 3.20, 6.50, invert=False), 0.65),
        (linear_score(v_baa, 1.80, 3.60, invert=False), 0.35),
    ])
    sc_ccc = linear_score(v_ccc, 7.50, 14.50, invert=False)
    sc_nfci = linear_score(v_nfci, -0.45, 0.55, invert=False)
    sc_stlfsi = linear_score(v_stlfsi, -0.50, 1.25, invert=False)
    sc_eq = linear_score(v_sp_dd, -22.0, -2.0, invert=True)
    sc_vix = linear_score(v_vix_ma20, 14.0, 32.0, invert=False)

    live_econ_score = weighted_average([
        (sc_sahm, 0.18), (sc_recpro, 0.14), (sc_cfnai3, 0.14), (sc_claims, 0.12),
        (sc_cli, 0.12), (sc_temp, 0.10), (sc_cyclical, 0.10), (sc_sloos, 0.10),
    ])
    live_market_score = weighted_average([
        (sc_yc10y3m, 0.20), (sc_yc10y2y, 0.14), (sc_credit_broad, 0.16), (sc_ccc, 0.10),
        (sc_nfci, 0.12), (sc_stlfsi, 0.10), (sc_eq, 0.10), (sc_vix, 0.08),
    ])
    live_overall_score = weighted_average([(live_econ_score, 0.50), (live_market_score, 0.50)])

    def make_row(
        key: str,
        pillar: str,
        category: str,
        label: str,
        series_id: str,
        date_str: Optional[str],
        display_val: str,
        detail: str,
        threshold: str,
        lead_time: str,
        weight_pct: int,
        score_val: Optional[float],
    ) -> Dict[str, Any]:
        return {
            "key": key,
            "pillar": pillar,
            "category": category,
            "label": label,
            "series_id": series_id,
            "date": date_str,
            "display_val": display_val,
            "detail": detail,
            "threshold": threshold,
            "lead_time": lead_time,
            "weight_pct": weight_pct,
            "score": rnum(score_val, 1),
            "auc": auc_lookup.get(key, {}).get("best"),
            "signal": classify_risk(score_val),
        }

    scorecard: List[Dict[str, Any]] = [
        # Economic Pillar (8)
        make_row(
            "sahm", "Economic", "Labour Turning Point", "Sahm Rule Indicator", "SAHMREALTIME",
            d_sahm, f"{v_sahm:+.2f} pp" if v_sahm is not None else "—",
            f"U-3: {v_unrate:.1f}% (Trigger >= +0.50 pp)" if v_unrate is not None else "",
            ">= +0.50 pp", "Real-Time (0-2m)", 18, sc_sahm,
        ),
        make_row(
            "recpro", "Economic", "Markov Regime Model", "Chauvet-Piger Recession Prob", "RECPROUSM156N",
            d_recpro, f"{v_recpro:.2f}%" if v_recpro is not None else "—",
            "Dynamic-factor model of NBER Big-4 series",
            ">= 20% Warn / >= 40% Alert", "Real-Time (1-2m)", 14, sc_recpro,
        ),
        make_row(
            "cfnai3", "Economic", "Broad Activity (85 Series)", "Chicago Fed CFNAI (3M MA)", "CFNAIMA3",
            d_cfnai3, f"{v_cfnai3:+.2f}" if v_cfnai3 is not None else "—",
            f"1M CFNAI: {v_cfnai:+.2f} (0.00 = trend growth)" if v_cfnai is not None else "",
            "<= -0.35 Warn / <= -0.70 Alert", "Real-Time (0-2m)", 14, sc_cfnai3,
        ),
        make_row(
            "claims_yoy", "Economic", "Weekly Labour Pulse", "Initial Jobless Claims (4W MA)", "IC4WSA",
            d_ic4w, f"{v_ic4w / 1000:.1f}k ({v_ic4w_yoy:+.1f}% YoY)" if (v_ic4w and v_ic4w_yoy is not None) else "—",
            f"Latest Wk: {v_icsa / 1000:.1f}k · Cont: {v_ccsa / 1e6:.2f}M" if (v_icsa and v_ccsa) else "",
            ">= +15% YoY Surge", "Leading (1-4m)", 12, sc_claims,
        ),
        make_row(
            "oecd_cli", "Economic", "Composite Leading Index", "OECD US Leading Indicator", "OECD CLI",
            d_cli, f"{v_cli:.2f}" if v_cli is not None else "—",
            f"6M Chg: {v_cli_6m:+.2f} pts (100.0 = trend)" if v_cli_6m is not None else "",
            "< 99.5 & Falling", "Leading (6-9m)", 12, sc_cli,
        ),
        make_row(
            "temp_yoy", "Economic", "Early Labour Canary", "Temp Help Employment (YoY)", "TEMPHELPS",
            d_temp, f"{v_temp_yoy:+.1f}% YoY" if v_temp_yoy is not None else "—",
            f"Level: {v_temp / 1000:.2f}M workers" if v_temp is not None else "",
            "<= -3% Warn / <= -6% Alert", "Leading (3-9m)", 10, sc_temp,
        ),
        make_row(
            "cyclical", "Economic", "Housing, CapEx & Sentiment", "Permits / CapEx / UMich", "PERMIT+NEWORDER",
            d_permit, f"Perm {v_permit_yoy:+.1f}% · CapEx {v_neworder_yoy:+.1f}%" if (v_permit_yoy is not None and v_neworder_yoy is not None) else "—",
            f"UMich Sent: {v_umcsent:.1f} · Mfg Hrs: {v_awhman:.1f}h" if (v_umcsent and v_awhman) else "",
            "Perm <-15% / Sent <65", "Leading (6-12m)", 10, sc_cyclical,
        ),
        make_row(
            "sloos", "Economic", "Credit Supply Cycle", "Fed SLOOS C&I Tightening", "DRTSCILM",
            d_sloos, f"{v_sloos:+.1f}% Net" if v_sloos is not None else "—",
            "Net % banks tightening C&I loans (Quarterly)",
            ">= +25% Warn / >= +45% Alert", "Leading (6-12m)", 10, sc_sloos,
        ),
        # Market Pillar (8)
        make_row(
            "yc_10y3m", "Market", "Yield Curve Probit", "10Y-3M Spread & NY Fed Probit", "T10Y3M",
            d_t10y3m, f"{v_t10y3m:+.2f}% ({v_probit_now:.1f}% prob)" if (v_t10y3m is not None and v_probit_now is not None) else "—",
            f"12M Peak Probit: {v_probit_pk12:.1f}% (Un-inv check)" if v_probit_pk12 is not None else "",
            "< 0.00% / Probit >= 30%", "Leading (9-18m)", 20, sc_yc10y3m,
        ),
        make_row(
            "yc_10y2y", "Market", "Bond Curve & Policy", "10Y-2Y Treasury Curve", "T10Y2Y",
            d_t10y2y, f"{v_t10y2y:+.2f}%" if v_t10y2y is not None else "—",
            f"10Y-FF: {v_t10yff:+.2f}% · 12M Low: {sp2_min12_now:+.2f}%" if (v_t10yff is not None and sp2_min12_now is not None) else "",
            "< 0.00% or Post-Inv Steepen", "Leading (9-18m)", 14, sc_yc10y2y,
        ),
        make_row(
            "credit_broad", "Market", "Corporate Credit Risk", "High Yield & Baa Credit OAS", "BAMLH0A0HYM2",
            d_hy, f"HY {v_hy:.2f}% · Baa {v_baa:.2f}%" if (v_hy is not None and v_baa is not None) else "—",
            f"IG OAS: {v_ig:.2f}% ({v_ig * 100:.0f} bps)" if v_ig is not None else "",
            "HY >= 4.75% / Baa >= 2.8%", "Leading (3-6m)", 16, sc_credit_broad,
        ),
        make_row(
            "credit_ccc", "Market", "Lower-Tier Credit Distress", "CCC & Lower HY OAS", "BAMLH0A3HYC",
            d_ccc, f"{v_ccc:.2f}% ({v_ccc * 100:.0f} bps)" if v_ccc is not None else "—",
            f"CCC - IG Decompression: {(v_ccc - v_ig):.2f}%" if (v_ccc is not None and v_ig is not None) else "",
            ">= 10.5% Warn / >= 13.0% Alert", "Leading (3-9m)", 10, sc_ccc,
        ),
        make_row(
            "nfci", "Market", "Systemic Conditions (105)", "Chicago Fed NFCI", "NFCI",
            d_nfci, f"{v_nfci:+.2f}" if v_nfci is not None else "—",
            f"Adjusted NFCI: {v_anfci:+.2f} (>0 = tighter)" if v_anfci is not None else "",
            ">= 0.00 Warn / >= +0.50 Alert", "Leading (3-6m)", 12, sc_nfci,
        ),
        make_row(
            "stlfsi", "Market", "Market Stress (18 Series)", "St. Louis Fed Stress Index", "STLFSI4",
            d_stlfsi, f"{v_stlfsi:+.2f}" if v_stlfsi is not None else "—",
            "Weekly financial stress (0.00 = normal)",
            ">= +0.50 Warn / >= +1.25 Alert", "Leading (2-6m)", 10, sc_stlfsi,
        ),
        make_row(
            "equity_dd", "Market", "Equity Cycle Signal", "S&P 500 52W Drawdown", "SP500",
            d_sp500, f"{v_sp_dd:+.1f}% (SPX {v_sp500:,.0f})" if (v_sp_dd is not None and v_sp500 is not None) else "—",
            f"YoY Return: {v_sp_yoy:+.1f}% · 52W High: {sp_52w_hi:,.0f}" if (v_sp_yoy is not None and sp_52w_hi) else "",
            "<= -10% Warn / <= -20% Alert", "Leading (3-6m)", 10, sc_eq,
        ),
        make_row(
            "vix", "Market", "Implied Volatility", "CBOE VIX (20D Avg / Spot)", "VIXCLS",
            d_vix, f"{v_vix_ma20:.1f} (Spot {v_vix:.1f})" if (v_vix_ma20 is not None and v_vix is not None) else "—",
            f"WTI Oil: ${v_wti:.2f}/bbl" if v_wti is not None else "",
            ">= 23 Warn / >= 30 Alert", "Leading (1-4m)", 8, sc_vix,
        ),
    ]

    def count_tiers(rows_sub: List[Dict[str, Any]]) -> Tuple[int, int, int]:
        red = sum(1 for r in rows_sub if r["signal"]["code"] == "alert")
        amber = sum(1 for r in rows_sub if r["signal"]["code"] in ("warn", "watch"))
        green = sum(1 for r in rows_sub if r["signal"]["code"] == "clear")
        return red, amber, green

    econ_rows = [r for r in scorecard if r["pillar"] == "Economic"]
    mkt_rows = [r for r in scorecard if r["pillar"] == "Market"]
    econ_red, econ_amber, econ_green = count_tiers(econ_rows)
    mkt_red, mkt_amber, mkt_green = count_tiers(mkt_rows)

    composite = {
        "overall_score": rnum(live_overall_score, 1),
        "econ_score": rnum(live_econ_score, 1),
        "market_score": rnum(live_market_score, 1),
        "overall_regime": classify_composite_regime(live_overall_score),
        "econ_regime": classify_composite_regime(live_econ_score),
        "market_regime": classify_composite_regime(live_market_score),
        "econ_red": econ_red,
        "econ_amber": econ_amber,
        "econ_green": econ_green,
        "market_red": mkt_red,
        "market_amber": mkt_amber,
        "market_green": mkt_green,
        "total_alert": econ_red + mkt_red,
        "total_caution": econ_amber + mkt_amber,
        "total_clear": econ_green + mkt_green,
        "divergence": rnum((live_market_score or 0.0) - (live_econ_score or 0.0), 1),
    }

    # Build chart time series payloads (clean, compact monthly/weekly arrays for fast zero-CDN SVG rendering)
    # 1. Labour Turning Points (Monthly)
    series_labour = [
        {
            "date": m,
            "sahm": rnum(sahm_m.get(m), 2),
            "unrate": rnum(unrate_m.get(m), 1),
            "temp_yoy": rnum(temp_yoy_m.get(m), 2),
        }
        for m in months
        if (m in sahm_m or m in temp_yoy_m)
    ]

    # 2. Weekly Claims (Weekly, with YoY % surge)
    icsa_map = dict(fred_raw["ICSA"])
    ccsa_map = dict(fred_raw["CCSA"])
    series_claims: List[Dict[str, Any]] = []
    for idx_w, (dw, vw) in enumerate(ic4w_obs):
        prev_y = ic4w_obs[idx_w - 52][1] if idx_w >= 52 else None
        yoy_c = ((vw / prev_y) - 1.0) * 100.0 if (prev_y and prev_y > 0) else None
        series_claims.append({
            "date": dw,
            "icsa_k": rnum(icsa_map.get(dw, vw) / 1000.0, 1),
            "ic4w_k": rnum(vw / 1000.0, 1),
            "ic4w_yoy": rnum(yoy_c, 1),
            "ccsa_m": rnum(ccsa_map[dw] / 1e6, 2) if dw in ccsa_map else None,
        })

    # 3. Broad Activity & CLI (Monthly)
    series_activity = [
        {
            "date": m,
            "cfnai": rnum(cfnai_m.get(m), 2),
            "cfnai3": rnum(cfnai3_m.get(m), 2),
            "oecd_cli": rnum(cli_m.get(m), 2),
        }
        for m in months
        if (m in cfnai3_m or m in cli_m)
    ]

    # 4. Models & Credit Supply (Monthly)
    series_models_sloos = [
        {
            "date": m,
            "recpro": rnum(recpro_m.get(m), 2),
            "sloos": rnum(sloos_m.get(m), 1),
        }
        for m in months
        if (m in recpro_m or sloos_m.get(m) is not None)
    ]

    # 5. NBER Big Four Coincident Indicators (Monthly YoY %)
    series_nber4 = [
        {
            "date": m,
            "income_yoy": rnum(inc_yoy.get(m), 2),
            "payrolls_yoy": rnum(payems_yoy.get(m), 2),
            "indpro_yoy": rnum(indpro_yoy.get(m), 2),
            "sales_yoy": rnum(sales_yoy.get(m), 2),
            "retail_yoy": rnum(retail_yoy.get(m), 2),
        }
        for m in months
        if any(m in mp for mp in (inc_yoy, payems_yoy, indpro_yoy, sales_yoy))
    ]

    # 6. Cyclical Leading: Permits, Core CapEx, Sentiment, Mfg Hours (Monthly)
    series_cyclical = [
        {
            "date": m,
            "permit_yoy": rnum(permit_yoy_m.get(m), 2),
            "neworder_yoy": rnum(neworder_yoy_m.get(m), 2),
            "umcsent": rnum(umcsent_m.get(m), 1),
            "awhman": rnum(awhman_m.get(m), 1),
        }
        for m in months
        if any(m in mp for mp in (permit_yoy_m, neworder_yoy_m, umcsent_m, awhman_m))
    ]

    # 7. Market Yield Curve & NY Fed Probit (Monthly avg for clean 26-year span + latest daily anchored)
    series_yield_curve = [
        {
            "date": m,
            "t10y3m": rnum(t10y3m_m.get(m), 2),
            "t10y2y": rnum(t10y2y_m.get(m), 2),
            "t10yff": rnum(t10yff_m.get(m), 2),
            "probit": rnum(probit_m.get(m), 1),
            "probit_pk12": rnum(probit_peak12_m.get(m), 1),
        }
        for m in months
        if (m in t10y3m_m or m in t10y2y_m)
    ]

    # 8. Market Credit Spreads (Monthly avg across 2000-present; HY/IG/CCC populate 2023-2026)
    series_credit = [
        {
            "date": m,
            "hy_oas": rnum(hy_m.get(m), 2),
            "ig_oas": rnum(ig_m.get(m), 2),
            "ccc_oas": rnum(ccc_m.get(m), 2),
            "baa10y": rnum(baa10y_m.get(m), 2),
        }
        for m in months
        if (m in baa10y_m or m in hy_m)
    ]

    # 9. Financial Conditions & Stress (Weekly)
    nfci_map = dict(fred_raw["NFCI"])
    anfci_map = dict(fred_raw["ANFCI"])
    stlfsi_map = dict(fred_raw["STLFSI4"])
    fci_dates = sorted(set(nfci_map.keys()) | set(stlfsi_map.keys()))
    series_fci = [
        {
            "date": dw,
            "nfci": rnum(nfci_map.get(dw), 3),
            "anfci": rnum(anfci_map.get(dw), 3),
            "stlfsi": rnum(stlfsi_map.get(dw), 3),
        }
        for dw in fci_dates
    ]

    # 10. Equities, VIX & Oil Shock (Monthly)
    series_equities_vol = [
        {
            "date": m,
            "eq_dd": rnum(eq_dd_m.get(m), 2),
            "eq_yoy": rnum(eq_yoy_m.get(m), 2),
            "vix": rnum(vix_m.get(m), 2),
            "wti_yoy": rnum(wti_yoy_m.get(m), 1),
        }
        for m in months
        if (eq_dd_m.get(m) is not None or m in vix_m)
    ]

    # Summary KPIs object
    summary = {
        "sahm": {"date": d_sahm, "value": rnum(v_sahm, 2), "unrate": rnum(v_unrate, 1), "signal": classify_risk(sc_sahm)},
        "yield_curve": {
            "date": d_t10y3m,
            "t10y3m": rnum(v_t10y3m, 2),
            "t10y2y": rnum(v_t10y2y, 2),
            "t10yff": rnum(v_t10yff, 2),
            "probit_now": rnum(v_probit_now, 1),
            "probit_pk12": rnum(v_probit_pk12, 1),
            "signal": classify_risk(sc_yc10y3m),
        },
        "credit": {
            "date": d_hy,
            "hy_oas": rnum(v_hy, 2),
            "ig_oas": rnum(v_ig, 2),
            "ccc_oas": rnum(v_ccc, 2),
            "baa10y": rnum(v_baa, 2),
            "signal": classify_risk(sc_credit_broad),
        },
        "fci": {
            "date": d_nfci,
            "nfci": rnum(v_nfci, 2),
            "anfci": rnum(v_anfci, 2),
            "stlfsi": rnum(v_stlfsi, 2),
            "signal": classify_risk(weighted_average([(sc_nfci, 0.55), (sc_stlfsi, 0.45)])),
        },
        "activity": {
            "date": d_cfnai3,
            "cfnai3": rnum(v_cfnai3, 2),
            "oecd_cli": rnum(v_cli, 2),
            "umcsent": rnum(v_umcsent, 1),
            "recpro": rnum(v_recpro, 2),
            "signal": classify_risk(weighted_average([(sc_cfnai3, 0.5), (sc_cli, 0.5)])),
        },
        "equities": {
            "date": d_sp500,
            "sp500": rnum(v_sp500, 1),
            "sp_dd": rnum(v_sp_dd, 1),
            "sp_yoy": rnum(v_sp_yoy, 1),
            "vix": rnum(v_vix, 1),
            "vix_ma20": rnum(v_vix_ma20, 1),
            "signal": classify_risk(weighted_average([(sc_eq, 0.55), (sc_vix, 0.45)])),
        },
        "claims": {
            "date": d_ic4w,
            "icsa_k": rnum(v_icsa / 1000.0, 1) if v_icsa else None,
            "ic4w_k": rnum(v_ic4w / 1000.0, 1) if v_ic4w else None,
            "ic4w_yoy": rnum(v_ic4w_yoy, 1),
            "ccsa_m": rnum(v_ccsa / 1e6, 2) if v_ccsa else None,
            "signal": classify_risk(sc_claims),
        },
        "gdp_latest": {
            "date": latest_obs(fred_raw["GDPC1"])[0],
            "yoy": rnum(gdpc1_yoy.get(f"{latest_obs(fred_raw['GDPC1'])[0][:7]}-01"), 2)
            if latest_obs(fred_raw["GDPC1"])[0]
            else None,
        },
    }

    series_inventory = [
        {"id": sid, "name": info["name"], "pillar": info["pillar"], "freq": info["freq"], "latest": fred_raw[sid][-1][0]}
        for sid, info in FRED_META.items()
        if sid in fred_raw and fred_raw[sid]
    ]
    if oecd_cli:
        series_inventory.append({
            "id": "OECD_US_CLI",
            "name": "OECD US Composite Leading Indicator (AA)",
            "pillar": "Economic",
            "freq": "Monthly",
            "latest": oecd_cli[-1][0],
        })

    return {
        "meta": {
            "title": "US Recession Indicator Monitor",
            "generated_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "generated_at_hkt": now_hkt.strftime("%Y-%m-%d %H:%M HKT"),
            "start_date": START_DATE,
            "repo_owner": REPO_OWNER,
            "repo_name": REPO_NAME,
            "workflow_file": WORKFLOW_FILE,
            "dashboard_url": DASHBOARD_URL,
            "series_count": len(series_inventory),
            "transports": transports,
            "recession_count": len(recessions),
        },
        "composite": composite,
        "summary": summary,
        "scorecard": scorecard,
        "validation": validation_rows,
        "recessions": recessions,
        "series": {
            "composite": composite_rows,
            "labour": series_labour,
            "claims": series_claims,
            "activity": series_activity,
            "models_sloos": series_models_sloos,
            "nber4": series_nber4,
            "cyclical": series_cyclical,
            "yield_curve": series_yield_curve,
            "credit": series_credit,
            "fci": series_fci,
            "equities_vol": series_equities_vol,
        },
        "inventory": series_inventory,
    }


def render_weekly_email_html(dataset: Dict[str, Any]) -> str:
    """Build a crisp, Gmail-safe inline-CSS weekly HTML summary email."""
    m = dataset["meta"]
    c = dataset["composite"]
    sc = dataset["scorecard"]

    def badge_style(pill: str) -> str:
        styles = {
            "pill-alert": "background:#fee2e2;color:#b91c1c;border:1px solid #fca5a5;",
            "pill-warn": "background:#fef3c7;color:#b45309;border:1px solid #fcd34d;",
            "pill-cool": "background:#e0f2fe;color:#0369a1;border:1px solid #7dd3fc;",
            "pill-ok": "background:#d1fae5;color:#047857;border:1px solid #6ee7b7;",
            "pill-neutral": "background:#f1f5f9;color:#475569;border:1px solid #cbd5e1;",
        }
        return (
            "display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;"
            "font-weight:700;white-space:nowrap;" + styles.get(pill, styles["pill-neutral"])
        )

    def render_pillar_rows(pillar_name: str) -> str:
        rows_html = []
        sub = [r for r in sc if r["pillar"] == pillar_name]
        for idx, r in enumerate(sub):
            bg = "#ffffff" if idx % 2 == 0 else "#f8fafc"
            sig = r["signal"]
            score_txt = f"{r['score']:.0f}/100" if r.get("score") is not None else "—"
            rows_html.append(
                f'<tr style="background:{bg};">'
                f'<td style="padding:7px 10px;border-bottom:1px solid #e2e8f0;font-weight:600;color:#0f172a;">'
                f'{html_lib.escape(r["label"])}'
                f'<div style="font-size:10px;font-weight:400;color:#64748b;">{html_lib.escape(r["category"])} · {html_lib.escape(r["lead_time"])}</div></td>'
                f'<td style="padding:7px 6px;border-bottom:1px solid #e2e8f0;text-align:center;color:#64748b;white-space:nowrap;">{html_lib.escape(r.get("date") or "—")}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;font-weight:700;color:#0f172a;">'
                f'{html_lib.escape(r.get("display_val") or "—")}'
                f'<div style="font-size:10px;font-weight:400;color:#64748b;">{html_lib.escape(r.get("detail") or "")}</div></td>'
                f'<td style="padding:7px 6px;border-bottom:1px solid #e2e8f0;text-align:right;font-weight:700;color:#334155;">{score_txt}</td>'
                f'<td style="padding:7px 6px;border-bottom:1px solid #e2e8f0;text-align:center;"><span style="{badge_style(sig["pill"])}">{html_lib.escape(sig["label"])}</span></td>'
                f"</tr>"
            )
        return "".join(rows_html)

    return f"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="UTF-8"><title>Weekly US Recession Indicator Monitor</title></head>
<body style="margin:0;padding:0;background:#f1f5f9;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#0f172a;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#f1f5f9;padding:20px 10px;">
    <tr>
      <td align="center">
        <table role="presentation" width="760" cellspacing="0" cellpadding="0" style="max-width:760px;width:100%;background:#ffffff;border-radius:12px;border:1px solid #cbd5e1;overflow:hidden;">
          <tr>
            <td style="background:#0f172a;padding:22px 26px;color:#ffffff;">
              <div style="font-size:11px;letter-spacing:0.08em;text-transform:uppercase;color:#38bdf8;font-weight:700;">Weekly US Macro Cycle &amp; Market Stress Briefing</div>
              <h1 style="margin:6px 0 4px;font-size:22px;font-weight:700;color:#ffffff;">US Recession Indicator Monitor</h1>
              <div style="font-size:12px;color:#94a3b8;">Refreshed {html_lib.escape(m["generated_at_hkt"])} ({html_lib.escape(m["generated_at_utc"])})</div>
              <div style="margin-top:12px;">
                <a href="{html_lib.escape(m["dashboard_url"])}" style="display:inline-block;background:#0284c7;color:#ffffff;text-decoration:none;font-size:12px;font-weight:700;padding:8px 14px;border-radius:6px;">Open Live Interactive Dashboard &rarr;</a>
              </div>
            </td>
          </tr>

          <tr>
            <td style="padding:18px 26px 8px;">
              <table role="presentation" width="100%" cellspacing="8" cellpadding="0">
                <tr>
                  <td width="33%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;">
                    <div style="font-size:11px;color:#64748b;font-weight:700;text-transform:uppercase;">Composite Risk Score</div>
                    <div style="font-size:20px;font-weight:800;color:#0f172a;margin-top:3px;">{c["overall_score"]:.1f} / 100</div>
                    <div style="margin-top:4px;"><span style="{badge_style(c["overall_regime"]["pill"])}">{html_lib.escape(c["overall_regime"]["label"])}</span></div>
                  </td>
                  <td width="33%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;">
                    <div style="font-size:11px;color:#64748b;font-weight:700;text-transform:uppercase;">Economic Pillar (50%)</div>
                    <div style="font-size:20px;font-weight:800;color:#0f172a;margin-top:3px;">{c["econ_score"]:.1f} / 100</div>
                    <div style="font-size:11px;color:#475569;margin-top:3px;">{c["econ_red"]} Alert · {c["econ_amber"]} Caution · {c["econ_green"]} Clear</div>
                  </td>
                  <td width="33%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;">
                    <div style="font-size:11px;color:#64748b;font-weight:700;text-transform:uppercase;">Market Pillar (50%)</div>
                    <div style="font-size:20px;font-weight:800;color:#0f172a;margin-top:3px;">{c["market_score"]:.1f} / 100</div>
                    <div style="font-size:11px;color:#475569;margin-top:3px;">{c["market_red"]} Alert · {c["market_amber"]} Caution · {c["market_green"]} Clear</div>
                  </td>
                </tr>
              </table>
            </td>
          </tr>

          <tr>
            <td style="padding:10px 26px;">
              <h2 style="margin:0 0 10px;font-size:15px;color:#0f172a;border-bottom:2px solid #0284c7;padding-bottom:5px;">1. Economic-Based Recession Indicators (8 Core Signals)</h2>
              <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:12px;border:1px solid #e2e8f0;">
                <thead>
                  <tr style="background:#f1f5f9;color:#475569;text-transform:uppercase;font-size:10px;letter-spacing:0.04em;">
                    <th style="padding:8px 10px;text-align:left;border-bottom:1px solid #cbd5e1;">Indicator</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">As Of</th>
                    <th style="padding:8px 8px;text-align:right;border-bottom:1px solid #cbd5e1;">Latest Reading</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">Risk</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">Status</th>
                  </tr>
                </thead>
                <tbody>{render_pillar_rows("Economic")}</tbody>
              </table>
            </td>
          </tr>

          <tr>
            <td style="padding:12px 26px;">
              <h2 style="margin:0 0 10px;font-size:15px;color:#0f172a;border-bottom:2px solid #f59e0b;padding-bottom:5px;">2. Market-Based Recession Indicators (8 Core Signals)</h2>
              <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:12px;border:1px solid #e2e8f0;">
                <thead>
                  <tr style="background:#f1f5f9;color:#475569;text-transform:uppercase;font-size:10px;letter-spacing:0.04em;">
                    <th style="padding:8px 10px;text-align:left;border-bottom:1px solid #cbd5e1;">Indicator</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">As Of</th>
                    <th style="padding:8px 8px;text-align:right;border-bottom:1px solid #cbd5e1;">Latest Reading</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">Risk</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">Status</th>
                  </tr>
                </thead>
                <tbody>{render_pillar_rows("Market")}</tbody>
              </table>
            </td>
          </tr>

          <tr>
            <td style="padding:14px 26px 20px;background:#f8fafc;border-top:1px solid #e2e8f0;font-size:11px;color:#64748b;line-height:1.5;">
              <b>Methodology &amp; Sources:</b> Sourced live from Federal Reserve Economic Data (FRED: BLS, BEA, Census, Fed Board, Chicago Fed, St. Louis Fed, ICE BofA, Moody's, CBOE, S&amp;P) and OECD SDMX US Composite Leading Indicator. Composite Risk Score blends 50% Economic Pillar + 50% Market Pillar (0–100 scale, empirically validated against NBER recessions since 2000).<br>
              Open the attached self-contained offline dashboard (<code>us_recession_indicator_dashboard.html</code>) or click <a href="{html_lib.escape(m["dashboard_url"])}" style="color:#0284c7;">{html_lib.escape(m["dashboard_url"])}</a> (includes <b>Refresh Data</b> button for on-demand updates anytime).
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>
"""


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>US Recession Indicator Monitor — Economic &amp; Market Signals</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='7' fill='%230f172a'/%3E%3Cpath d='M5 22 L11 16 L16 19 L23 10 L27 13' fill='none' stroke='%2338bdf8' stroke-width='2.8' stroke-linecap='round' stroke-linejoin='round'/%3E%3Ccircle cx='23' cy='10' r='2.5' fill='%23f43f5e'/%3E%3C/svg%3E">
<meta name="description" content="Zero-dependency interactive US Recession Indicator Dashboard tracking high-explanatory-power economic and market-based recession indicators from live FRED and OECD feeds.">
<style>
  :root {
    --bg: #0b1019;
    --bg-elev: #121a28;
    --bg-card: #151f30;
    --bg-hover: #1b2840;
    --border: #25344d;
    --text: #e8eef7;
    --text-muted: #93a4bd;
    --text-dim: #6b7d97;
    --grid: rgba(147, 164, 189, 0.14);
    --axis: rgba(147, 164, 189, 0.38);
    --recession: rgba(239, 68, 68, 0.15);
    --recession-stroke: rgba(239, 68, 68, 0.28);
    --accent: #38bdf8;
    --blue: #3b82f6;
    --cyan: #22d3ee;
    --emerald: #10b981;
    --amber: #f59e0b;
    --rose: #f43f5e;
    --indigo: #818cf8;
    --orange: #fb923c;
    --slate: #94a3b8;
    --shadow: 0 8px 24px rgba(0, 0, 0, 0.28);
    --tooltip-bg: rgba(11, 16, 25, 0.96);
    --row-alt: rgba(255, 255, 255, 0.02);
  }
  [data-theme="light"] {
    --bg: #f4f6fa;
    --bg-elev: #ffffff;
    --bg-card: #ffffff;
    --bg-hover: #eef2f8;
    --border: #dce3ee;
    --text: #0f172a;
    --text-muted: #475569;
    --text-dim: #64748b;
    --grid: rgba(15, 23, 42, 0.08);
    --axis: rgba(15, 23, 42, 0.26);
    --recession: rgba(225, 29, 72, 0.11);
    --recession-stroke: rgba(225, 29, 72, 0.24);
    --accent: #0284c7;
    --blue: #2563eb;
    --cyan: #0891b2;
    --emerald: #059669;
    --amber: #d97706;
    --rose: #e11d48;
    --indigo: #4f46e5;
    --orange: #ea580c;
    --slate: #64748b;
    --shadow: 0 4px 16px rgba(15, 23, 42, 0.07);
    --tooltip-bg: rgba(255, 255, 255, 0.98);
    --row-alt: rgba(15, 23, 42, 0.025);
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, Helvetica, Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.45;
    font-variant-numeric: tabular-nums;
    min-height: 100vh;
  }
  .container {
    max-width: 1480px;
    margin: 0 auto;
    padding: 20px 22px 52px;
  }
  header {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    padding-bottom: 16px;
    margin-bottom: 16px;
    border-bottom: 1px solid var(--border);
  }
  .brand h1 {
    font-size: 1.48rem;
    font-weight: 700;
    letter-spacing: -0.02em;
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  .badge-live {
    font-size: 0.7rem;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    padding: 3px 8px;
    border-radius: 999px;
    background: rgba(16, 185, 129, 0.14);
    color: var(--emerald);
    border: 1px solid rgba(16, 185, 129, 0.35);
  }
  .subtitle {
    margin-top: 4px;
    font-size: 0.82rem;
    color: var(--text-muted);
  }
  .controls {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
  }
  .btn-group {
    display: inline-flex;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 2px;
  }
  .btn-group button {
    background: transparent;
    border: none;
    color: var(--text-muted);
    font-size: 0.78rem;
    font-weight: 600;
    padding: 6px 11px;
    border-radius: 6px;
    cursor: pointer;
    transition: background 0.15s, color 0.15s;
  }
  .btn-group button:hover { color: var(--text); background: var(--bg-hover); }
  .btn-group button.active { background: var(--accent); color: #fff; }
  .ctrl-btn {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    color: var(--text);
    font-size: 0.78rem;
    font-weight: 600;
    padding: 7px 12px;
    border-radius: 8px;
    cursor: pointer;
    transition: background 0.15s, border-color 0.15s;
  }
  .ctrl-btn:hover { background: var(--bg-hover); }
  .ctrl-btn.active {
    border-color: var(--amber);
    background: rgba(245, 158, 11, 0.14);
    color: var(--amber);
  }
  .ctrl-btn.primary {
    border-color: rgba(56, 189, 248, 0.55);
    background: rgba(56, 189, 248, 0.14);
    color: var(--accent);
  }
  .ctrl-btn.primary:hover { background: rgba(56, 189, 248, 0.24); }
  .spin { display: inline-block; animation: spin 0.9s linear infinite; }
  @keyframes spin { from { transform: rotate(0deg); } to { transform: rotate(360deg); } }

  .nav-tabs {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    margin-bottom: 18px;
  }
  .nav-tab {
    background: var(--bg-elev);
    border: 1px solid var(--border);
    color: var(--text-muted);
    font-size: 0.82rem;
    font-weight: 600;
    padding: 7px 14px;
    border-radius: 999px;
    cursor: pointer;
    transition: all 0.15s;
  }
  .nav-tab:hover { color: var(--text); border-color: var(--accent); }
  .nav-tab.active {
    background: rgba(56, 189, 248, 0.16);
    border-color: var(--accent);
    color: var(--accent);
  }

  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 12px;
    margin-bottom: 22px;
  }
  @media (max-width: 1120px) { .kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  @media (max-width: 600px) { .kpi-grid { grid-template-columns: 1fr; } }
  .kpi-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 14px 16px;
    box-shadow: var(--shadow);
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  .kpi-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .kpi-label {
    font-size: 0.72rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--text-muted);
  }
  .kpi-date { font-size: 0.71rem; color: var(--text-dim); }
  .kpi-value {
    font-size: 1.52rem;
    font-weight: 700;
    letter-spacing: -0.02em;
    margin-top: 2px;
  }
  .kpi-sub {
    font-size: 0.76rem;
    color: var(--text-muted);
    display: flex;
    flex-wrap: wrap;
    gap: 7px;
    align-items: center;
  }
  .meter-track {
    width: 100%;
    height: 5px;
    border-radius: 999px;
    background: var(--grid);
    overflow: hidden;
    margin-top: 4px;
  }
  .meter-fill { height: 100%; border-radius: 999px; transition: width 0.35s ease; }

  .pill {
    font-size: 0.7rem;
    font-weight: 700;
    padding: 2px 8px;
    border-radius: 999px;
    display: inline-flex;
    align-items: center;
    white-space: nowrap;
  }
  .pill-ok { background: rgba(16, 185, 129, 0.16); color: var(--emerald); }
  .pill-cool { background: rgba(56, 189, 248, 0.16); color: var(--accent); }
  .pill-warn { background: rgba(245, 158, 11, 0.18); color: var(--amber); }
  .pill-alert { background: rgba(244, 63, 94, 0.18); color: var(--rose); }
  .pill-neutral { background: rgba(148, 163, 184, 0.16); color: var(--text-muted); }
  .pill-econ { background: rgba(59, 130, 246, 0.16); color: var(--blue); }
  .pill-mkt { background: rgba(245, 158, 11, 0.16); color: var(--amber); }

  .section-block { margin-bottom: 26px; }
  .section-block.hidden { display: none; }
  .section-header {
    display: flex;
    flex-wrap: wrap;
    align-items: baseline;
    justify-content: space-between;
    gap: 10px;
    margin-bottom: 12px;
  }
  .section-title {
    font-size: 1.12rem;
    font-weight: 700;
    letter-spacing: -0.015em;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .section-dot {
    width: 9px;
    height: 9px;
    border-radius: 50%;
    background: var(--accent);
    display: inline-block;
  }
  .section-sub { font-size: 0.8rem; color: var(--text-muted); }

  .table-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px;
    box-shadow: var(--shadow);
    margin-bottom: 16px;
    overflow-x: auto;
  }
  .table-toolbar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    margin-bottom: 12px;
  }
  table.scorecard {
    width: 100%;
    border-collapse: collapse;
    font-size: 0.81rem;
    min-width: 860px;
  }
  table.scorecard th {
    text-align: right;
    font-size: 0.69rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--text-dim);
    padding: 8px 10px;
    border-bottom: 1px solid var(--border);
    white-space: nowrap;
  }
  table.scorecard th.left, table.scorecard td.left { text-align: left; }
  table.scorecard th.center, table.scorecard td.center { text-align: center; white-space: nowrap; }
  table.scorecard td {
    padding: 8px 10px;
    border-bottom: 1px solid var(--grid);
    text-align: right;
    vertical-align: middle;
  }
  table.scorecard tbody tr:nth-child(even) { background: var(--row-alt); }
  table.scorecard tbody tr:hover { background: var(--bg-hover); }
  .sc-name { font-weight: 600; color: var(--text); }
  .sc-cat { font-size: 0.7rem; color: var(--text-dim); display: block; }
  .score-bar-wrap {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    justify-content: flex-end;
    min-width: 96px;
  }
  .score-bar-bg {
    width: 56px;
    height: 6px;
    border-radius: 999px;
    background: var(--grid);
    overflow: hidden;
  }
  .score-bar-fg { height: 100%; border-radius: 999px; }

  .charts-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 16px;
  }
  @media (max-width: 980px) { .charts-grid { grid-template-columns: 1fr; } }

  .chart-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 15px 16px 12px;
    box-shadow: var(--shadow);
    display: flex;
    flex-direction: column;
  }
  .chart-card.wide { grid-column: span 2; }
  @media (max-width: 980px) { .chart-card.wide { grid-column: span 1; } }
  .chart-head {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    margin-bottom: 6px;
  }
  .chart-title { font-size: 0.96rem; font-weight: 700; letter-spacing: -0.01em; }
  .chart-meta { font-size: 0.74rem; color: var(--text-dim); }
  .chart-toggle {
    display: inline-flex;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    border-radius: 7px;
    padding: 2px;
  }
  .chart-toggle button {
    background: transparent;
    border: none;
    color: var(--text-muted);
    font-size: 0.71rem;
    font-weight: 600;
    padding: 3px 8px;
    border-radius: 5px;
    cursor: pointer;
  }
  .chart-toggle button.active { background: var(--accent); color: #fff; }
  .legend {
    display: flex;
    flex-wrap: wrap;
    gap: 11px;
    font-size: 0.74rem;
    color: var(--text-muted);
    margin-bottom: 8px;
  }
  .legend-item { display: inline-flex; align-items: center; gap: 5px; }
  .swatch { width: 11px; height: 3px; border-radius: 2px; display: inline-block; }
  .swatch.box { height: 9px; width: 9px; border-radius: 2px; }
  .swatch.dashed { background: transparent !important; border-top: 2px dashed; height: 0; }
  .chart-wrap { position: relative; width: 100%; height: 275px; }
  .chart-card.wide .chart-wrap { height: 320px; }
  .chart-card.tall .chart-wrap { height: 360px; }
  .chart-wrap svg { width: 100%; height: 100%; display: block; overflow: visible; }

  .tooltip {
    position: fixed;
    pointer-events: none;
    z-index: 999;
    background: var(--tooltip-bg);
    border: 1px solid var(--border);
    border-radius: 9px;
    padding: 9px 12px;
    font-size: 0.77rem;
    box-shadow: 0 10px 28px rgba(0, 0, 0, 0.35);
    min-width: 215px;
    display: none;
  }
  .tooltip-date {
    font-weight: 700;
    margin-bottom: 5px;
    padding-bottom: 4px;
    border-bottom: 1px solid var(--border);
    color: var(--text);
  }
  .tooltip-row {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 14px;
    padding: 1.5px 0;
  }
  .tooltip-label { display: inline-flex; align-items: center; gap: 6px; color: var(--text-muted); }
  .tooltip-dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; }
  .tooltip-val { font-weight: 600; color: var(--text); }

  footer {
    margin-top: 26px;
    padding-top: 16px;
    border-top: 1px solid var(--border);
    font-size: 0.77rem;
    color: var(--text-muted);
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .verify-bar {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 12px 14px;
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    gap: 10px;
    align-items: center;
    line-height: 1.5;
  }
  .series-tags { display: flex; flex-wrap: wrap; gap: 6px; }
  .series-tag {
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 0.7rem;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    padding: 2px 7px;
    border-radius: 5px;
    color: var(--text-muted);
  }

  .modal-backdrop {
    position: fixed;
    inset: 0;
    z-index: 1000;
    background: rgba(6, 10, 18, 0.72);
    backdrop-filter: blur(4px);
    display: none;
    align-items: center;
    justify-content: center;
    padding: 18px;
  }
  .modal-backdrop.open { display: flex; }
  .modal-panel {
    width: 100%;
    max-width: 560px;
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 14px;
    box-shadow: 0 24px 60px rgba(0, 0, 0, 0.45);
    overflow: hidden;
  }
  .modal-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 15px 18px;
    border-bottom: 1px solid var(--border);
    background: var(--bg-elev);
  }
  .modal-title { font-size: 1rem; font-weight: 700; display: flex; align-items: center; gap: 8px; }
  .modal-close {
    background: transparent;
    border: 1px solid var(--border);
    color: var(--text-muted);
    width: 28px;
    height: 28px;
    border-radius: 7px;
    cursor: pointer;
    font-size: 1rem;
    line-height: 1;
  }
  .modal-close:hover { color: var(--text); background: var(--bg-hover); }
  .modal-body {
    padding: 16px 18px 18px;
    display: flex;
    flex-direction: column;
    gap: 14px;
    max-height: 80vh;
    overflow-y: auto;
  }
  .refresh-box {
    background: var(--bg-elev);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 13px 14px;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .refresh-box-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    font-size: 0.84rem;
    font-weight: 700;
  }
  .refresh-desc { font-size: 0.77rem; color: var(--text-muted); line-height: 1.45; }
  .field-row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
  .text-input {
    flex: 1;
    min-width: 180px;
    background: var(--bg);
    border: 1px solid var(--border);
    color: var(--text);
    border-radius: 7px;
    padding: 7px 10px;
    font-size: 0.79rem;
    font-family: inherit;
  }
  .text-input:focus { outline: none; border-color: var(--accent); }
  .check-row {
    display: flex;
    align-items: center;
    gap: 7px;
    font-size: 0.78rem;
    color: var(--text-muted);
    cursor: pointer;
    user-select: none;
  }
  .status-log {
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 0.73rem;
    background: var(--bg);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 9px 11px;
    color: var(--text-muted);
    line-height: 1.5;
    display: none;
  }
  .status-log.visible { display: block; }
  .status-log a { color: var(--accent); text-decoration: none; }
  .status-log a:hover { text-decoration: underline; }
  .action-btn {
    background: var(--accent);
    color: #fff;
    border: none;
    border-radius: 8px;
    padding: 8px 14px;
    font-size: 0.8rem;
    font-weight: 600;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    gap: 6px;
    text-decoration: none;
    transition: opacity 0.15s;
  }
  .action-btn:hover { opacity: 0.9; }
  .action-btn:disabled { opacity: 0.5; cursor: not-allowed; }
  .action-btn.secondary {
    background: var(--bg-card);
    color: var(--text);
    border: 1px solid var(--border);
  }
  .action-btn.secondary:hover { background: var(--bg-hover); opacity: 1; }
  .pat-details summary {
    font-size: 0.76rem;
    font-weight: 600;
    color: var(--accent);
    cursor: pointer;
    user-select: none;
  }
  .pat-details[open] summary { margin-bottom: 8px; }
  .toast {
    position: fixed;
    right: 20px;
    bottom: 20px;
    z-index: 1100;
    background: var(--bg-card);
    border: 1px solid var(--emerald);
    color: var(--text);
    border-radius: 10px;
    padding: 10px 15px;
    font-size: 0.81rem;
    font-weight: 600;
    box-shadow: 0 12px 32px rgba(0, 0, 0, 0.35);
    display: none;
    max-width: 390px;
  }
  .toast.error { border-color: var(--rose); }
  .toast.show { display: block; }
</style>
</head>
<body>
<div class="container">
  <header>
    <div class="brand">
      <h1>US Recession Indicator Monitor <span class="badge-live">Live FRED + OECD</span></h1>
      <div class="subtitle" id="metaSubtitle">Loading recession indicators...</div>
    </div>
    <div class="controls">
      <div class="btn-group" id="rangeGroup" role="group" aria-label="Timeframe">
        <button data-range="1Y">1Y</button>
        <button data-range="3Y">3Y</button>
        <button data-range="5Y">5Y</button>
        <button data-range="10Y" class="active">10Y</button>
        <button data-range="MAX">MAX</button>
      </div>
      <button class="ctrl-btn" id="covidToggle" title="Exclude Mar–Sep 2020 COVID shock from Y-axis auto-scaling to inspect normal business-cycle fluctuations">
        Trim 2020 COVID: OFF
      </button>
      <button class="ctrl-btn" id="themeToggle" title="Toggle Light / Dark theme">
        Light Mode
      </button>
      <button class="ctrl-btn" id="csvExport" title="Download indicator scorecard & composite history as CSV">
        Export CSV
      </button>
      <button class="ctrl-btn primary" id="refreshOpenBtn" title="Trigger an on-demand data refresh">
        <span id="refreshBtnIcon">&#8635;</span> Refresh Data
      </button>
    </div>
  </header>

  <nav class="nav-tabs" id="navTabs">
    <button class="nav-tab active" data-view="all">Overview (All)</button>
    <button class="nav-tab" data-view="composite">Composite &amp; Scorecard</button>
    <button class="nav-tab" data-view="economic">Economic Indicators (8)</button>
    <button class="nav-tab" data-view="market">Market Indicators (8)</button>
  </nav>

  <section class="kpi-grid" id="kpiGrid"></section>

  <!-- SECTION 1: COMPOSITE RISK, SCORECARD & EMPIRICAL EXPLANATORY POWER -->
  <div class="section-block" data-section="composite">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--rose)"></span>Composite Recession Risk &amp; 16-Indicator Scorecard</div>
      <div class="section-sub">50% Economic Pillar + 50% Market Pillar · Shaded red bands denote NBER US recessions (2001, 2007–09, 2020)</div>
    </div>

    <section class="charts-grid" style="margin-bottom:16px;">
      <article class="chart-card wide">
        <div class="chart-head">
          <div>
            <div class="chart-title">US Composite Recession Risk Index — Overall vs. Economic &amp; Market Pillars (0–100)</div>
            <div class="chart-meta">Monthly historical backtest since 2000 · &ge;45 Elevated / Late-Cycle · &ge;65 High Recession Risk</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>Composite Risk (50/50)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>Economic Pillar (50%)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Market Pillar (50%)</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--amber)"></span>45 Caution</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--rose)"></span>65 Alert</span>
          <span class="legend-item"><span class="swatch box" style="background:var(--recession)"></span>NBER Recession</span>
        </div>
        <div class="chart-wrap" id="chart-composite"></div>
      </article>
    </section>

    <div class="table-card">
      <div class="table-toolbar">
        <div>
          <div class="chart-title">Unified Recession Indicator Scorecard (Economic &amp; Market Signals)</div>
          <div class="chart-meta">Each indicator mapped transparently to 0–100 recession stress · AUC measures empirical accuracy vs. NBER recessions (2000–present)</div>
        </div>
        <div class="chart-toggle" id="scorecardFilter">
          <button data-filter="All" class="active">All (16)</button>
          <button data-filter="Economic">Economic (8)</button>
          <button data-filter="Market">Market (8)</button>
        </div>
      </div>
      <table class="scorecard" id="scorecardTable"></table>
    </div>

    <section class="charts-grid">
      <article class="chart-card wide tall">
        <div class="chart-head">
          <div>
            <div class="chart-title">Historical Explanatory Power — Empirical ROC-AUC vs. NBER Recessions (2000–Present)</div>
            <div class="chart-meta">Compares 12-Month-Ahead Leading AUC (blue/amber) vs. Real-Time Coincident AUC (cyan) · 0.50 = random, 1.00 = perfect</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch box" style="background:var(--blue)"></span>12M-Ahead Leading AUC</span>
          <span class="legend-item"><span class="swatch box" style="background:var(--cyan)"></span>Coincident Detection AUC</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>0.80 Strong Explanatory Power</span>
        </div>
        <div class="chart-wrap" id="chart-auc"></div>
      </article>
    </section>
  </div>

  <!-- SECTION 2: ECONOMIC-BASED INDICATORS -->
  <div class="section-block" data-section="economic">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--blue)"></span>Economic-Based Recession Indicators — Labour, Production, Leading Indices &amp; Credit Supply</div>
      <div class="section-sub">Real-economy turning points sourced from BLS, BEA, Census, Chicago Fed, Federal Reserve SLOOS &amp; OECD</div>
    </div>

    <section class="charts-grid">
      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Labour Turning Points — Sahm Rule &amp; Temp Help Services</div>
            <div class="chart-meta">Sahm Rule (&ge;0.50 pp trigger) &amp; Temp Help YoY (leads broad payrolls by 3–9m)</div>
          </div>
          <div class="chart-toggle" id="labourModeToggle">
            <button data-mode="sahm" class="active">Sahm Rule</button>
            <button data-mode="temp">Temp Help YoY</button>
          </div>
        </div>
        <div class="legend" id="legend-labour"></div>
        <div class="chart-wrap" id="chart-labour"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">High-Frequency Labour Stress — Initial &amp; Continued Claims</div>
            <div class="chart-meta">Weekly IC4WSA YoY % surge (&ge;+15% warning) or weekly claim levels</div>
          </div>
          <div class="chart-toggle" id="claimsModeToggle">
            <button data-mode="yoy" class="active">4W MA YoY %</button>
            <button data-mode="level">Levels (k)</button>
          </div>
        </div>
        <div class="legend" id="legend-claims"></div>
        <div class="chart-wrap" id="chart-claims"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Broad Activity &amp; Leading Index — CFNAI (3M MA) &amp; OECD CLI</div>
            <div class="chart-meta">CFNAI 3M MA (&le;&minus;0.70 recession threshold) &amp; OECD US CLI (100 = long-run trend)</div>
          </div>
          <div class="chart-toggle" id="actModeToggle">
            <button data-mode="cfnai" class="active">CFNAI (3M MA)</button>
            <button data-mode="cli">OECD US CLI</button>
          </div>
        </div>
        <div class="legend" id="legend-activity"></div>
        <div class="chart-wrap" id="chart-activity"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Regime Model &amp; Credit Supply — Chauvet–Piger Prob &amp; Fed SLOOS</div>
            <div class="chart-meta">Markov-switching recession probability (%) &amp; bank C&amp;I tightening standards (%)</div>
          </div>
          <div class="chart-toggle" id="modelModeToggle">
            <button data-mode="sloos" class="active">Fed SLOOS (%)</button>
            <button data-mode="recpro">Chauvet–Piger (%)</button>
          </div>
        </div>
        <div class="legend" id="legend-models"></div>
        <div class="chart-wrap" id="chart-models"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">NBER "Big Four" Coincident Indicators (YoY %)</div>
            <div class="chart-meta">Real Income ex-Transfers, Nonfarm Payrolls, Industrial Production &amp; Real Sales</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--emerald)"></span>Real Income ex-Trans</span>
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>Nonfarm Payrolls</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Industrial Prod</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>Real Mfg/Trade Sales</span>
        </div>
        <div class="chart-wrap" id="chart-nber4"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Cyclical Demand — Housing Permits, Core CapEx &amp; Sentiment</div>
            <div class="chart-meta">Classic LEI leading components (PERMIT, NEWORDER, UMCSENT, AWHMAN)</div>
          </div>
          <div class="chart-toggle" id="cycModeToggle">
            <button data-mode="yoy" class="active">Permits &amp; CapEx</button>
            <button data-mode="sent">UMich Sentiment</button>
            <button data-mode="hours">Mfg Hours</button>
          </div>
        </div>
        <div class="legend" id="legend-cyclical"></div>
        <div class="chart-wrap" id="chart-cyclical"></div>
      </article>
    </section>
  </div>

  <!-- SECTION 3: MARKET-BASED INDICATORS -->
  <div class="section-block" data-section="market">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--amber)"></span>Market-Based Recession Indicators — Yield Curve, Credit Spreads, Financial Stress &amp; Equities</div>
      <div class="section-sub">Forward-looking asset-price signals capturing monetary tightening, credit repricing, and systemic risk appetite</div>
    </div>

    <section class="charts-grid">
      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Treasury Yield Curve &amp; NY Fed 12M Recession Probit</div>
            <div class="chart-meta">10Y–3M, 10Y–2Y, 10Y–Fed Funds spreads (%) or Estrella–Mishkin 12M prob (%)</div>
          </div>
          <div class="chart-toggle" id="ycModeToggle">
            <button data-mode="spreads" class="active">Yield Spreads</button>
            <button data-mode="probit">NY Fed Probit %</button>
          </div>
        </div>
        <div class="legend" id="legend-yc"></div>
        <div class="chart-wrap" id="chart-yc"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Corporate Credit Spreads — HY OAS, IG OAS, Baa–10Y &amp; CCC Distress</div>
            <div class="chart-meta">Moody's Baa–10Y (full 2000–2026) + ICE BofA HY / IG / CCC OAS (%)</div>
          </div>
          <div class="chart-toggle" id="credModeToggle">
            <button data-mode="broad" class="active">HY / Baa / IG</button>
            <button data-mode="ccc">CCC Distress</button>
          </div>
        </div>
        <div class="legend" id="legend-credit"></div>
        <div class="chart-wrap" id="chart-credit"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Systemic Financial Conditions &amp; Stress — NFCI &amp; STLFSI4</div>
            <div class="chart-meta">Weekly Chicago Fed NFCI (105 vars) &amp; St. Louis Fed FSI (18 vars) · &gt;0 = tighter/stressed</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>St. Louis Fed Stress (STLFSI4)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>Chicago Fed NFCI</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--cyan)"></span>Adjusted NFCI</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--amber)"></span>0.0 Stress Threshold</span>
        </div>
        <div class="chart-wrap" id="chart-fci"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Equities, Implied Volatility &amp; Oil Shock — S&amp;P 500, VIX &amp; WTI</div>
            <div class="chart-meta">52W drawdown from cycle high, CBOE VIX regime, or WTI Crude Oil YoY % shock</div>
          </div>
          <div class="chart-toggle" id="eqModeToggle">
            <button data-mode="dd" class="active">Equity Drawdown</button>
            <button data-mode="vix">VIX Volatility</button>
            <button data-mode="oil">WTI Oil YoY</button>
          </div>
        </div>
        <div class="legend" id="legend-eq"></div>
        <div class="chart-wrap" id="chart-eq"></div>
      </article>
    </section>
  </div>

  <footer>
    <div class="verify-bar" id="verifyBar"></div>
    <div class="series-tags" id="seriesTags"></div>
  </footer>
</div>

<div class="tooltip" id="tooltip"></div>
<div class="toast" id="toast"></div>

<div class="modal-backdrop" id="refreshModal" role="dialog" aria-modal="true" aria-labelledby="refreshModalTitle">
  <div class="modal-panel">
    <div class="modal-head">
      <div class="modal-title" id="refreshModalTitle">&#8635; Manual On-Demand Data Refresh</div>
      <button class="modal-close" id="refreshCloseBtn" aria-label="Close">&times;</button>
    </div>
    <div class="modal-body">
      <div class="refresh-box" id="localServerBox" style="display:none;border-color:var(--emerald);">
        <div class="refresh-box-head">
          <span>Local Live Pipeline Detected</span>
          <span class="pill pill-ok">Ready</span>
        </div>
        <div class="refresh-desc">Connected to local <code>update_dashboard.py --serve</code>. Click below to fetch all live FRED + OECD recession series immediately and hot-reload charts in place.</div>
        <div class="field-row">
          <button class="action-btn" id="localRefreshBtn">&#8635; Run Local Live Refresh Now</button>
        </div>
      </div>

      <div class="refresh-box">
        <div class="refresh-box-head">
          <span>Trigger Cloud Refresh (GitHub Actions)</span>
          <span class="pill pill-neutral" id="ghRunBadge">Checking...</span>
        </div>
        <div class="refresh-desc">
          Dispatches GitHub Actions to fetch all 38 live FRED &amp; OECD indicators, recompute the Composite Risk Index, update GitHub Pages, and hot-reload the fresh dataset straight into this view (~25–45s).
        </div>
        <div class="field-row">
          <input type="text" class="text-input" id="refreshReason" placeholder="Optional note (e.g. Post-NFP / FOMC / Claims release)">
        </div>
        <label class="check-row">
          <input type="checkbox" id="refreshSendEmail">
          <span>Also email the refreshed weekly briefing after update</span>
        </label>
        <details class="pat-details" id="patDetails">
          <summary id="patSummary">Configure GitHub Access Token (one-time browser setup)</summary>
          <div class="refresh-desc" style="margin-bottom:8px;">
            Create a fine-grained token at <a href="https://github.com/settings/personal-access-tokens/new" target="_blank" rel="noopener" style="color:var(--accent)">github.com/settings/personal-access-tokens/new</a> scoped only to <code>us-recession-indicator-dashboard</code> with <b>Actions: Read and write</b>. Stored only in your browser's <code>localStorage</code>.
          </div>
          <div class="field-row">
            <input type="password" class="text-input" id="ghPatInput" placeholder="github_pat_..." autocomplete="off">
            <button class="action-btn secondary" id="savePatBtn" type="button">Save Token</button>
            <button class="action-btn secondary" id="clearPatBtn" type="button">Clear</button>
          </div>
        </details>
        <div class="field-row">
          <button class="action-btn" id="triggerGhBtn">&#9889; Trigger Live Refresh Now</button>
          <a class="action-btn secondary" id="openGhActionsLink" href="#" target="_blank" rel="noopener">Open GitHub Actions &#8599;</a>
        </div>
        <div class="status-log" id="refreshStatusLog"></div>
      </div>

      <div class="refresh-box">
        <div class="refresh-box-head">
          <span>Pull Latest Published Data (No Token Required)</span>
          <span class="pill pill-cool" id="currentDataStamp">—</span>
        </div>
        <div class="refresh-desc">
          Opened an emailed or saved offline copy, or already triggered GitHub Actions? Fetch the latest committed <code>recession_data.json</code> from GitHub and update all KPIs &amp; charts in place.
        </div>
        <div class="field-row">
          <button class="action-btn secondary" id="pullLatestBtn">&#8635; Pull Latest Published Data</button>
        </div>
      </div>
    </div>
  </div>
</div>

<script>
let DATA = __RECESSION_DATA_JSON__;

const state = {
  range: "10Y",
  trimCovid: false,
  theme: localStorage.getItem("us-recession-theme") || "dark",
  view: "all",
  scorecardFilter: "All",
  labourMode: "sahm",
  claimsMode: "yoy",
  actMode: "cfnai",
  modelMode: "sloos",
  cycMode: "yoy",
  ycMode: "spreads",
  credMode: "broad",
  eqMode: "dd",
};

const COVID_START = "2020-03-01";
const COVID_END = "2020-10-31";

function applyTheme() {
  document.documentElement.setAttribute("data-theme", state.theme);
  document.getElementById("themeToggle").textContent =
    state.theme === "dark" ? "Light Mode" : "Dark Mode";
  localStorage.setItem("us-recession-theme", state.theme);
}

function cssVar(name) {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}

function fmtSigned(v, dec = 2, suffix = "") {
  if (v === null || v === undefined || Number.isNaN(v)) return "—";
  const sign = v > 0 ? "+" : "";
  return `${sign}${Number(v).toLocaleString("en-US", {
    minimumFractionDigits: dec,
    maximumFractionDigits: dec,
  })}${suffix}`;
}

function fmtNum(v, dec = 2, suffix = "") {
  if (v === null || v === undefined || Number.isNaN(v)) return "—";
  return `${Number(v).toLocaleString("en-US", {
    minimumFractionDigits: dec,
    maximumFractionDigits: dec,
  })}${suffix}`;
}

function fmtDateShort(iso) {
  if (!iso) return "—";
  const [y, m, d] = iso.split("-");
  const months = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
  return d === "01" ? `${months[Number(m)-1]} ${y}` : `${months[Number(m)-1]} ${Number(d)}, ${y}`;
}

function parseDateMs(iso) { return Date.parse(iso + "T00:00:00Z"); }
function isCovidDate(iso) { return iso >= COVID_START && iso <= COVID_END; }

function scoreColor(score) {
  if (score === null || score === undefined) return cssVar("--slate");
  if (score >= 75) return cssVar("--rose");
  if (score >= 50) return cssVar("--amber");
  if (score >= 25) return cssVar("--accent");
  return cssVar("--emerald");
}

function pillHtml(sig) {
  if (!sig) return `<span class="pill pill-neutral">N/A</span>`;
  return `<span class="pill ${sig.pill || 'pill-neutral'}">${sig.label || 'N/A'}</span>`;
}

function getCutoffMs(rows) {
  if (!rows.length || state.range === "MAX") return -Infinity;
  const maxDate = rows[rows.length - 1].date;
  const d = new Date(maxDate + "T00:00:00Z");
  const years = { "1Y": 1, "3Y": 3, "5Y": 5, "10Y": 10 }[state.range] || 10;
  d.setUTCFullYear(d.getUTCFullYear() - years);
  return d.getTime();
}

function filterRows(rows) {
  const cutoff = getCutoffMs(rows);
  return rows.filter(r => parseDateMs(r.date) >= cutoff);
}

function renderHeaderAndKpis() {
  const m = DATA.meta;
  const c = DATA.composite;
  const s = DATA.summary;

  document.getElementById("metaSubtitle").textContent =
    `Updated ${m.generated_at_hkt} (${m.generated_at_utc.replace("T", " ").replace("Z", " UTC")}) · ${m.series_count} Live Series · Market Snapshot: ${fmtDateShort(s.yield_curve.date)} · Sahm/Labour: ${fmtDateShort(s.sahm.date)}`;

  const cards = [
    {
      label: "Composite Recession Risk",
      date: "50% Econ · 50% Mkt",
      value: `${fmtNum(c.overall_score, 1)} / 100`,
      sub: `${pillHtml(c.overall_regime)} <span>${c.total_alert} Alert · ${c.total_caution} Caution · ${c.total_clear} Clear</span>`,
      score: c.overall_score,
    },
    {
      label: "Economic Pillar Score",
      date: "8 Real-Economy Signals",
      value: `${fmtNum(c.econ_score, 1)} / 100`,
      sub: `${pillHtml(c.econ_regime)} <span>${c.econ_red} Alert · ${c.econ_amber} Caution · ${c.econ_green} Clear</span>`,
      score: c.econ_score,
    },
    {
      label: "Market Pillar Score",
      date: "8 Market Signals",
      value: `${fmtNum(c.market_score, 1)} / 100`,
      sub: `${pillHtml(c.market_regime)} <span>${c.market_red} Alert · ${c.market_amber} Caution · ${c.market_green} Clear</span>`,
      score: c.market_score,
    },
    {
      label: "Sahm Rule & Unemployment",
      date: fmtDateShort(s.sahm.date),
      value: `${fmtSigned(s.sahm.value, 2)} pp`,
      sub: `<span>U-3: <b>${fmtNum(s.sahm.unrate, 1)}%</b> · Claims 4W: <b>${fmtNum(s.claims.ic4w_k, 1)}k</b></span> ${pillHtml(s.sahm.signal)}`,
    },
    {
      label: "10Y–3M Curve & NY Fed Probit",
      date: fmtDateShort(s.yield_curve.date),
      value: `${fmtSigned(s.yield_curve.t10y3m, 2)}%`,
      sub: `<span>12M Probit: <b>${fmtNum(s.yield_curve.probit_now, 1)}%</b> · 10Y–2Y: <b>${fmtSigned(s.yield_curve.t10y2y, 2)}%</b></span> ${pillHtml(s.yield_curve.signal)}`,
    },
    {
      label: "Corporate Credit Spreads",
      date: fmtDateShort(s.credit.date),
      value: `${fmtNum(s.credit.hy_oas, 2)}% HY`,
      sub: `<span>CCC: <b>${fmtNum(s.credit.ccc_oas, 2)}%</b> · Baa–10Y: <b>${fmtNum(s.credit.baa10y, 2)}%</b></span> ${pillHtml(s.credit.signal)}`,
    },
    {
      label: "Financial Conditions & Stress",
      date: fmtDateShort(s.fci.date),
      value: `NFCI ${fmtSigned(s.fci.nfci, 2)}`,
      sub: `<span>STLFSI4: <b>${fmtSigned(s.fci.stlfsi, 2)}</b> · ANFCI: <b>${fmtSigned(s.fci.anfci, 2)}</b></span> ${pillHtml(s.fci.signal)}`,
    },
    {
      label: "Activity, Equities & Vol",
      date: fmtDateShort(s.equities.date),
      value: `VIX ${fmtNum(s.equities.vix, 1)}`,
      sub: `<span>SPX DD: <b>${fmtSigned(s.equities.sp_dd, 1)}%</b> · CFNAI: <b>${fmtSigned(s.activity.cfnai3, 2)}</b> · CLI: <b>${fmtNum(s.activity.oecd_cli, 1)}</b></span>`,
    },
  ];

  document.getElementById("kpiGrid").innerHTML = cards.map(card => `
    <div class="kpi-card">
      <div class="kpi-top">
        <span class="kpi-label">${card.label}</span>
        <span class="kpi-date">${card.date}</span>
      </div>
      <div class="kpi-value">${card.value}</div>
      <div class="kpi-sub">${card.sub}</div>
      ${card.score !== undefined ? `<div class="meter-track"><div class="meter-fill" style="width:${Math.min(100, Math.max(2, card.score))}%;background:${scoreColor(card.score)}"></div></div>` : ""}
    </div>
  `).join("");
}

function renderScorecard() {
  const rows = DATA.scorecard.filter(r =>
    state.scorecardFilter === "All" ? true : r.pillar === state.scorecardFilter
  );

  const tbody = rows.map(r => {
    const pClass = r.pillar === "Economic" ? "pill-econ" : "pill-mkt";
    const sc = r.score ?? 0;
    const col = scoreColor(sc);
    return `
      <tr>
        <td class="center"><span class="pill ${pClass}">${r.pillar}</span></td>
        <td class="left">
          <span class="sc-name">${r.label}</span>
          <span class="sc-cat">${r.category} · <code>${r.series_id}</code> · Weight ${r.weight_pct}%</span>
        </td>
        <td class="center">${fmtDateShort(r.date)}</td>
        <td>
          <b>${r.display_val}</b>
          <span class="sc-cat">${r.detail || ""}</span>
        </td>
        <td class="center" style="color:var(--text-muted);font-size:0.74rem">${r.threshold}</td>
        <td class="center" style="color:var(--text-muted);font-size:0.74rem">${r.lead_time}</td>
        <td><b>${r.auc !== null && r.auc !== undefined ? fmtNum(r.auc, 2) : "—"}</b></td>
        <td>
          <div class="score-bar-wrap">
            <div class="score-bar-bg"><div class="score-bar-fg" style="width:${sc}%;background:${col}"></div></div>
            <b style="color:${col}">${fmtNum(r.score, 0)}</b>
          </div>
        </td>
        <td class="center">${pillHtml(r.signal)}</td>
      </tr>
    `;
  }).join("");

  document.getElementById("scorecardTable").innerHTML = `
    <thead>
      <tr>
        <th class="center">Pillar</th>
        <th class="left">Recession Indicator</th>
        <th class="center">As Of</th>
        <th>Latest Reading &amp; Context</th>
        <th class="center">Trigger / Threshold</th>
        <th class="center">Lead Time</th>
        <th>Hist. AUC</th>
        <th>Stress (0–100)</th>
        <th class="center">Status</th>
      </tr>
    </thead>
    <tbody>${tbody}</tbody>
  `;
}

function niceTicks(minVal, maxVal, count = 5) {
  if (!Number.isFinite(minVal) || !Number.isFinite(maxVal)) return [0, 1];
  if (minVal === maxVal) { minVal -= 1; maxVal += 1; }
  const span = maxVal - minVal;
  const rawStep = span / Math.max(1, count - 1);
  const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const norm = rawStep / mag;
  const step = (norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 2.5 ? 2.5 : norm <= 5 ? 5 : 10) * mag;
  const lo = Math.floor(minVal / step) * step;
  const hi = Math.ceil(maxVal / step) * step;
  const ticks = [];
  for (let v = lo; v <= hi + step * 0.25; v += step) {
    ticks.push(Math.abs(v) < 1e-10 ? 0 : Number(v.toFixed(6)));
  }
  return ticks;
}

function computeDomain(rows, keys, opts = {}) {
  if (opts.fixedMin !== undefined && opts.fixedMax !== undefined) {
    return {
      min: opts.fixedMin,
      max: opts.fixedMax,
      ticks: opts.fixedTicks || niceTicks(opts.fixedMin, opts.fixedMax, opts.tickCount || 5),
    };
  }
  const vals = [];
  for (const r of rows) {
    if (state.trimCovid && opts.trimCovid !== false && isCovidDate(r.date)) continue;
    for (const k of keys) {
      const v = r[k];
      if (v !== null && v !== undefined && Number.isFinite(v)) vals.push(v);
    }
  }
  if (!vals.length) {
    for (const r of rows) {
      for (const k of keys) {
        const v = r[k];
        if (v !== null && v !== undefined && Number.isFinite(v)) vals.push(v);
      }
    }
  }
  if (!vals.length) return { min: 0, max: 1, ticks: [0, 0.5, 1] };
  let lo = Math.min(...vals);
  let hi = Math.max(...vals);
  if (opts.includeZero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
  if (opts.minFloor !== undefined) lo = Math.min(lo, opts.minFloor);
  if (opts.maxCeil !== undefined) hi = Math.max(hi, opts.maxCeil);
  const pad = (hi - lo) * 0.09 || 0.5;
  if (!opts.exactFloor) lo -= pad;
  hi += pad;
  const ticks = niceTicks(lo, hi, opts.tickCount || 5);
  return { min: ticks[0], max: ticks[ticks.length - 1], ticks };
}

const tooltipEl = document.getElementById("tooltip");
function showTooltip(evt, title, items) {
  tooltipEl.innerHTML = `
    <div class="tooltip-date">${title}</div>
    ${items.map(it => `
      <div class="tooltip-row">
        <span class="tooltip-label"><span class="tooltip-dot" style="background:${it.color}"></span>${it.label}</span>
        <span class="tooltip-val">${it.text}</span>
      </div>
    `).join("")}
  `;
  tooltipEl.style.display = "block";
  const pad = 14;
  const tw = tooltipEl.offsetWidth;
  const th = tooltipEl.offsetHeight;
  let left = evt.clientX + pad;
  let top = evt.clientY - th / 2;
  if (left + tw > window.innerWidth - 10) left = evt.clientX - tw - pad;
  if (top < 10) top = 10;
  if (top + th > window.innerHeight - 10) top = window.innerHeight - th - 10;
  tooltipEl.style.left = `${left}px`;
  tooltipEl.style.top = `${top}px`;
}
function hideTooltip() { tooltipEl.style.display = "none"; }

function drawChart(containerId, config) {
  const el = document.getElementById(containerId);
  if (!el) return;
  const rows = filterRows(config.rows);
  if (rows.length < 2) {
    el.innerHTML = `<div style="padding:24px;color:var(--text-dim)">No observations in selected timeframe</div>`;
    return;
  }

  const width = Math.max(280, el.clientWidth || 560);
  const height = el.clientHeight || 275;
  const pad = { top: 14, right: 16, bottom: 26, left: 50 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;

  const times = rows.map(r => parseDateMs(r.date));
  const tMin = times[0];
  const tMax = times[times.length - 1];
  const xScale = t => pad.left + ((t - tMin) / Math.max(1, tMax - tMin)) * plotW;

  const dom = computeDomain(rows, config.leftKeys, config.leftOpts || {});
  const yLeft = v => {
    const clamped = Math.max(dom.min, Math.min(dom.max, v));
    return pad.top + (1 - (clamped - dom.min) / Math.max(1e-9, dom.max - dom.min)) * plotH;
  };

  const clipId = `clip-${containerId}`;
  const gridColor = cssVar("--grid");
  const axisColor = cssVar("--axis");
  const textDim = cssVar("--text-dim");
  const recFill = cssVar("--recession");

  const parts = [`<svg viewBox="0 0 ${width} ${height}" xmlns="http://www.w3.org/2000/svg">`];
  parts.push(`<defs><clipPath id="${clipId}"><rect x="${pad.left}" y="${pad.top}" width="${plotW}" height="${plotH}"/></clipPath></defs>`);

  // NBER Recession shading
  if (config.recessions !== false) {
    parts.push(`<g clip-path="url(#${clipId})">`);
    for (const rec of DATA.recessions) {
      const rs = parseDateMs(rec.start), re = parseDateMs(rec.end);
      if (re < tMin || rs > tMax) continue;
      const x1 = Math.max(pad.left, xScale(rs));
      const x2 = Math.min(pad.left + plotW, xScale(re));
      if (x2 > x1) {
        parts.push(`<rect x="${x1.toFixed(1)}" y="${pad.top}" width="${(x2 - x1).toFixed(1)}" height="${plotH}" fill="${recFill}"/>`);
      }
    }
    parts.push(`</g>`);
  }

  // Horizontal grid & Y ticks
  for (const tv of dom.ticks) {
    const y = yLeft(tv);
    parts.push(`<line x1="${pad.left}" y1="${y.toFixed(1)}" x2="${pad.left + plotW}" y2="${y.toFixed(1)}" stroke="${gridColor}" stroke-width="1"/>`);
    const lbl = config.leftTickFmt ? config.leftTickFmt(tv) : `${fmtNum(tv, 1)}`;
    parts.push(`<text x="${pad.left - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" font-size="10.5" fill="${textDim}">${lbl}</text>`);
  }

  // X ticks
  const tickCount = Math.min(8, Math.max(3, Math.floor(plotW / 100)));
  for (let i = 0; i < tickCount; i++) {
    const idx = Math.round((i / Math.max(1, tickCount - 1)) * (rows.length - 1));
    const x = xScale(times[idx]);
    const iso = rows[idx].date;
    const lbl = state.range === "1Y" ? fmtDateShort(iso) : iso.slice(0, 7);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${pad.top + plotH}" x2="${x.toFixed(1)}" y2="${pad.top + plotH + 4}" stroke="${axisColor}" stroke-width="1"/>`);
    parts.push(`<text x="${x.toFixed(1)}" y="${height - 6}" text-anchor="middle" font-size="10.5" fill="${textDim}">${lbl}</text>`);
  }

  parts.push(`<g clip-path="url(#${clipId})">`);

  // Optional area fill under a primary line
  if (config.areaLine) {
    const al = config.areaLine;
    const yBase = yLeft(al.base ?? 0);
    let dArea = "";
    let segPts = [];
    const flushArea = () => {
      if (segPts.length >= 2) {
        const first = segPts[0], last = segPts[segPts.length - 1];
        dArea += `M${first[0].toFixed(1)},${yBase.toFixed(1)}` +
          segPts.map(p => `L${p[0].toFixed(1)},${p[1].toFixed(1)}`).join("") +
          `L${last[0].toFixed(1)},${yBase.toFixed(1)}Z`;
      }
      segPts = [];
    };
    for (let i = 0; i < rows.length; i++) {
      const v = rows[i][al.key];
      if (v === null || v === undefined || !Number.isFinite(v)) { flushArea(); continue; }
      segPts.push([xScale(times[i]), yLeft(v)]);
    }
    flushArea();
    if (dArea) parts.push(`<path d="${dArea}" fill="${al.color}" opacity="${al.opacity || 0.14}"/>`);
  }

  // Reference lines
  for (const ref of (config.refLines || [])) {
    const y = yLeft(ref.value);
    parts.push(`<line x1="${pad.left}" y1="${y.toFixed(1)}" x2="${pad.left + plotW}" y2="${y.toFixed(1)}" stroke="${ref.color}" stroke-width="${ref.width || 1.2}" ${ref.dash ? `stroke-dasharray="${ref.dash}"` : ""}/>`);
  }

  // Lines
  for (const line of (config.lines || [])) {
    let dPath = "";
    let segStarted = false;
    for (let i = 0; i < rows.length; i++) {
      const v = rows[i][line.key];
      if (v === null || v === undefined || !Number.isFinite(v)) {
        if (!line.connectNulls) segStarted = false;
        continue;
      }
      const x = xScale(times[i]);
      const y = yLeft(v);
      dPath += `${segStarted ? "L" : "M"}${x.toFixed(1)},${y.toFixed(1)}`;
      segStarted = true;
    }
    if (dPath) {
      parts.push(`<path d="${dPath}" fill="none" stroke="${line.color}" stroke-width="${line.width || 2.1}" ${line.dash ? `stroke-dasharray="${line.dash}"` : ""} stroke-linejoin="round" stroke-linecap="round"/>`);
    }
  }

  parts.push(`<line class="xhair" x1="0" y1="${pad.top}" x2="0" y2="${pad.top + plotH}" stroke="${axisColor}" stroke-width="1" stroke-dasharray="3,3" style="display:none"/>`);
  parts.push(`</g>`);
  parts.push(`<rect class="overlay" x="${pad.left}" y="${pad.top}" width="${plotW}" height="${plotH}" fill="transparent" style="cursor:crosshair"/>`);
  parts.push(`</svg>`);

  el.innerHTML = parts.join("");
  const svg = el.querySelector("svg");
  const overlay = svg.querySelector(".overlay");
  const xhair = svg.querySelector(".xhair");

  overlay.addEventListener("mousemove", evt => {
    const rect = svg.getBoundingClientRect();
    const mx = ((evt.clientX - rect.left) / rect.width) * width;
    const ratio = Math.max(0, Math.min(1, (mx - pad.left) / plotW));
    const targetTime = tMin + ratio * (tMax - tMin);
    let lo = 0, hi = times.length - 1;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (times[mid] < targetTime) lo = mid + 1;
      else hi = mid;
    }
    let idx = lo;
    if (idx > 0 && Math.abs(times[idx - 1] - targetTime) < Math.abs(times[idx] - targetTime)) idx--;
    const r = rows[idx];
    const cx = xScale(times[idx]);
    xhair.setAttribute("x1", cx.toFixed(1));
    xhair.setAttribute("x2", cx.toFixed(1));
    xhair.style.display = "block";
    showTooltip(evt, fmtDateShort(r.date), config.tooltip(r));
  });
  overlay.addEventListener("mouseleave", () => {
    xhair.style.display = "none";
    hideTooltip();
  });
}

function drawAucChart(containerId) {
  const el = document.getElementById(containerId);
  if (!el) return;
  const items = DATA.validation || [];
  if (!items.length) return;

  const width = Math.max(420, el.clientWidth || 920);
  const height = el.clientHeight || 360;
  const pad = { top: 14, right: 34, bottom: 26, left: 205 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;

  const xScale = v => pad.left + ((Math.max(0.4, Math.min(1.0, v)) - 0.4) / 0.6) * plotW;
  const gridColor = cssVar("--grid");
  const textDim = cssVar("--text-dim");
  const textColor = cssVar("--text");
  const cBlue = cssVar("--blue");
  const cCyan = cssVar("--cyan");
  const cEmerald = cssVar("--emerald");
  const cAmber = cssVar("--amber");

  const parts = [`<svg viewBox="0 0 ${width} ${height}" xmlns="http://www.w3.org/2000/svg">`];
  for (const tv of [0.5, 0.6, 0.7, 0.8, 0.9, 1.0]) {
    const x = xScale(tv);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${pad.top}" x2="${x.toFixed(1)}" y2="${pad.top + plotH}" stroke="${tv === 0.8 ? cEmerald : gridColor}" stroke-width="${tv === 0.8 ? 1.3 : 1}" ${tv === 0.8 ? 'stroke-dasharray="4,3"' : ""}/>`);
    parts.push(`<text x="${x.toFixed(1)}" y="${height - 6}" text-anchor="middle" font-size="10.5" fill="${textDim}">${tv.toFixed(1)}</text>`);
  }

  const rowH = plotH / items.length;
  const barH = Math.max(4, Math.min(8, rowH * 0.34));
  items.forEach((it, idx) => {
    const cy = pad.top + rowH * (idx + 0.5);
    const lVal = it.auc_lead12 ?? 0.5;
    const cVal = it.auc_coincident ?? 0.5;
    const x0 = xScale(0.4);
    const wLead = Math.max(2, xScale(lVal) - x0);
    const wCoin = Math.max(2, xScale(cVal) - x0);
    const leadCol = it.pillar === "Market" ? cAmber : cBlue;

    parts.push(`<text x="${pad.left - 8}" y="${(cy + 3.5).toFixed(1)}" text-anchor="end" font-size="11" fill="${textColor}">${it.label}</text>`);
    parts.push(`<rect class="auc-row" data-idx="${idx}" x="${x0.toFixed(1)}" y="${(cy - barH - 0.8).toFixed(1)}" width="${wLead.toFixed(1)}" height="${barH.toFixed(1)}" rx="2" fill="${leadCol}" opacity="0.88"/>`);
    parts.push(`<rect class="auc-row" data-idx="${idx}" x="${x0.toFixed(1)}" y="${(cy + 0.8).toFixed(1)}" width="${wCoin.toFixed(1)}" height="${barH.toFixed(1)}" rx="2" fill="${cCyan}" opacity="0.72"/>`);
    const bestX = Math.max(xScale(lVal), xScale(cVal)) + 6;
    parts.push(`<text x="${bestX.toFixed(1)}" y="${(cy + 3.5).toFixed(1)}" font-size="10" font-weight="700" fill="${textDim}">${fmtNum(it.auc_best, 2)}</text>`);
  });

  parts.push(`</svg>`);
  el.innerHTML = parts.join("");

  el.querySelectorAll(".auc-row").forEach(rect => {
    rect.style.cursor = "pointer";
    rect.addEventListener("mousemove", evt => {
      const it = items[Number(rect.dataset.idx)];
      showTooltip(evt, `${it.label} (${it.pillar})`, [
        { label: "12M-Ahead Leading AUC", color: it.pillar === "Market" ? cAmber : cBlue, text: fmtNum(it.auc_lead12, 3) },
        { label: "Coincident NBER AUC", color: cCyan, text: fmtNum(it.auc_coincident, 3) },
        { label: "Typical Horizon", color: cEmerald, text: it.horizon },
      ]);
    });
    rect.addEventListener("mouseleave", hideTooltip);
  });
}

function setLegend(id, items) {
  const el = document.getElementById(id);
  if (!el) return;
  el.innerHTML = items.map(it =>
    `<span class="legend-item"><span class="swatch ${it.cls || ''}" style="${it.dashed ? `border-color:${it.color}` : `background:${it.color}`}"></span>${it.label}</span>`
  ).join("");
}

function renderAllCharts() {
  const cBlue = cssVar("--blue");
  const cCyan = cssVar("--cyan");
  const cEmerald = cssVar("--emerald");
  const cAmber = cssVar("--amber");
  const cRose = cssVar("--rose");
  const cOrange = cssVar("--orange");
  const cSlate = cssVar("--slate");
  const cAxis = cssVar("--axis");

  // 1. Composite Risk Index
  drawChart("chart-composite", {
    rows: DATA.series.composite,
    leftKeys: ["overall", "econ", "market"],
    leftOpts: { fixedMin: 0, fixedMax: 100, fixedTicks: [0, 25, 50, 75, 100], trimCovid: false },
    leftTickFmt: v => `${v}`,
    areaLine: { key: "overall", color: cRose, base: 0, opacity: 0.13 },
    refLines: [
      { value: 45, color: cAmber, width: 1.2, dash: "5,4" },
      { value: 65, color: cRose, width: 1.3, dash: "5,4" },
    ],
    lines: [
      { key: "econ", color: cBlue, width: 1.85 },
      { key: "market", color: cAmber, width: 1.85 },
      { key: "overall", color: cRose, width: 2.5 },
    ],
    tooltip: r => [
      { label: "Composite Risk", color: cRose, text: `${fmtNum(r.overall, 1)} / 100` },
      { label: "Economic Pillar", color: cBlue, text: `${fmtNum(r.econ, 1)} / 100` },
      { label: "Market Pillar", color: cAmber, text: `${fmtNum(r.market, 1)} / 100` },
      { label: "NBER Regime", color: r.usrec ? cRose : cEmerald, text: r.usrec ? "Recession" : "Expansion" },
    ],
  });

  // 2. Historical AUC Bar Chart
  drawAucChart("chart-auc");

  // 3. Labour Turning Points
  if (state.labourMode === "sahm") {
    setLegend("legend-labour", [
      { label: "Sahm Rule (pp)", color: cRose },
      { label: "0.50 pp Recession Trigger", color: cAmber, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-labour", {
      rows: DATA.series.labour.filter(r => r.sahm !== null),
      leftKeys: ["sahm"],
      leftOpts: { includeZero: true, maxCeil: 1.0 },
      leftTickFmt: v => `${fmtNum(v, 2)}`,
      areaLine: { key: "sahm", color: cRose, base: 0, opacity: 0.14 },
      refLines: [
        { value: 0, color: cAxis, width: 1 },
        { value: 0.5, color: cAmber, width: 1.4, dash: "5,4" },
      ],
      lines: [{ key: "sahm", color: cRose, width: 2.2 }],
      tooltip: r => [
        { label: "Sahm Rule", color: cRose, text: `${fmtSigned(r.sahm, 2)} pp` },
        { label: "Unemployment (U-3)", color: cBlue, text: `${fmtNum(r.unrate, 1)}%` },
      ],
    });
  } else {
    setLegend("legend-labour", [
      { label: "Temp Help Employment YoY %", color: cBlue },
      { label: "0% Contraction Line", color: cAxis, cls: "dashed", dashed: true },
      { label: "-5% Recessionary Warning", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-labour", {
      rows: DATA.series.labour.filter(r => r.temp_yoy !== null),
      leftKeys: ["temp_yoy"],
      leftOpts: { includeZero: true },
      leftTickFmt: v => `${fmtNum(v, 0)}%`,
      refLines: [
        { value: 0, color: cAxis, width: 1.1 },
        { value: -5, color: cRose, width: 1.3, dash: "5,4" },
      ],
      lines: [{ key: "temp_yoy", color: cBlue, width: 2.2 }],
      tooltip: r => [
        { label: "Temp Help YoY", color: cBlue, text: `${fmtSigned(r.temp_yoy, 2)}%` },
        { label: "Sahm Rule", color: cRose, text: `${fmtSigned(r.sahm, 2)} pp` },
      ],
    });
  }

  // 4. Weekly Jobless Claims
  if (state.claimsMode === "yoy") {
    setLegend("legend-claims", [
      { label: "Initial Claims 4W MA YoY %", color: cAmber },
      { label: "+15% Warning Trigger", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-claims", {
      rows: DATA.series.claims.filter(r => r.ic4w_yoy !== null),
      leftKeys: ["ic4w_yoy"],
      leftOpts: { includeZero: true, maxCeil: 30 },
      leftTickFmt: v => `${fmtNum(v, 0)}%`,
      refLines: [
        { value: 0, color: cAxis, width: 1 },
        { value: 15, color: cRose, width: 1.3, dash: "5,4" },
      ],
      lines: [{ key: "ic4w_yoy", color: cAmber, width: 2.0 }],
      tooltip: r => [
        { label: "4W MA YoY %", color: cAmber, text: `${fmtSigned(r.ic4w_yoy, 1)}%` },
        { label: "4W MA Level", color: cBlue, text: `${fmtNum(r.ic4w_k, 1)}k` },
        { label: "Continued Claims", color: cCyan, text: `${fmtNum(r.ccsa_m, 2)}M` },
      ],
    });
  } else {
    setLegend("legend-claims", [
      { label: "Initial Claims 4W MA (k)", color: cBlue },
      { label: "Weekly Initial Claims (k)", color: cSlate, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-claims", {
      rows: DATA.series.claims,
      leftKeys: ["ic4w_k", "icsa_k"],
      leftOpts: { minFloor: 150 },
      leftTickFmt: v => `${fmtNum(v, 0)}k`,
      lines: [
        { key: "icsa_k", color: cSlate, width: 1.1, dash: "2,2" },
        { key: "ic4w_k", color: cBlue, width: 2.1 },
      ],
      tooltip: r => [
        { label: "4W MA Claims", color: cBlue, text: `${fmtNum(r.ic4w_k, 1)}k` },
        { label: "Weekly Claims", color: cSlate, text: `${fmtNum(r.icsa_k, 1)}k` },
        { label: "Continued Claims", color: cCyan, text: `${fmtNum(r.ccsa_m, 2)}M` },
      ],
    });
  }

  // 5. CFNAI & OECD CLI
  if (state.actMode === "cfnai") {
    setLegend("legend-activity", [
      { label: "CFNAI 3-Month MA", color: cCyan },
      { label: "0.00 Trend Growth", color: cAxis, cls: "dashed", dashed: true },
      { label: "-0.70 Official Recession Threshold", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-activity", {
      rows: DATA.series.activity.filter(r => r.cfnai3 !== null),
      leftKeys: ["cfnai3"],
      leftOpts: { includeZero: true, minFloor: -1.0, maxCeil: 0.6 },
      leftTickFmt: v => `${fmtNum(v, 2)}`,
      refLines: [
        { value: 0, color: cAxis, width: 1.1 },
        { value: -0.7, color: cRose, width: 1.4, dash: "5,4" },
      ],
      lines: [{ key: "cfnai3", color: cCyan, width: 2.2 }],
      tooltip: r => [
        { label: "CFNAI 3M MA", color: cCyan, text: fmtSigned(r.cfnai3, 2) },
        { label: "CFNAI 1M", color: cSlate, text: fmtSigned(r.cfnai, 2) },
        { label: "OECD US CLI", color: cEmerald, text: fmtNum(r.oecd_cli, 2) },
      ],
    });
  } else {
    setLegend("legend-activity", [
      { label: "OECD US Composite Leading Indicator", color: cEmerald },
      { label: "100.0 Long-Run Trend", color: cAmber, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-activity", {
      rows: DATA.series.activity.filter(r => r.oecd_cli !== null),
      leftKeys: ["oecd_cli"],
      leftOpts: { minFloor: 97.5, maxCeil: 102.0 },
      leftTickFmt: v => `${fmtNum(v, 1)}`,
      refLines: [{ value: 100.0, color: cAmber, width: 1.3, dash: "5,4" }],
      lines: [{ key: "oecd_cli", color: cEmerald, width: 2.2 }],
      tooltip: r => [
        { label: "OECD US CLI", color: cEmerald, text: fmtNum(r.oecd_cli, 2) },
        { label: "CFNAI 3M MA", color: cCyan, text: fmtSigned(r.cfnai3, 2) },
      ],
    });
  }

  // 6. Fed SLOOS & Chauvet-Piger Model
  if (state.modelMode === "sloos") {
    setLegend("legend-models", [
      { label: "Fed SLOOS Net % Tightening C&I Loans", color: cOrange },
      { label: "+25% Warning / +45% Credit Crunch", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-models", {
      rows: DATA.series.models_sloos.filter(r => r.sloos !== null),
      leftKeys: ["sloos"],
      leftOpts: { includeZero: true, maxCeil: 60 },
      leftTickFmt: v => `${fmtNum(v, 0)}%`,
      areaLine: { key: "sloos", color: cOrange, base: 0, opacity: 0.13 },
      refLines: [
        { value: 0, color: cAxis, width: 1 },
        { value: 25, color: cAmber, width: 1.2, dash: "4,4" },
        { value: 45, color: cRose, width: 1.3, dash: "5,4" },
      ],
      lines: [{ key: "sloos", color: cOrange, width: 2.2 }],
      tooltip: r => [
        { label: "SLOOS Net Tightening", color: cOrange, text: `${fmtSigned(r.sloos, 1)}%` },
        { label: "Chauvet-Piger Prob", color: cRose, text: `${fmtNum(r.recpro, 2)}%` },
      ],
    });
  } else {
    setLegend("legend-models", [
      { label: "Chauvet-Piger Smoothed Recession Prob %", color: cRose },
      { label: "20% Warning Threshold", color: cAmber, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-models", {
      rows: DATA.series.models_sloos.filter(r => r.recpro !== null),
      leftKeys: ["recpro"],
      leftOpts: { fixedMin: 0, fixedMax: 100, fixedTicks: [0, 20, 40, 60, 80, 100], trimCovid: false },
      leftTickFmt: v => `${v}%`,
      areaLine: { key: "recpro", color: cRose, base: 0, opacity: 0.18 },
      refLines: [{ value: 20, color: cAmber, width: 1.3, dash: "5,4" }],
      lines: [{ key: "recpro", color: cRose, width: 2.2 }],
      tooltip: r => [
        { label: "Recession Probability", color: cRose, text: `${fmtNum(r.recpro, 2)}%` },
        { label: "SLOOS Net Tightening", color: cOrange, text: `${fmtSigned(r.sloos, 1)}%` },
      ],
    });
  }

  // 7. NBER Big Four Coincident Indicators
  drawChart("chart-nber4", {
    rows: DATA.series.nber4,
    leftKeys: ["income_yoy", "payrolls_yoy", "indpro_yoy", "sales_yoy"],
    leftOpts: { includeZero: true },
    leftTickFmt: v => `${fmtNum(v, 0)}%`,
    refLines: [{ value: 0, color: cAxis, width: 1.2 }],
    lines: [
      { key: "income_yoy", color: cEmerald, width: 2.0 },
      { key: "payrolls_yoy", color: cBlue, width: 2.1 },
      { key: "indpro_yoy", color: cAmber, width: 1.8 },
      { key: "sales_yoy", color: cCyan, width: 1.8 },
    ],
    tooltip: r => [
      { label: "Real Income ex-Trans", color: cEmerald, text: `${fmtSigned(r.income_yoy, 2)}%` },
      { label: "Nonfarm Payrolls", color: cBlue, text: `${fmtSigned(r.payrolls_yoy, 2)}%` },
      { label: "Industrial Production", color: cAmber, text: `${fmtSigned(r.indpro_yoy, 2)}%` },
      { label: "Real Mfg/Trade Sales", color: cCyan, text: `${fmtSigned(r.sales_yoy, 2)}%` },
    ],
  });

  // 8. Cyclical Leading: Permits, CapEx, UMich Sentiment, Mfg Hours
  if (state.cycMode === "yoy") {
    setLegend("legend-cyclical", [
      { label: "Building Permits YoY %", color: cBlue },
      { label: "Core CapEx Orders YoY %", color: cEmerald },
      { label: "0% Contraction", color: cAxis, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-cyclical", {
      rows: DATA.series.cyclical.filter(r => r.permit_yoy !== null || r.neworder_yoy !== null),
      leftKeys: ["permit_yoy", "neworder_yoy"],
      leftOpts: { includeZero: true },
      leftTickFmt: v => `${fmtNum(v, 0)}%`,
      refLines: [{ value: 0, color: cAxis, width: 1.2 }],
      lines: [
        { key: "permit_yoy", color: cBlue, width: 2.1 },
        { key: "neworder_yoy", color: cEmerald, width: 2.1 },
      ],
      tooltip: r => [
        { label: "Building Permits YoY", color: cBlue, text: `${fmtSigned(r.permit_yoy, 1)}%` },
        { label: "Core CapEx YoY", color: cEmerald, text: `${fmtSigned(r.neworder_yoy, 1)}%` },
        { label: "UMich Sentiment", color: cAmber, text: fmtNum(r.umcsent, 1) },
      ],
    });
  } else if (state.cycMode === "sent") {
    setLegend("legend-cyclical", [
      { label: "UMich Consumer Sentiment", color: cAmber },
      { label: "65 Stress Threshold", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-cyclical", {
      rows: DATA.series.cyclical.filter(r => r.umcsent !== null),
      leftKeys: ["umcsent"],
      leftOpts: { minFloor: 45, maxCeil: 105 },
      leftTickFmt: v => `${fmtNum(v, 0)}`,
      refLines: [{ value: 65, color: cRose, width: 1.3, dash: "5,4" }],
      lines: [{ key: "umcsent", color: cAmber, width: 2.2 }],
      tooltip: r => [
        { label: "UMich Sentiment", color: cAmber, text: fmtNum(r.umcsent, 1) },
        { label: "Mfg Weekly Hours", color: cCyan, text: `${fmtNum(r.awhman, 1)} hrs` },
      ],
    });
  } else {
    setLegend("legend-cyclical", [
      { label: "Mfg Avg Weekly Hours (AWHMAN)", color: cCyan },
      { label: "41.0 hr Contraction Zone", color: cAmber, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-cyclical", {
      rows: DATA.series.cyclical.filter(r => r.awhman !== null),
      leftKeys: ["awhman"],
      leftOpts: { minFloor: 39.5, maxCeil: 42.5 },
      leftTickFmt: v => `${fmtNum(v, 1)}h`,
      refLines: [{ value: 41.0, color: cAmber, width: 1.2, dash: "5,4" }],
      lines: [{ key: "awhman", color: cCyan, width: 2.2 }],
      tooltip: r => [
        { label: "Mfg Weekly Hours", color: cCyan, text: `${fmtNum(r.awhman, 1)} hrs` },
        { label: "Building Permits YoY", color: cBlue, text: `${fmtSigned(r.permit_yoy, 1)}%` },
      ],
    });
  }

  // 9. Yield Curve & NY Fed Probit
  if (state.ycMode === "spreads") {
    setLegend("legend-yc", [
      { label: "10Y–3M Spread (%)", color: cBlue },
      { label: "10Y–2Y Spread (%)", color: cAmber },
      { label: "10Y–Fed Funds (%)", color: cSlate, cls: "dashed", dashed: true },
      { label: "0.00% Inversion Line", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-yc", {
      rows: DATA.series.yield_curve,
      leftKeys: ["t10y3m", "t10y2y", "t10yff"],
      leftOpts: { includeZero: true, trimCovid: false },
      leftTickFmt: v => `${fmtNum(v, 1)}%`,
      refLines: [{ value: 0, color: cRose, width: 1.3, dash: "5,4" }],
      lines: [
        { key: "t10yff", color: cSlate, width: 1.3, dash: "3,3" },
        { key: "t10y2y", color: cAmber, width: 2.0 },
        { key: "t10y3m", color: cBlue, width: 2.3 },
      ],
      tooltip: r => [
        { label: "10Y–3M Spread", color: cBlue, text: `${fmtSigned(r.t10y3m, 2)}%` },
        { label: "10Y–2Y Spread", color: cAmber, text: `${fmtSigned(r.t10y2y, 2)}%` },
        { label: "10Y–Fed Funds", color: cSlate, text: `${fmtSigned(r.t10yff, 2)}%` },
        { label: "NY Fed 12M Probit", color: cRose, text: `${fmtNum(r.probit, 1)}%` },
      ],
    });
  } else {
    setLegend("legend-yc", [
      { label: "NY Fed 12M Probit Prob (%)", color: cRose },
      { label: "Trailing 12M Peak (Un-Inversion Risk)", color: cAmber, cls: "dashed", dashed: true },
      { label: "30% Warning Threshold", color: cEmerald, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-yc", {
      rows: DATA.series.yield_curve,
      leftKeys: ["probit", "probit_pk12"],
      leftOpts: { fixedMin: 0, fixedMax: 85, fixedTicks: [0, 20, 40, 60, 80], trimCovid: false },
      leftTickFmt: v => `${v}%`,
      areaLine: { key: "probit", color: cRose, base: 0, opacity: 0.16 },
      refLines: [{ value: 30, color: cEmerald, width: 1.3, dash: "5,4" }],
      lines: [
        { key: "probit_pk12", color: cAmber, width: 1.6, dash: "4,3" },
        { key: "probit", color: cRose, width: 2.3 },
      ],
      tooltip: r => [
        { label: "NY Fed 12M Probit", color: cRose, text: `${fmtNum(r.probit, 1)}%` },
        { label: "12M Peak Probit", color: cAmber, text: `${fmtNum(r.probit_pk12, 1)}%` },
        { label: "10Y–3M Spread", color: cBlue, text: `${fmtSigned(r.t10y3m, 2)}%` },
      ],
    });
  }

  // 10. Corporate Credit Spreads
  if (state.credMode === "broad") {
    setLegend("legend-credit", [
      { label: "Moody's Baa–10Y (2000–2026)", color: cBlue },
      { label: "ICE BofA HY OAS (%)", color: cRose },
      { label: "ICE BofA IG OAS (%)", color: cCyan },
      { label: "4.75% HY Stress", color: cAmber, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-credit", {
      rows: DATA.series.credit,
      leftKeys: ["baa10y", "hy_oas", "ig_oas"],
      leftOpts: { minFloor: 0.5, maxCeil: 6.0 },
      leftTickFmt: v => `${fmtNum(v, 1)}%`,
      refLines: [{ value: 4.75, color: cAmber, width: 1.2, dash: "5,4" }],
      lines: [
        { key: "baa10y", color: cBlue, width: 2.1 },
        { key: "hy_oas", color: cRose, width: 2.3 },
        { key: "ig_oas", color: cCyan, width: 1.8 },
      ],
      tooltip: r => [
        { label: "HY OAS", color: cRose, text: r.hy_oas !== null ? `${fmtNum(r.hy_oas, 2)}% (${fmtNum(r.hy_oas * 100, 0)} bps)` : "— (3Y window)" },
        { label: "Moody's Baa–10Y", color: cBlue, text: `${fmtNum(r.baa10y, 2)}%` },
        { label: "IG OAS", color: cCyan, text: r.ig_oas !== null ? `${fmtNum(r.ig_oas, 2)}%` : "—" },
        { label: "CCC OAS", color: cOrange, text: r.ccc_oas !== null ? `${fmtNum(r.ccc_oas, 2)}%` : "—" },
      ],
    });
  } else {
    setLegend("legend-credit", [
      { label: "ICE BofA CCC & Lower HY OAS (%)", color: cOrange },
      { label: "10.5% Warning / 13.0% Distress", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-credit", {
      rows: DATA.series.credit.filter(r => r.ccc_oas !== null),
      leftKeys: ["ccc_oas"],
      leftOpts: { minFloor: 6.0, maxCeil: 15.0 },
      leftTickFmt: v => `${fmtNum(v, 1)}%`,
      areaLine: { key: "ccc_oas", color: cOrange, base: 6.0, opacity: 0.14 },
      refLines: [
        { value: 10.5, color: cAmber, width: 1.2, dash: "4,4" },
        { value: 13.0, color: cRose, width: 1.3, dash: "5,4" },
      ],
      lines: [{ key: "ccc_oas", color: cOrange, width: 2.3 }],
      tooltip: r => [
        { label: "CCC & Lower OAS", color: cOrange, text: `${fmtNum(r.ccc_oas, 2)}% (${fmtNum(r.ccc_oas * 100, 0)} bps)` },
        { label: "HY OAS", color: cRose, text: `${fmtNum(r.hy_oas, 2)}%` },
        { label: "IG OAS", color: cCyan, text: `${fmtNum(r.ig_oas, 2)}%` },
      ],
    });
  }

  // 11. Financial Conditions & Stress (Weekly)
  drawChart("chart-fci", {
    rows: DATA.series.fci,
    leftKeys: ["stlfsi", "nfci", "anfci"],
    leftOpts: { includeZero: true },
    leftTickFmt: v => `${fmtNum(v, 1)}`,
    refLines: [{ value: 0, color: cAmber, width: 1.3, dash: "5,4" }],
    lines: [
      { key: "anfci", color: cCyan, width: 1.4, dash: "3,3" },
      { key: "nfci", color: cBlue, width: 2.0 },
      { key: "stlfsi", color: cRose, width: 2.1 },
    ],
    tooltip: r => [
      { label: "St. Louis Fed Stress", color: cRose, text: fmtSigned(r.stlfsi, 2) },
      { label: "Chicago Fed NFCI", color: cBlue, text: fmtSigned(r.nfci, 2) },
      { label: "Adjusted NFCI", color: cCyan, text: fmtSigned(r.anfci, 2) },
    ],
  });

  // 12. Equities, VIX & Oil Shock
  if (state.eqMode === "dd") {
    setLegend("legend-eq", [
      { label: "Equity 52W Drawdown % (SPX / IXIC pre-2016)", color: cRose },
      { label: "-10% Correction / -20% Bear Market", color: cAmber, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-eq", {
      rows: DATA.series.equities_vol.filter(r => r.eq_dd !== null),
      leftKeys: ["eq_dd"],
      leftOpts: { includeZero: true, minFloor: -25, maxCeil: 0 },
      leftTickFmt: v => `${fmtNum(v, 0)}%`,
      areaLine: { key: "eq_dd", color: cRose, base: 0, opacity: 0.16 },
      refLines: [
        { value: -10, color: cAmber, width: 1.2, dash: "4,4" },
        { value: -20, color: cRose, width: 1.3, dash: "5,4" },
      ],
      lines: [{ key: "eq_dd", color: cRose, width: 2.2 }],
      tooltip: r => [
        { label: "52W Drawdown", color: cRose, text: `${fmtSigned(r.eq_dd, 1)}%` },
        { label: "12M Return (YoY)", color: cBlue, text: `${fmtSigned(r.eq_yoy, 1)}%` },
        { label: "Monthly Avg VIX", color: cAmber, text: fmtNum(r.vix, 1) },
      ],
    });
  } else if (state.eqMode === "vix") {
    setLegend("legend-eq", [
      { label: "CBOE VIX (Monthly Avg)", color: cAmber },
      { label: "23 Elevated / 30 Stress Regime", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-eq", {
      rows: DATA.series.equities_vol.filter(r => r.vix !== null),
      leftKeys: ["vix"],
      leftOpts: { minFloor: 10, maxCeil: 40 },
      leftTickFmt: v => `${fmtNum(v, 0)}`,
      areaLine: { key: "vix", color: cAmber, base: 10, opacity: 0.14 },
      refLines: [
        { value: 23, color: cAmber, width: 1.2, dash: "4,4" },
        { value: 30, color: cRose, width: 1.3, dash: "5,4" },
      ],
      lines: [{ key: "vix", color: cAmber, width: 2.2 }],
      tooltip: r => [
        { label: "CBOE VIX", color: cAmber, text: fmtNum(r.vix, 1) },
        { label: "Equity 52W DD", color: cRose, text: `${fmtSigned(r.eq_dd, 1)}%` },
      ],
    });
  } else {
    setLegend("legend-eq", [
      { label: "WTI Crude Oil YoY % Change", color: cOrange },
      { label: "+50% Energy Shock Zone", color: cRose, cls: "dashed", dashed: true },
    ]);
    drawChart("chart-eq", {
      rows: DATA.series.equities_vol.filter(r => r.wti_yoy !== null),
      leftKeys: ["wti_yoy"],
      leftOpts: { includeZero: true },
      leftTickFmt: v => `${fmtNum(v, 0)}%`,
      refLines: [
        { value: 0, color: cAxis, width: 1 },
        { value: 50, color: cRose, width: 1.3, dash: "5,4" },
      ],
      lines: [{ key: "wti_yoy", color: cOrange, width: 2.1 }],
      tooltip: r => [
        { label: "WTI Oil YoY %", color: cOrange, text: `${fmtSigned(r.wti_yoy, 1)}%` },
        { label: "CBOE VIX", color: cAmber, text: fmtNum(r.vix, 1) },
      ],
    });
  }
}

function renderFooter() {
  const m = DATA.meta;
  const top3 = (DATA.validation || []).slice(0, 3).map(v => `${v.label} (AUC ${fmtNum(v.auc_best, 2)})`).join(" · ");
  document.getElementById("verifyBar").innerHTML = `
    <div>
      <b>Empirical Verification (2000–Present · ${m.recession_count} NBER Recessions):</b> Top explanatory signals: ${top3}.<br>
      Automated weekly refresh runs every <b>Monday 08:00 AM HKT (00:00 UTC)</b> via GitHub Actions with Gmail digest delivery.
    </div>
    <div style="text-align:right;white-space:nowrap;">
      <span class="pill pill-ok">Zero-CDN Self-Contained</span>
    </div>
  `;
  document.getElementById("seriesTags").innerHTML = (DATA.inventory || [])
    .map(s => `<span class="series-tag" title="${s.name} (${s.pillar} · ${s.freq})">${s.id}: ${s.latest}</span>`)
    .join("");
}

function applyViewFilter() {
  document.querySelectorAll(".section-block").forEach(sec => {
    const k = sec.dataset.section;
    sec.classList.toggle("hidden", state.view !== "all" && state.view !== k);
  });
}

function renderEverything() {
  renderHeaderAndKpis();
  renderScorecard();
  applyViewFilter();
  requestAnimationFrame(renderAllCharts);
  renderFooter();
}

// Controls & Event Listeners
document.querySelectorAll("#rangeGroup button").forEach(btn => {
  btn.addEventListener("click", () => {
    document.querySelectorAll("#rangeGroup button").forEach(b => b.classList.remove("active"));
    btn.classList.add("active");
    state.range = btn.dataset.range;
    renderAllCharts();
  });
});

document.getElementById("covidToggle").addEventListener("click", evt => {
  state.trimCovid = !state.trimCovid;
  evt.currentTarget.classList.toggle("active", state.trimCovid);
  evt.currentTarget.textContent = `Trim 2020 COVID: ${state.trimCovid ? "ON" : "OFF"}`;
  renderAllCharts();
});

document.getElementById("themeToggle").addEventListener("click", () => {
  state.theme = state.theme === "dark" ? "light" : "dark";
  applyTheme();
  renderAllCharts();
});

document.querySelectorAll("#navTabs .nav-tab").forEach(tab => {
  tab.addEventListener("click", () => {
    document.querySelectorAll("#navTabs .nav-tab").forEach(t => t.classList.remove("active"));
    tab.classList.add("active");
    state.view = tab.dataset.view;
    applyViewFilter();
    requestAnimationFrame(renderAllCharts);
  });
});

function wireToggle(id, stateKey, onChange) {
  document.querySelectorAll(`#${id} button`).forEach(btn => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(`#${id} button`).forEach(b => b.classList.remove("active"));
      btn.classList.add("active");
      state[stateKey] = btn.dataset.mode || btn.dataset.filter;
      onChange();
    });
  });
}

wireToggle("scorecardFilter", "scorecardFilter", renderScorecard);
wireToggle("labourModeToggle", "labourMode", renderAllCharts);
wireToggle("claimsModeToggle", "claimsMode", renderAllCharts);
wireToggle("actModeToggle", "actMode", renderAllCharts);
wireToggle("modelModeToggle", "modelMode", renderAllCharts);
wireToggle("cycModeToggle", "cycMode", renderAllCharts);
wireToggle("ycModeToggle", "ycMode", renderAllCharts);
wireToggle("credModeToggle", "credMode", renderAllCharts);
wireToggle("eqModeToggle", "eqMode", renderAllCharts);

document.getElementById("csvExport").addEventListener("click", () => {
  const lines = ["Section,Pillar,Indicator,SeriesID,Date,Value,StressScore,HistAUC,Status"];
  for (const r of DATA.scorecard) {
    lines.push([
      "Scorecard", r.pillar, `"${r.label}"`, r.series_id, r.date || "",
      `"${(r.display_val || "").replace(/"/g, '""')}"`, r.score ?? "", r.auc ?? "", r.signal.label
    ].join(","));
  }
  lines.push("");
  lines.push("Date,CompositeRisk,EconomicPillar,MarketPillar,NBER_Recession");
  for (const c of DATA.series.composite) {
    lines.push([c.date, c.overall ?? "", c.econ ?? "", c.market ?? "", c.usrec].join(","));
  }
  const blob = new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8;" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = `us_recession_monitor_${(DATA.meta.generated_at_utc || "").slice(0, 10)}.csv`;
  a.click();
});

let resizeTimer;
window.addEventListener("resize", () => {
  clearTimeout(resizeTimer);
  resizeTimer = setTimeout(renderAllCharts, 140);
});

// ================= ON-DEMAND MANUAL REFRESH ENGINE =================
const PAT_KEY = "us-recession-gh-pat";
const refreshState = { busy: false, localApi: false };

function repoInfo() {
  return {
    owner: (DATA.meta && DATA.meta.repo_owner) || "msmwong",
    repo: (DATA.meta && DATA.meta.repo_name) || "us-recession-indicator-dashboard",
    workflow: (DATA.meta && DATA.meta.workflow_file) || "weekly-update.yml",
  };
}

function showToast(msg, isError = false) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.classList.toggle("error", isError);
  el.classList.add("show");
  clearTimeout(el._t);
  el._t = setTimeout(() => el.classList.remove("show"), 5000);
}

function setStatusLog(htmlMsg) {
  const log = document.getElementById("refreshStatusLog");
  log.innerHTML = htmlMsg;
  log.classList.add("visible");
}

function setBusy(isBusy) {
  refreshState.busy = isBusy;
  document.getElementById("refreshBtnIcon").classList.toggle("spin", isBusy);
  document.getElementById("triggerGhBtn").disabled = isBusy;
  document.getElementById("pullLatestBtn").disabled = isBusy;
  const localBtn = document.getElementById("localRefreshBtn");
  if (localBtn) localBtn.disabled = isBusy;
}

function updatePatUi() {
  const saved = localStorage.getItem(PAT_KEY) || "";
  document.getElementById("ghPatInput").value = saved;
  document.getElementById("patSummary").textContent = saved
    ? "GitHub Access Token configured (stored in this browser) — click to edit"
    : "Configure GitHub Access Token (one-time browser setup)";
}

async function detectLocalServer() {
  if (window.location.protocol !== "http:" && window.location.protocol !== "https:") return;
  try {
    const ctrl = new AbortController();
    const tid = setTimeout(() => ctrl.abort(), 1400);
    const resp = await fetch("/api/status", { cache: "no-store", signal: ctrl.signal });
    clearTimeout(tid);
    if (resp.ok) {
      const info = await resp.json();
      if (info && info.local_refresh_server) {
        refreshState.localApi = true;
        document.getElementById("localServerBox").style.display = "flex";
      }
    }
  } catch (_) {}
}

async function fetchLatestRunStatus() {
  const { owner, repo, workflow } = repoInfo();
  const badge = document.getElementById("ghRunBadge");
  const pat = localStorage.getItem(PAT_KEY) || "";
  const headers = { Accept: "application/vnd.github+json" };
  if (pat) headers.Authorization = `Bearer ${pat}`;
  try {
    const resp = await fetch(
      `https://api.github.com/repos/${owner}/${repo}/actions/workflows/${workflow}/runs?per_page=1`,
      { headers, cache: "no-store" }
    );
    if (!resp.ok) { badge.textContent = "Status unavailable"; return null; }
    const j = await resp.json();
    const run = (j.workflow_runs || [])[0];
    if (!run) { badge.textContent = "No runs yet"; return null; }
    if (run.status === "completed") {
      badge.className = `pill ${run.conclusion === "success" ? "pill-ok" : "pill-warn"}`;
      badge.textContent = `Last: ${run.conclusion} (${run.updated_at.slice(0, 10)})`;
    } else {
      badge.className = "pill pill-cool";
      badge.textContent = `Running: ${run.status}`;
    }
    return run;
  } catch (_) {
    badge.textContent = "Offline";
    return null;
  }
}

async function pullLatestPublishedData(preferGitHubSha = true) {
  const { owner, repo } = repoInfo();
  const pat = localStorage.getItem(PAT_KEY) || "";
  const prevStamp = DATA.meta && DATA.meta.generated_at_utc;
  const candidates = [];

  if (preferGitHubSha) {
    try {
      const headers = { Accept: "application/vnd.github+json" };
      if (pat) headers.Authorization = `Bearer ${pat}`;
      const cResp = await fetch(
        `https://api.github.com/repos/${owner}/${repo}/commits/main`,
        { headers, cache: "no-store" }
      );
      if (cResp.ok) {
        const cj = await cResp.json();
        if (cj && cj.sha) {
          candidates.push(`https://raw.githubusercontent.com/${owner}/${repo}/${cj.sha}/data/recession_data.json`);
        }
      }
    } catch (_) {}
  }
  candidates.push(`https://raw.githubusercontent.com/${owner}/${repo}/main/data/recession_data.json?t=${Date.now()}`);
  if (window.location.protocol.startsWith("http")) {
    candidates.push(`./data/recession_data.json?t=${Date.now()}`);
  }

  let fresh = null;
  for (const url of candidates) {
    try {
      const resp = await fetch(url, { cache: "no-store" });
      if (resp.ok) {
        const parsed = await resp.json();
        if (parsed && parsed.meta && parsed.composite && parsed.series) {
          fresh = parsed;
          break;
        }
      }
    } catch (_) {}
  }
  if (!fresh) throw new Error("Could not fetch latest recession_data.json from GitHub or local host.");

  DATA = fresh;
  renderEverything();
  const newStamp = DATA.meta.generated_at_hkt || DATA.meta.generated_at_utc;
  const changed = fresh.meta.generated_at_utc !== prevStamp;
  showToast(
    changed
      ? `Dashboard updated (${newStamp}) · Composite Risk: ${fmtNum(DATA.composite.overall_score, 1)}/100`
      : `Already on latest published data (${newStamp}) · Risk: ${fmtNum(DATA.composite.overall_score, 1)}/100`
  );
  return changed;
}

async function triggerGithubRefresh() {
  const pat = (localStorage.getItem(PAT_KEY) || "").trim();
  if (!pat) {
    document.getElementById("patDetails").open = true;
    setStatusLog("Please save a fine-grained GitHub token first (Actions: Read &amp; write on this repo), or click <b>Open GitHub Actions</b> to trigger manually.");
    return;
  }
  const { owner, repo, workflow } = repoInfo();
  const reason = (document.getElementById("refreshReason").value || "").trim() || "on-demand dashboard refresh";
  const sendEmail = document.getElementById("refreshSendEmail").checked ? "true" : "false";

  setBusy(true);
  const triggeredAt = Date.now();
  setStatusLog("Dispatching GitHub Actions workflow <code>" + workflow + "</code>...");

  try {
    const resp = await fetch(
      `https://api.github.com/repos/${owner}/${repo}/actions/workflows/${workflow}/dispatches`,
      {
        method: "POST",
        headers: {
          Accept: "application/vnd.github+json",
          Authorization: `Bearer ${pat}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          ref: "main",
          inputs: { send_email: sendEmail, reason },
        }),
      }
    );
    if (!resp.ok) {
      const txt = await resp.text();
      throw new Error(`GitHub API HTTP ${resp.status}: ${txt.slice(0, 180)}`);
    }
    setStatusLog("Workflow dispatched! Waiting for GitHub Actions runner to start...");

    const deadline = Date.now() + 240000;
    let runUrl = `https://github.com/${owner}/${repo}/actions/workflows/${workflow}`;
    let matchedRun = null;

    while (Date.now() < deadline) {
      await new Promise(r => setTimeout(r, 4000));
      const run = await fetchLatestRunStatus();
      const elapsed = Math.round((Date.now() - triggeredAt) / 1000);
      if (run) {
        const createdMs = Date.parse(run.created_at);
        if (createdMs >= triggeredAt - 15000) {
          matchedRun = run;
          runUrl = run.html_url;
        }
      }
      if (matchedRun) {
        if (matchedRun.status === "completed") {
          if (matchedRun.conclusion === "success") {
            setStatusLog(`Workflow succeeded in ${elapsed}s (<a href="${runUrl}" target="_blank" rel="noopener">view run</a>). Hot-reloading fresh dataset...`);
            await pullLatestPublishedData(true);
            setStatusLog(`Done! Dashboard hot-reloaded with live data (${DATA.meta.generated_at_hkt}). <a href="${runUrl}" target="_blank" rel="noopener">View run &#8599;</a>`);
          } else {
            setStatusLog(`Workflow finished with status: <b>${matchedRun.conclusion}</b>. <a href="${runUrl}" target="_blank" rel="noopener">Inspect logs &#8599;</a>`);
            showToast(`GitHub Actions ended with ${matchedRun.conclusion}`, true);
          }
          setBusy(false);
          return;
        }
        setStatusLog(`GitHub Actions: <b>${matchedRun.status}</b> (${elapsed}s elapsed) · <a href="${runUrl}" target="_blank" rel="noopener">watch live &#8599;</a>`);
      } else {
        setStatusLog(`Queued on GitHub Actions (${elapsed}s elapsed) · <a href="${runUrl}" target="_blank" rel="noopener">open runs &#8599;</a>`);
      }
    }
    setStatusLog(`Still running after 4m — <a href="${runUrl}" target="_blank" rel="noopener">check GitHub Actions &#8599;</a> and click Pull Latest Published Data when done.`);
  } catch (err) {
    setStatusLog(`Error: ${err.message}`);
    showToast("Refresh failed — see modal log", true);
  } finally {
    setBusy(false);
  }
}

async function runLocalRefresh() {
  setBusy(true);
  setStatusLog("Running local <code>update_dashboard.py</code> pipeline across FRED &amp; OECD feeds (~20–35s)...");
  try {
    const resp = await fetch("/api/refresh", { method: "POST", cache: "no-store" });
    const payload = await resp.json();
    if (!resp.ok || !payload.ok) throw new Error(payload.error || `HTTP ${resp.status}`);
    DATA = payload.dataset;
    renderEverything();
    setStatusLog(`Local refresh complete (${DATA.meta.generated_at_hkt})! All charts &amp; scorecard updated.`);
    showToast(`Refreshed locally! Composite Risk: ${fmtNum(DATA.composite.overall_score, 1)}/100`);
  } catch (err) {
    setStatusLog(`Local refresh error: ${err.message}`);
    showToast("Local refresh failed", true);
  } finally {
    setBusy(false);
  }
}

function openRefreshModal() {
  const { owner, repo, workflow } = repoInfo();
  document.getElementById("openGhActionsLink").href =
    `https://github.com/${owner}/${repo}/actions/workflows/${workflow}`;
  document.getElementById("currentDataStamp").textContent =
    (DATA.meta && (DATA.meta.generated_at_hkt || DATA.meta.generated_at_utc)) || "—";
  updatePatUi();
  document.getElementById("refreshModal").classList.add("open");
  detectLocalServer();
  fetchLatestRunStatus();
}

function closeRefreshModal() {
  document.getElementById("refreshModal").classList.remove("open");
}

document.getElementById("refreshOpenBtn").addEventListener("click", openRefreshModal);
document.getElementById("refreshCloseBtn").addEventListener("click", closeRefreshModal);
document.getElementById("refreshModal").addEventListener("click", evt => {
  if (evt.target.id === "refreshModal") closeRefreshModal();
});
document.addEventListener("keydown", evt => {
  if (evt.key === "Escape") closeRefreshModal();
});
document.getElementById("savePatBtn").addEventListener("click", () => {
  const val = document.getElementById("ghPatInput").value.trim();
  if (!val) { showToast("Enter a token first", true); return; }
  localStorage.setItem(PAT_KEY, val);
  updatePatUi();
  document.getElementById("patDetails").open = false;
  showToast("GitHub token saved in this browser");
  fetchLatestRunStatus();
});
document.getElementById("clearPatBtn").addEventListener("click", () => {
  localStorage.removeItem(PAT_KEY);
  updatePatUi();
  showToast("GitHub token cleared");
});
document.getElementById("triggerGhBtn").addEventListener("click", triggerGithubRefresh);
document.getElementById("localRefreshBtn").addEventListener("click", runLocalRefresh);
document.getElementById("pullLatestBtn").addEventListener("click", async () => {
  setBusy(true);
  setStatusLog("Fetching latest committed <code>recession_data.json</code> from GitHub...");
  try {
    const changed = await pullLatestPublishedData(true);
    setStatusLog(changed
      ? `Updated to newest published data (${DATA.meta.generated_at_hkt}).`
      : `Checked GitHub — already viewing the latest data (${DATA.meta.generated_at_hkt}).`);
  } catch (err) {
    setStatusLog(`Pull failed: ${err.message}`);
    showToast("Could not pull latest data", true);
  } finally {
    setBusy(false);
  }
});

applyTheme();
renderEverything();
</script>
</body>
</html>
"""


def render_html(dataset: Dict[str, Any]) -> str:
    payload = json.dumps(dataset, separators=(",", ":"), ensure_ascii=False)
    payload = payload.replace("</", "<\\/")
    return HTML_TEMPLATE.replace("__RECESSION_DATA_JSON__", payload)


def run_refresh(start_date: str, out_dir: Path, timeout: int = 35) -> Dict[str, Any]:
    """Fetch all live FRED + OECD recession indicator series and build outputs."""
    data_dir = out_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    fred_raw: Dict[str, List[Tuple[str, float]]] = {}
    transports: Dict[str, str] = {}

    total_steps = len(FRED_BATCHES) + 1
    for step_idx, (batch_name, sids) in enumerate(FRED_BATCHES, 1):
        print(f"[{step_idx}/{total_steps}] Fetching FRED batch '{batch_name}' ({len(sids)} series)...", flush=True)
        url = FRED_BATCH_URL.format(series_ids=",".join(sids))
        try:
            raw, transport = fetch_bytes(url, timeout=timeout, label=f"FRED:{batch_name}")
            parsed = parse_fred_csv_or_zip(raw, start_date=start_date)
            for sid in sids:
                if parsed.get(sid):
                    fred_raw[sid] = parsed[sid]
                    transports[sid] = transport
                    print(
                        f"  [OK] {sid:<16} {len(parsed[sid]):>5} obs ({parsed[sid][0][0]} .. {parsed[sid][-1][0]}) via {transport}",
                        flush=True,
                    )
        except Exception as exc:
            print(f"  [WARN] Batch '{batch_name}' failed ({exc}); falling back to individual fetches...", flush=True)

        # Single-series fallback for any series missing from batch
        for sid in sids:
            if sid in fred_raw and fred_raw[sid]:
                continue
            s_url = FRED_SINGLE_URL.format(series_id=sid, start_date=start_date)
            raw_s, transport_s = fetch_bytes(s_url, timeout=timeout, label=f"FRED:{sid}")
            parsed_s = parse_fred_csv_or_zip(raw_s, start_date=start_date)
            rows_s = parsed_s.get(sid) or next(iter(parsed_s.values()), [])
            if not rows_s:
                raise RuntimeError(f"FRED series {sid} returned zero valid observations.")
            fred_raw[sid] = rows_s
            transports[sid] = f"{transport_s}/single"
            print(
                f"  [OK] {sid:<16} {len(rows_s):>5} obs ({rows_s[0][0]} .. {rows_s[-1][0]}) via {transport_s}/single",
                flush=True,
            )
            time.sleep(0.3)
        time.sleep(0.4)

    print(f"\n[{total_steps}/{total_steps}] Fetching OECD US Composite Leading Indicator (SDMX)...", flush=True)
    oecd_cli: List[Tuple[str, float]] = []
    try:
        raw_cli, t_cli = fetch_bytes(OECD_US_CLI_URL, timeout=timeout, label="OECD:US_CLI")
        oecd_cli = parse_oecd_cli_csv(raw_cli.decode("utf-8", errors="replace"), start_date=start_date)
        if oecd_cli:
            transports["OECD_US_CLI"] = t_cli
            print(
                f"  [OK] OECD_US_CLI      {len(oecd_cli):>5} obs ({oecd_cli[0][0]} .. {oecd_cli[-1][0]}) via {t_cli}",
                flush=True,
            )
    except Exception as exc:
        print(f"  [WARN] Optional OECD US CLI fetch failed ({exc}); continuing with FRED series.", flush=True)

    dataset = build_dataset(fred_raw=fred_raw, oecd_cli=oecd_cli, transports=transports)

    json_path = data_dir / "recession_data.json"
    json_path.write_text(json.dumps(dataset, indent=2) + "\n", encoding="utf-8")

    html_out = render_html(dataset)
    index_path = out_dir / "index.html"
    dash_path = out_dir / "us_recession_indicator_dashboard.html"
    index_path.write_text(html_out, encoding="utf-8")
    dash_path.write_text(html_out, encoding="utf-8")

    email_html = render_weekly_email_html(dataset)
    email_path = data_dir / "weekly_email.html"
    email_path.write_text(email_html, encoding="utf-8")

    c = dataset["composite"]
    print("\nBuild complete:", flush=True)
    print(f"  Composite Risk: {c['overall_score']}/100 ({c['overall_regime']['label']}) — Econ {c['econ_score']} / Market {c['market_score']}", flush=True)
    print(f"  - {json_path} ({json_path.stat().st_size:,} bytes)", flush=True)
    print(f"  - {index_path} ({index_path.stat().st_size:,} bytes)", flush=True)
    print(f"  - {dash_path} ({dash_path.stat().st_size:,} bytes)", flush=True)
    print(f"  - {email_path} ({email_path.stat().st_size:,} bytes)", flush=True)
    return dataset


def serve_dashboard(out_dir: Path, start_date: str, timeout: int, host: str = "127.0.0.1", port: int = 8765) -> int:
    """Serve the dashboard locally with an interactive POST /api/refresh endpoint."""
    refresh_lock = threading.Lock()

    class DashboardHandler(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *h_args: Any, **h_kwargs: Any) -> None:
            super().__init__(*h_args, directory=str(out_dir), **h_kwargs)

        def _send_json(self, code: int, obj: Dict[str, Any]) -> None:
            body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path.split("?", 1)[0] == "/api/status":
                self._send_json(200, {
                    "ok": True,
                    "local_refresh_server": True,
                    "refreshing": refresh_lock.locked(),
                })
                return
            super().do_GET()

        def do_POST(self) -> None:
            if self.path.split("?", 1)[0] != "/api/refresh":
                self._send_json(404, {"ok": False, "error": "Not found"})
                return
            if not refresh_lock.acquire(blocking=False):
                self._send_json(409, {"ok": False, "error": "A refresh is already in progress."})
                return
            try:
                dataset = run_refresh(start_date=start_date, out_dir=out_dir, timeout=timeout)
                self._send_json(200, {"ok": True, "dataset": dataset})
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            finally:
                refresh_lock.release()

    server = http.server.ThreadingHTTPServer((host, port), DashboardHandler)
    print(f"Serving US Recession Indicator Monitor at http://{host}:{port}/", flush=True)
    print("Click 'Refresh Data' in the header to trigger live on-demand updates (Ctrl+C to stop).", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server.")
    finally:
        server.server_close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch live US economic & market recession indicators and build dashboard.")
    parser.add_argument("--start-date", default=START_DATE, help="Observation start date (YYYY-MM-DD)")
    parser.add_argument("--out-dir", default=".", help="Output directory (default: current directory)")
    parser.add_argument("--timeout", type=int, default=35, help="Per-request HTTP timeout in seconds")
    parser.add_argument("--serve", action="store_true", help="Serve dashboard locally with live /api/refresh endpoint")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host for --serve (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8765, help="Bind port for --serve (default: 8765)")
    parser.add_argument("--skip-initial-fetch", action="store_true", help="With --serve, skip fetching before starting server")
    args = parser.parse_args()

    out_dir = Path(args.out_dir).resolve()
    if args.serve:
        if not args.skip_initial_fetch and not (out_dir / "index.html").exists():
            run_refresh(start_date=args.start_date, out_dir=out_dir, timeout=args.timeout)
        return serve_dashboard(out_dir=out_dir, start_date=args.start_date, timeout=args.timeout, host=args.host, port=args.port)

    run_refresh(start_date=args.start_date, out_dir=out_dir, timeout=args.timeout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
