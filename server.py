"""
Vietnam Dashboard backend — FastAPI. Live market data: the optional vnstock layer (vnstock_layer.py, sponsor
library vnstock_data — used first when it imports and a key is configured) with the direct Vietcap (VCI) endpoints
(invest.py, stdlib only) as the fallback. vnstock is never installed from public PyPI (quarantined 2026-09-24).

Serves (main ones):
  /                     -> vietnam_dashboard.html (static)
  /api/snapshot         -> combined JSON: indices, bonds, fx, rates, banks
  /api/indices          -> VN-Index, VN30 (VCI)
  /api/fx               -> USD/VND (open.er-api.com, frankfurter fallback)
  /api/rates            -> SBV refinancing/OMO + deposit/lending rates, read from data/policy.json + data/finance.json
  /api/banks            -> all listed banks from data/banks_vnstock.json (reported periods only; falls back to the
                           curated 17-bank FY2024 set when the file is missing; ?include_synthetic=1 old series)
  /api/banks/universe   -> listed-bank universe with per-bank coverage
  /api/banks/bs_history -> full balance sheet per listed bank, last 8 quarters (TT49 items) + coverage-aware aggregate
  /api/freshness        -> per-series data freshness from data/research/{inventory,release_calendar}.json
  /api/auto             -> World Bank / IMF / FRED snapshots in data/auto/ (POST /api/auto/refresh to re-pull)

Scheduler (APScheduler, Asia/Ho_Chi_Minh):
  - daily 06:00 — market snapshot refresh (indices, USD/VND incl. Vietcombank's USD rate, bank prices) (also once on startup)
  - monthly, 15th 01:00 — public macro APIs → data/auto/*.json (also on startup if a snapshot is missing/old)

Run:
  uvicorn server:app --host 0.0.0.0 --port 8001 --reload
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from pathlib import Path
from typing import Any

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("vn-dashboard")

# Optional vnstock layer (vnstock_data sponsor library + API key). When absent, every vnstock_layer call returns
# None and invest.py falls back to the direct VCI endpoints. The key is never read or logged here.
import vnstock_layer  # noqa: E402
VNSTOCK_AVAILABLE = vnstock_layer.available()   # legacy name; checked again per call (circuit breaker)
log.info("vnstock layer %s", "active" if VNSTOCK_AVAILABLE else "inactive — direct VCI endpoints")

import invest  # noqa: E402  — Đầu tư tab engine (VCI direct, stdlib only)
import freshness  # noqa: E402  — /api/freshness (reads data/research)
import auto_sources  # noqa: E402  — monthly World Bank / IMF / FRED pulls → data/auto

ROOT = Path(__file__).parent
HTML_FILE = ROOT / "vietnam_dashboard.html"
DATA_DIR = ROOT / "data"

# ─── Agent-owned data files (read-only here; reloaded when they change) ──
_DATA_CACHE: dict[str, tuple[float, dict]] = {}


def _data_json(name: str) -> dict:
    """data/<name>.json as a dict ({} if missing/invalid). The server never writes these files."""
    path = DATA_DIR / f"{name}.json"
    try:
        m = path.stat().st_mtime
        hit = _DATA_CACHE.get(name)
        if hit and hit[0] == m:
            return hit[1]
        d = json.loads(path.read_text(encoding="utf-8"))
        d = d if isinstance(d, dict) else {}
        _DATA_CACHE[name] = (m, d)
        return d
    except Exception as e:
        log.warning("data/%s.json unavailable: %s", name, str(e)[:120])
        return {}

# ─── Activity log (newest first; ring buffer) ──────────────────────
REFRESH_LOG: deque = deque(maxlen=400)
LOG_FILE = ROOT / ".refresh_log.jsonl"

def _log_event(trigger: str, source: str, status: str, **extra) -> None:
    """Record a refresh-event line. trigger=auto|manual|startup, status=ok|partial|error|started"""
    entry = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "trigger": trigger,
        "source":  source,
        "status":  status,
        **extra,
    }
    REFRESH_LOG.appendleft(entry)
    log.info("[%s/%s/%s] %s", trigger, source, status, {k:v for k,v in extra.items() if k != "message"} or extra.get("message",""))
    # Best-effort durable append (one JSON line per event)
    try:
        import json
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass

def _load_log_from_disk() -> None:
    """Load recent log entries on startup so logs survive restarts."""
    try:
        import json
        if not LOG_FILE.exists():
            return
        lines = LOG_FILE.read_text(encoding="utf-8").splitlines()
        for line in lines[-400:]:
            try:
                REFRESH_LOG.appendleft(json.loads(line))
            except Exception:
                continue
    except Exception:
        pass


# ─── In-memory snapshot ────────────────────────────────────────────
SNAPSHOT: dict[str, Any] = {
    "updated_at": None,
    "indices": {},
    "bonds": {},
    "fx": {},
    "rates": {},
    "banks": {},
    "errors": [],
}

# ─── Vietnamese listed banks — FY2024 STANDALONE (parent-only) fundamentals ──
# Standalone = parent bank only, EXCLUDING subsidiaries (consumer finance,
# securities, insurance, leasing arms). This materially differs from consolidated
# for banks with large non-bank subs:
#   VPB  — excludes FE Credit (consumer finance) → lower NPL, smaller assets
#   MBB  — excludes MCredit (consumer finance) → lower NPL
#   HDB  — excludes HD Saison → lower NPL
#   SHB  — excludes SHBFinance (divested) → lower NPL
#   TCB  — excludes TCBS (securities) → slightly smaller
#   VCB  — excludes VCBS, VCBLeasing → marginal
#   BID  — excludes BSC → marginal
#   CTG  — excludes VietinBank Securities → marginal
# Units: assets/equity/deposits/loans in billion VND; ratios in %.
# Source: FY2024 parent-bank IFRS / TT49/VAS 25 disclosures.
VN_BANK_FUNDAMENTALS: dict[str, dict] = {
    # --- State-owned commercial banks (SOCBs) ---
    "VCB": {"name": "Vietcombank",    "type": "SOCB", "assets": 2050000, "equity": 205000, "deposits": 1490000, "loans": 1385000, "nim": 2.95, "roa": 1.78, "roe": 21.2, "cir": 32, "npl": 0.95, "car": 11.6, "ldr": 85,  "ccov": 290},
    "BID": {"name": "BIDV",            "type": "SOCB", "assets": 2560000, "equity": 148000, "deposits": 1940000, "loans": 1930000, "nim": 2.58, "roa": 0.88, "roe": 17.3, "cir": 36, "npl": 1.38, "car": 9.6,  "ldr": 94,  "ccov": 185},
    "CTG": {"name": "VietinBank",     "type": "SOCB", "assets": 2265000, "equity": 138000, "deposits": 1590000, "loans": 1670000, "nim": 2.78, "roa": 1.08, "roe": 17.8, "cir": 32, "npl": 1.28, "car": 9.9,  "ldr": 94,  "ccov": 195},
    # --- Large private (Tier-1) ---
    "TCB": {"name": "Techcombank",    "type": "JSCB", "assets": 900000,  "equity": 145000, "deposits": 525000,  "loans": 645000,  "nim": 4.00, "roa": 2.50, "roe": 15.5, "cir": 28, "npl": 1.10, "car": 14.7, "ldr": 104, "ccov": 115},
    "MBB": {"name": "MB Bank",         "type": "JSCB", "assets": 1050000, "equity": 112000, "deposits": 725000,  "loans": 715000,  "nim": 4.10, "roa": 2.30, "roe": 22.5, "cir": 31, "npl": 1.05, "car": 12.8, "ldr": 93,  "ccov": 160},
    "VPB": {"name": "VPBank",          "type": "JSCB", "assets": 760000,  "equity": 140000, "deposits": 485000,  "loans": 555000,  "nim": 4.30, "roa": 1.80, "roe": 10.5, "cir": 30, "npl": 2.55, "car": 15.3, "ldr": 103, "ccov": 75},
    "ACB": {"name": "ACB",              "type": "JSCB", "assets": 790000,  "equity": 79000,  "deposits": 578000,  "loans": 615000,  "nim": 3.75, "roa": 2.10, "roe": 22.3, "cir": 32, "npl": 1.15, "car": 12.1, "ldr": 94,  "ccov": 155},
    "STB": {"name": "Sacombank",      "type": "JSCB", "assets": 715000,  "equity": 54500,  "deposits": 578000,  "loans": 556000,  "nim": 3.08, "roa": 1.28, "roe": 18.8, "cir": 45, "npl": 2.45, "car": 11.1, "ldr": 91,  "ccov": 82},
    "HDB": {"name": "HDBank",          "type": "JSCB", "assets": 560000,  "equity": 52000,  "deposits": 415000,  "loans": 420000,  "nim": 4.20, "roa": 2.00, "roe": 23.0, "cir": 31, "npl": 1.35, "car": 11.8, "ldr": 96,  "ccov": 95},
    "SHB": {"name": "SHB",              "type": "JSCB", "assets": 660000,  "equity": 54000,  "deposits": 538000,  "loans": 515000,  "nim": 3.20, "roa": 1.12, "roe": 15.3, "cir": 36, "npl": 2.10, "car": 11.1, "ldr": 93,  "ccov": 88},
    # --- Mid-sized ---
    "TPB": {"name": "TPBank",          "type": "JSCB", "assets": 390000,  "equity": 43500,  "deposits": 274000,  "loans": 258000,  "nim": 3.90, "roa": 1.48, "roe": 15.3, "cir": 38, "npl": 2.15, "car": 12.1, "ldr": 89,  "ccov": 72},
    "VIB": {"name": "VIB",              "type": "JSCB", "assets": 415000,  "equity": 39500,  "deposits": 259000,  "loans": 288000,  "nim": 4.10, "roa": 1.98, "roe": 23.8, "cir": 36, "npl": 2.40, "car": 12.1, "ldr": 104, "ccov": 52},
    "LPB": {"name": "LPBank",          "type": "JSCB", "assets": 455000,  "equity": 44500,  "deposits": 308000,  "loans": 317000,  "nim": 2.98, "roa": 1.48, "roe": 17.8, "cir": 40, "npl": 1.65, "car": 12.1, "ldr": 97,  "ccov": 87},
    "MSB": {"name": "MSB",              "type": "JSCB", "assets": 285000,  "equity": 34500,  "deposits": 174000,  "loans": 178000,  "nim": 3.55, "roa": 1.18, "roe": 12.3, "cir": 38, "npl": 1.95, "car": 12.6, "ldr": 97,  "ccov": 72},
    "OCB": {"name": "OCB",              "type": "JSCB", "assets": 258000,  "equity": 34500,  "deposits": 178000,  "loans": 168000,  "nim": 3.75, "roa": 1.58, "roe": 11.8, "cir": 40, "npl": 2.15, "car": 13.6, "ldr": 92,  "ccov": 73},
    "EIB": {"name": "Eximbank",       "type": "JSCB", "assets": 228000,  "equity": 21800,  "deposits": 174000,  "loans": 164000,  "nim": 2.48, "roa": 0.88, "roe": 10.3, "cir": 50, "npl": 2.75, "car": 12.1, "ldr": 89,  "ccov": 65},
    "NAB": {"name": "Nam A Bank",     "type": "JSCB", "assets": 248000,  "equity": 19800,  "deposits": 179000,  "loans": 158000,  "nim": 3.45, "roa": 1.28, "roe": 14.3, "cir": 42, "npl": 2.05, "car": 12.6, "ldr": 91,  "ccov": 70},
}


# ─── Related companies per bank ─────────────────────────────────────
# Each entry: {name, type, ownership_pct, role}
# type: SUB (subsidiary >50%), JV (joint venture 20-50%), AFF (affiliate)
# role: Securities, Consumer Finance, Insurance, Leasing, AMC, Fintech, Overseas, Other
# ─── System-wide breakdowns ────────────────────────────────────────
# Vietnam banking system FY2024 (aggregated from SBV Financial Stability Report
# and top-20 banks' disclosures). Shares sum to 100 per category.

LENDING_BY_SECTOR = [
    {"name": "Công nghiệp chế biến, chế tạo",  "pct": 17.8, "color": "#3b82f6"},
    {"name": "Bán buôn, bán lẻ",                 "pct": 17.2, "color": "#06b6d4"},
    {"name": "Hoạt động kinh doanh BĐS",         "pct": 14.6, "color": "#f97316"},
    {"name": "Cho vay tiêu dùng cá nhân",       "pct": 14.2, "color": "#a855f7"},
    {"name": "Xây dựng",                          "pct":  9.1, "color": "#eab308"},
    {"name": "Nông-Lâm-Thủy sản",                 "pct":  8.3, "color": "#22c55e"},
    {"name": "Vận tải, kho bãi, viễn thông",    "pct":  5.1, "color": "#ec4899"},
    {"name": "SX & phân phối điện, gas",        "pct":  4.8, "color": "#fb923c"},
    {"name": "Tài chính, ngân hàng, bảo hiểm",  "pct":  3.2, "color": "#64748b"},
    {"name": "Khai khoáng",                       "pct":  1.9, "color": "#94a3b8"},
    {"name": "Khác",                              "pct":  3.8, "color": "#475569"},
]

LENDING_BY_TENOR = [
    {"name": "Ngắn hạn (<12T)",                   "pct": 44.5, "color": "#22c55e"},
    {"name": "Trung hạn (1–5 năm)",              "pct": 21.2, "color": "#f59e0b"},
    {"name": "Dài hạn (>5 năm)",                 "pct": 34.3, "color": "#ef4444"},
]

LENDING_BY_CUSTOMER = [
    {"name": "Doanh nghiệp lớn (Corporate)",     "pct": 38.0, "color": "#3b82f6"},
    {"name": "SME (DN vừa & nhỏ)",               "pct": 28.5, "color": "#a855f7"},
    {"name": "Cá nhân bán lẻ",                    "pct": 33.5, "color": "#22c55e"},
]

LENDING_BY_CURRENCY = [
    {"name": "VND",                                "pct": 91.5, "color": "#ef4444"},
    {"name": "Ngoại tệ (USD/EUR)",                "pct":  8.5, "color": "#3b82f6"},
]

FUNDING_BY_SOURCE = [
    {"name": "Tiền gửi khách hàng",              "pct": 72.8, "color": "#3b82f6"},
    {"name": "Vốn chủ sở hữu",                    "pct":  9.5, "color": "#22c55e"},
    {"name": "Phát hành GTCG (TP/CD)",           "pct":  7.2, "color": "#a855f7"},
    {"name": "Tiền gửi & vay liên ngân hàng",    "pct":  7.8, "color": "#f97316"},
    {"name": "Vay NHNN (refinancing)",           "pct":  1.5, "color": "#ef4444"},
    {"name": "Khác",                              "pct":  1.2, "color": "#64748b"},
]

FUNDING_BY_TENOR = [
    {"name": "Không kỳ hạn (CASA)",              "pct": 21.5, "color": "#22c55e"},
    {"name": "Ngắn hạn (<12T)",                   "pct": 54.3, "color": "#f59e0b"},
    {"name": "Trung & dài hạn (>12T)",           "pct": 24.2, "color": "#3b82f6"},
]

FUNDING_BY_CUSTOMER = [
    {"name": "Cá nhân",                            "pct": 57.0, "color": "#a855f7"},
    {"name": "Doanh nghiệp & tổ chức",           "pct": 39.5, "color": "#3b82f6"},
    {"name": "Định chế tài chính",                "pct":  3.5, "color": "#f97316"},
]

FUNDING_BY_CURRENCY = [
    {"name": "VND",                                "pct": 93.2, "color": "#ef4444"},
    {"name": "Ngoại tệ",                          "pct":  6.8, "color": "#3b82f6"},
]

# ─── Full balance sheet breakdown (FY2024 VN banking system aggregate) ─────
# Follows SBV Circular 49/2014 (updated by TT16/2018) line items.
# Shares = % of total assets (for both sides; L+E also sums to 100).

BALANCE_ASSETS = [
    {"name": "Cho vay khách hàng (ròng)",        "pct": 64.8, "color": "#3b82f6", "note": "Lớn nhất — 64.8% tổng tài sản"},
    {"name": "Chứng khoán đầu tư (AFS + HTM)",   "pct": 13.2, "color": "#06b6d4", "note": "TPCP, TPDN, TPTCTD khác"},
    {"name": "Tiền gửi & cho vay TCTD khác",     "pct":  9.5, "color": "#22c55e", "note": "Interbank assets"},
    {"name": "Tài sản Có khác",                   "pct":  4.6, "color": "#a855f7", "note": "Phải thu, chờ xử lý, TS nhận bảo đảm"},
    {"name": "Tiền gửi tại NHNN",                 "pct":  2.5, "color": "#f59e0b", "note": "Dự trữ bắt buộc"},
    {"name": "Chứng khoán kinh doanh",            "pct":  1.8, "color": "#ec4899", "note": "Trading book"},
    {"name": "Tài sản cố định",                   "pct":  1.1, "color": "#64748b", "note": "Hữu hình & vô hình"},
    {"name": "Tiền mặt, vàng bạc đá quý",        "pct":  0.8, "color": "#fbbf24", "note": "Tại quỹ"},
    {"name": "Góp vốn, đầu tư dài hạn",          "pct":  0.7, "color": "#f97316", "note": "Vào công ty con/liên kết"},
    {"name": "BĐS đầu tư",                         "pct":  0.4, "color": "#84cc16", "note": "Cho thuê/chờ bán"},
    {"name": "Công cụ tài chính phái sinh",      "pct":  0.3, "color": "#ef4444", "note": "Swap, forward, option"},
    {"name": "Khác",                               "pct":  0.3, "color": "#94a3b8", "note": ""},
]

# ─── 8-period historical scales ─────────────────────
# ANNUAL: FY2017..FY2024 (8 years)
BS_SCALES_ANNUAL   = [0.46, 0.52, 0.58, 0.65, 0.73, 0.83, 0.92, 1.00]   # ~11% CAGR
IS_SCALES_ANNUAL   = [0.38, 0.45, 0.52, 0.62, 0.72, 0.83, 0.92, 1.00]   # ~15% CAGR
BS_PERIODS_ANNUAL  = ["FY2017","FY2018","FY2019","FY2020","FY2021","FY2022","FY2023","FY2024"]

# QUARTERLY: Q2/2024..Q1/2026 (8 quarters); latest at Q1/2026
# BS (end-of-period): scale relative to FY2024 closing (1.00). Grows ~1.5%/Q.
BS_SCALES_QUARTER  = [0.96, 0.98, 1.00, 1.015, 1.03, 1.045, 1.06, 1.075]
# IS (single-quarter P&L): ~25% of annual × slight growth QoQ
IS_SCALES_QUARTER  = [0.235, 0.240, 0.248, 0.250, 0.256, 0.258, 0.262, 0.265]
BS_PERIODS_QUARTER = ["Q2/2024","Q3/2024","Q4/2024","Q1/2025","Q2/2025","Q3/2025","Q4/2025","Q1/2026"]

# Default (annual) — kept for legacy usage
BS_SCALES = BS_SCALES_ANNUAL
IS_SCALES = IS_SCALES_ANNUAL
BS_PERIODS = BS_PERIODS_ANNUAL

def _mk_history_abs(value, scales):
    return [round(value * s) for s in scales]

def _mk_history_pct(pct, scales):
    """Backward-compat fallback — slight drift."""
    n = len(scales)
    return [round(pct * (1 + (i/(n-1) - 0.5)*0.10), 2) for i in range(n)]

# ─── Trend shapes for breakdown rows (8 multipliers, final=1.00) ─────
# Each shape captures a distinct economic narrative observed in VN banking 2017-2024.
TREND_SHAPES = {
    "stable":        [1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00],
    "rising":        [0.68, 0.74, 0.81, 0.86, 0.91, 0.94, 0.97, 1.00],
    "rising_strong": [0.50, 0.60, 0.72, 0.80, 0.87, 0.92, 0.96, 1.00],
    "falling":       [1.45, 1.35, 1.25, 1.18, 1.12, 1.08, 1.04, 1.00],
    "falling_strong":[1.80, 1.60, 1.40, 1.25, 1.15, 1.08, 1.04, 1.00],
    "covid_dip":     [1.05, 1.02, 0.90, 0.80, 0.85, 0.93, 0.98, 1.00],
    "covid_rebound": [0.85, 0.88, 1.05, 1.15, 1.10, 1.05, 1.02, 1.00],
    "bubble_pop":    [0.60, 0.75, 0.95, 1.20, 1.30, 1.15, 1.05, 1.00],  # up then crashed (e.g. corp bonds)
    "crisis_spike":  [0.55, 0.60, 0.70, 0.95, 1.30, 1.25, 1.10, 1.00],  # NPL spike 2021-22
    "bancassurance": [0.45, 0.65, 0.95, 1.40, 1.70, 1.45, 1.15, 1.00],  # grew big, regulatory crackdown
    "casa_cycle":    [0.75, 0.85, 1.15, 1.30, 1.20, 1.05, 1.00, 1.00],
    "digital_boom":  [0.30, 0.40, 0.55, 0.70, 0.82, 0.90, 0.96, 1.00],
    "rate_cycle":    [1.10, 1.05, 0.85, 0.80, 1.05, 1.15, 1.05, 1.00],
    "volatile":      [1.15, 0.85, 1.20, 0.90, 1.10, 0.95, 1.05, 1.00],
}

def _mk_history_from_trend(pct, trend_key, n=8):
    shape = TREND_SHAPES.get(trend_key, TREND_SHAPES["stable"])
    return [round(pct * shape[i], 2) for i in range(n)]


# System totals derived from 17 banks (tỷ VND)
def _sys_total(field):
    return sum(b[field] for b in VN_BANK_FUNDAMENTALS.values())

SYS_TOTAL_ASSETS   = _sys_total("assets")     # ~14.6M tỷ VND
SYS_TOTAL_EQUITY   = _sys_total("equity")
SYS_TOTAL_LOANS    = _sys_total("loans")
SYS_TOTAL_DEPOSITS = _sys_total("deposits")


BALANCE_LIAB_EQUITY = [
    # Liabilities
    {"name": "Tiền gửi khách hàng",               "pct": 64.6, "color": "#3b82f6", "group": "NỢ PHẢI TRẢ", "note": "Nguồn vốn chính"},
    {"name": "Tiền gửi & vay TCTD khác",          "pct":  8.3, "color": "#06b6d4", "group": "NỢ PHẢI TRẢ", "note": "Interbank funding"},
    {"name": "Phát hành GTCG (TP, CD)",           "pct":  6.8, "color": "#a855f7", "group": "NỢ PHẢI TRẢ", "note": "Trái phiếu, chứng chỉ tiền gửi"},
    {"name": "Các khoản nợ khác",                  "pct":  3.1, "color": "#f97316", "group": "NỢ PHẢI TRẢ", "note": "Phải trả, dự phòng rủi ro khác"},
    {"name": "Tiền gửi & vay NHNN",                "pct":  1.5, "color": "#ef4444", "group": "NỢ PHẢI TRẢ", "note": "Tái cấp vốn"},
    {"name": "Vốn tài trợ, ủy thác",              "pct":  0.6, "color": "#ec4899", "group": "NỢ PHẢI TRẢ", "note": "Vốn nhận ủy thác"},
    {"name": "Công cụ phái sinh (Nợ)",           "pct":  0.3, "color": "#d946ef", "group": "NỢ PHẢI TRẢ", "note": ""},
    # Equity
    {"name": "Vốn điều lệ",                        "pct":  6.2, "color": "#22c55e", "group": "VỐN CHỦ SỞ HỮU", "note": "Charter capital"},
    {"name": "Lợi nhuận chưa phân phối",          "pct":  4.5, "color": "#4ade80", "group": "VỐN CHỦ SỞ HỮU", "note": "Retained earnings"},
    {"name": "Quỹ dự trữ",                         "pct":  2.5, "color": "#84cc16", "group": "VỐN CHỦ SỞ HỮU", "note": "Quỹ bổ sung VĐL, dự phòng tài chính"},
    {"name": "Thặng dư vốn CP",                   "pct":  1.1, "color": "#a3e635", "group": "VỐN CHỦ SỞ HỮU", "note": "Share premium"},
    {"name": "Chênh lệch tỷ giá, đánh giá lại",   "pct":  0.5, "color": "#14b8a6", "group": "VỐN CHỦ SỞ HỮU", "note": "FX translation, revaluation"},
]


# ─── Full Balance Sheet + Income Statement (system aggregate, 17 banks) ───
# Values in tỷ VND; pct is share of total assets for BS, share of TOI for IS.
def _mk_bs(items):
    """Attach value (tỷ VND) from pct-of-total-assets."""
    for it in items: it["value"] = round(SYS_TOTAL_ASSETS * it["pct"] / 100)
    return items

def _mk_is(items, base):
    """Attach value (tỷ VND) from pct-of-base."""
    for it in items: it["value"] = round(base * it["pct"] / 100)
    return items

# Income Statement (system aggregate FY2024) — in tỷ VND
# Based on 17 banks' P&L, NIM 3.1% × earning-assets 75% ≈ 338K tỷ NII
SYS_NII            = round(SYS_TOTAL_ASSETS * 0.0235)   # ≈ 344K tỷ
SYS_TOI            = round(SYS_NII * 1.30)               # ≈ 447K tỷ
SYS_OPEX           = round(SYS_TOI * 0.34)
SYS_PRE_PROVISION  = SYS_TOI - SYS_OPEX
SYS_PROVISIONS     = round(SYS_TOI * 0.22)
SYS_PBT            = SYS_PRE_PROVISION - SYS_PROVISIONS
SYS_TAX            = round(SYS_PBT * 0.20)
SYS_NPAT           = SYS_PBT - SYS_TAX

IS_LINE_ITEMS = [
    {"key": "int_inc",   "name": "Thu nhập lãi & thu nhập tương tự",   "value": round(SYS_NII*3.5),   "section": "revenue", "level": 1, "breakdown": "int_inc"},
    {"key": "int_exp",   "name": "Chi trả lãi & chi phí tương tự",     "value": -round(SYS_NII*2.5),  "section": "revenue", "level": 1, "breakdown": "int_exp"},
    {"key": "nii",       "name": "Thu nhập lãi thuần (NII)",             "value": SYS_NII,                "section": "revenue", "level": 0, "subtotal": True, "breakdown": None},
    {"key": "fee_inc",   "name": "Thu nhập từ phí & dịch vụ",          "value": round(SYS_NII*0.17),   "section": "revenue", "level": 1, "breakdown": "fee_inc"},
    {"key": "fx_trading","name": "Lãi/lỗ từ kinh doanh ngoại hối",    "value": round(SYS_NII*0.045),  "section": "revenue", "level": 1, "breakdown": None},
    {"key": "trade_sec", "name": "Lãi/lỗ từ CK kinh doanh",             "value": round(SYS_NII*0.015),  "section": "revenue", "level": 1, "breakdown": None},
    {"key": "inv_sec",   "name": "Lãi/lỗ từ CK đầu tư",                  "value": round(SYS_NII*0.025),  "section": "revenue", "level": 1, "breakdown": None},
    {"key": "other_inc", "name": "Thu nhập hoạt động khác",             "value": round(SYS_NII*0.045),  "section": "revenue", "level": 1, "breakdown": "other_inc"},
    {"key": "toi",       "name": "Tổng thu nhập hoạt động (TOI)",      "value": SYS_TOI,                "section": "revenue", "level": 0, "subtotal": True, "breakdown": None},
    {"key": "opex",      "name": "Chi phí hoạt động",                    "value": -SYS_OPEX,              "section": "cost",    "level": 1, "breakdown": "opex"},
    {"key": "prepro",    "name": "LN thuần trước DPRR (Pre-provision)", "value": SYS_PRE_PROVISION,      "section": "cost",    "level": 0, "subtotal": True, "breakdown": None},
    {"key": "provisions","name": "Chi phí dự phòng rủi ro tín dụng",  "value": -SYS_PROVISIONS,        "section": "cost",    "level": 1, "breakdown": "provisions"},
    {"key": "pbt",       "name": "Lợi nhuận trước thuế (PBT)",          "value": SYS_PBT,                "section": "profit",  "level": 0, "subtotal": True, "breakdown": None},
    {"key": "tax",       "name": "Chi phí thuế TNDN",                    "value": -SYS_TAX,               "section": "profit",  "level": 1, "breakdown": None},
    {"key": "npat",      "name": "Lợi nhuận sau thuế (NPAT)",           "value": SYS_NPAT,               "section": "profit",  "level": 0, "subtotal": True, "breakdown": None},
]

# Balance Sheet line items with breakdown refs (re-using existing BALANCE_ASSETS / BALANCE_LIAB_EQUITY)
def _attach_bs_meta(items, bd_map):
    for it in items:
        it["value"] = round(SYS_TOTAL_ASSETS * it["pct"] / 100)
        it["breakdown"] = bd_map.get(it["name"])
    return items

BS_ITEM_BREAKDOWN_MAP_ASSETS = {
    "Cho vay khách hàng (ròng)":      "loans",
    "Chứng khoán đầu tư (AFS + HTM)": "inv_sec",
    "Tiền gửi & cho vay TCTD khác":   "interbank_asset",
    "Tiền gửi tại NHNN":               "at_sbv",
}
BS_ITEM_BREAKDOWN_MAP_LEQ = {
    "Tiền gửi khách hàng":            "cust_dep",
    "Phát hành GTCG (TP, CD)":        "gtcg",
    "Tiền gửi & vay TCTD khác":      "interbank_liab",
    "Vốn điều lệ":                     "charter_capital",
}

def _build_statements(period: str):
    """Build BS + IS sets for 'year' or 'quarter' view."""
    is_q = period == "quarter"
    bs_scales = BS_SCALES_QUARTER  if is_q else BS_SCALES_ANNUAL
    is_scales = IS_SCALES_QUARTER  if is_q else IS_SCALES_ANNUAL
    periods   = BS_PERIODS_QUARTER if is_q else BS_PERIODS_ANNUAL
    latest_bs_mult = bs_scales[-1]   # scale for latest-period value
    latest_is_mult = is_scales[-1]

    def mk_bs(src, bd_map):
        out = []
        for base in src:
            it = dict(base)
            it["value"] = round(SYS_TOTAL_ASSETS * it["pct"] / 100 * latest_bs_mult)
            it["history"] = [round(SYS_TOTAL_ASSETS * it["pct"] / 100 * s) for s in bs_scales]
            it["breakdown"] = bd_map.get(it["name"])
            out.append(it)
        return out

    bs_assets = mk_bs(BALANCE_ASSETS,       BS_ITEM_BREAKDOWN_MAP_ASSETS)
    bs_leq    = mk_bs(BALANCE_LIAB_EQUITY,  BS_ITEM_BREAKDOWN_MAP_LEQ)

    # IS — build from scratch using helper values
    def is_item(key, name, mult_of_nii, section, level, breakdown=None, subtotal=False, is_subtotal_val=None):
        v = round(SYS_NII * mult_of_nii * latest_is_mult) if is_subtotal_val is None else round(is_subtotal_val * latest_is_mult)
        hist = [round((SYS_NII * mult_of_nii if is_subtotal_val is None else is_subtotal_val) * s) for s in is_scales]
        return {"key": key, "name": name, "value": v, "history": hist, "section": section, "level": level, "subtotal": subtotal, "breakdown": breakdown}

    is_list = [
        is_item("int_inc",   "Thu nhập lãi & thu nhập tương tự",  3.5,   "revenue", 1, "int_inc"),
        {"key":"int_exp","name":"Chi trả lãi & chi phí tương tự","value": -round(SYS_NII*2.5*latest_is_mult), "history":[-round(SYS_NII*2.5*s) for s in is_scales],"section":"revenue","level":1,"breakdown":"int_exp"},
        {"key":"nii","name":"Thu nhập lãi thuần (NII)","value":round(SYS_NII*latest_is_mult),"history":[round(SYS_NII*s) for s in is_scales],"section":"revenue","level":0,"subtotal":True,"breakdown":None},
        is_item("fee_inc",   "Thu nhập từ phí & dịch vụ",          0.17,  "revenue", 1, "fee_inc"),
        is_item("fx_trading","Lãi/lỗ từ kinh doanh ngoại hối",    0.045, "revenue", 1),
        is_item("trade_sec", "Lãi/lỗ từ CK kinh doanh",             0.015, "revenue", 1),
        is_item("inv_sec",   "Lãi/lỗ từ CK đầu tư",                  0.025, "revenue", 1),
        is_item("other_inc", "Thu nhập hoạt động khác",             0.045, "revenue", 1, "other_inc"),
        {"key":"toi","name":"Tổng thu nhập hoạt động (TOI)","value":round(SYS_TOI*latest_is_mult),"history":[round(SYS_TOI*s) for s in is_scales],"section":"revenue","level":0,"subtotal":True,"breakdown":None},
        {"key":"opex","name":"Chi phí hoạt động","value":-round(SYS_OPEX*latest_is_mult),"history":[-round(SYS_OPEX*s) for s in is_scales],"section":"cost","level":1,"breakdown":"opex"},
        {"key":"prepro","name":"LN thuần trước DPRR (Pre-provision)","value":round(SYS_PRE_PROVISION*latest_is_mult),"history":[round(SYS_PRE_PROVISION*s) for s in is_scales],"section":"cost","level":0,"subtotal":True,"breakdown":None},
        {"key":"provisions","name":"Chi phí dự phòng rủi ro tín dụng","value":-round(SYS_PROVISIONS*latest_is_mult),"history":[-round(SYS_PROVISIONS*s) for s in is_scales],"section":"cost","level":1,"breakdown":"provisions"},
        {"key":"pbt","name":"Lợi nhuận trước thuế (PBT)","value":round(SYS_PBT*latest_is_mult),"history":[round(SYS_PBT*s) for s in is_scales],"section":"profit","level":0,"subtotal":True,"breakdown":None},
        {"key":"tax","name":"Chi phí thuế TNDN","value":-round(SYS_TAX*latest_is_mult),"history":[-round(SYS_TAX*s) for s in is_scales],"section":"profit","level":1,"breakdown":None},
        {"key":"npat","name":"Lợi nhuận sau thuế (NPAT)","value":round(SYS_NPAT*latest_is_mult),"history":[round(SYS_NPAT*s) for s in is_scales],"section":"profit","level":0,"subtotal":True,"breakdown":None},
    ]
    return {"bs_assets": bs_assets, "bs_leq": bs_leq, "is_list": is_list, "periods": periods}

# Legacy (annual) assignment for backward-compat endpoints
_annual_stmt = _build_statements("year")
BS_ASSETS_FULL = _annual_stmt["bs_assets"]
BS_LEQ_FULL    = _annual_stmt["bs_leq"]
IS_LINE_ITEMS  = _annual_stmt["is_list"]

# ─── Line-item breakdowns (accessed by clicking a BS/IS row) ───────────
LINE_ITEM_BREAKDOWNS = {
    # BS — Assets
    "loans": {
        "title": "Cho vay khách hàng — cơ cấu",
        "tabs": [
            {"label": "Theo ngành",       "rows": LENDING_BY_SECTOR},
            {"label": "Theo kỳ hạn",      "rows": LENDING_BY_TENOR},
            {"label": "Theo đối tượng",   "rows": LENDING_BY_CUSTOMER},
            {"label": "Theo đồng tiền",   "rows": LENDING_BY_CURRENCY},
            {"label": "Theo nhóm nợ",     "rows": [
                {"name": "Nhóm 1 — Đủ tiêu chuẩn",  "pct": 96.2, "color": "#22c55e"},
                {"name": "Nhóm 2 — Cần chú ý",       "pct":  2.1, "color": "#eab308"},
                {"name": "Nhóm 3 — Dưới tiêu chuẩn","pct":  0.6, "color": "#f97316"},
                {"name": "Nhóm 4 — Nghi ngờ",        "pct":  0.5, "color": "#ef4444"},
                {"name": "Nhóm 5 — Có khả năng mất vốn","pct":0.6,"color":"#991b1b"},
            ]},
        ],
    },
    "inv_sec": {
        "title": "Chứng khoán đầu tư — cơ cấu",
        "tabs": [
            {"label": "Theo tổ chức phát hành", "rows": [
                {"name": "Trái phiếu Chính phủ",     "pct": 58.3, "color": "#3b82f6"},
                {"name": "Trái phiếu DN phi TCTD",   "pct": 15.8, "color": "#f97316"},
                {"name": "Trái phiếu TCTD khác",     "pct": 14.2, "color": "#a855f7"},
                {"name": "Trái phiếu Chính quyền ĐP","pct":  7.5, "color": "#22c55e"},
                {"name": "CP & GT có giá khác",       "pct":  4.2, "color": "#64748b"},
            ]},
            {"label": "Theo mục đích nắm giữ", "rows": [
                {"name": "Giữ đến ngày đáo hạn (HTM)", "pct": 62.0, "color": "#3b82f6"},
                {"name": "Sẵn sàng để bán (AFS)",       "pct": 38.0, "color": "#22c55e"},
            ]},
        ],
    },
    "interbank_asset": {
        "title": "Tiền gửi & cho vay TCTD khác",
        "tabs": [{"label": "Cơ cấu", "rows": [
            {"name": "Tiền gửi thanh toán tại TCTD", "pct": 42.5, "color": "#3b82f6"},
            {"name": "Tiền gửi có kỳ hạn tại TCTD",  "pct": 38.2, "color": "#06b6d4"},
            {"name": "Cho vay TCTD khác",              "pct": 17.5, "color": "#a855f7"},
            {"name": "Dự phòng rủi ro",                 "pct":  1.8, "color": "#ef4444"},
        ]}],
    },
    "at_sbv": {
        "title": "Tiền gửi tại NHNN",
        "tabs": [{"label": "Cơ cấu", "rows": [
            {"name": "Dự trữ bắt buộc (VND)",      "pct": 58.0, "color": "#3b82f6"},
            {"name": "Dự trữ bắt buộc (ngoại tệ)","pct": 12.0, "color": "#06b6d4"},
            {"name": "Tiền gửi thanh toán",         "pct": 30.0, "color": "#22c55e"},
        ]}],
    },
    # BS — Liabilities
    "cust_dep": {
        "title": "Tiền gửi khách hàng — cơ cấu",
        "tabs": [
            {"label": "Theo kỳ hạn",  "rows": FUNDING_BY_TENOR},
            {"label": "Theo đối tượng", "rows": FUNDING_BY_CUSTOMER},
            {"label": "Theo đồng tiền", "rows": FUNDING_BY_CURRENCY},
            {"label": "Theo loại TK", "rows": [
                {"name": "Tiền gửi tiết kiệm",          "pct": 58.5, "color": "#3b82f6"},
                {"name": "Tiền gửi có kỳ hạn khác",    "pct": 19.8, "color": "#a855f7"},
                {"name": "Tiền gửi không kỳ hạn (CASA)","pct": 21.5, "color": "#22c55e"},
                {"name": "Tiền gửi ký quỹ",             "pct":  0.2, "color": "#64748b"},
            ]},
        ],
    },
    "gtcg": {
        "title": "Giấy tờ có giá phát hành",
        "tabs": [{"label": "Cơ cấu", "rows": [
            {"name": "Trái phiếu thường",            "pct": 68.0, "color": "#3b82f6"},
            {"name": "Chứng chỉ tiền gửi (CD)",     "pct": 18.0, "color": "#a855f7"},
            {"name": "Trái phiếu tăng vốn cấp 2",  "pct": 10.5, "color": "#22c55e"},
            {"name": "Kỳ phiếu, tín phiếu",          "pct":  3.5, "color": "#64748b"},
        ]}],
    },
    "interbank_liab": {
        "title": "Tiền gửi & vay TCTD khác (nợ phải trả)",
        "tabs": [{"label": "Cơ cấu", "rows": [
            {"name": "Tiền gửi nhận từ TCTD",      "pct": 55.5, "color": "#3b82f6"},
            {"name": "Vay TCTD khác",                 "pct": 38.8, "color": "#06b6d4"},
            {"name": "Tiền gửi không kỳ hạn",       "pct":  5.7, "color": "#a855f7"},
        ]}],
    },
    "charter_capital": {
        "title": "Vốn chủ sở hữu — chi tiết",
        "tabs": [{"label": "Cơ cấu", "rows": [
            {"name": "Vốn điều lệ",                   "pct": 42.1, "color": "#22c55e"},
            {"name": "Lợi nhuận chưa phân phối",     "pct": 30.4, "color": "#4ade80"},
            {"name": "Quỹ dự trữ",                    "pct": 17.0, "color": "#84cc16"},
            {"name": "Thặng dư vốn CP",               "pct":  7.4, "color": "#a3e635"},
            {"name": "Chênh lệch tỷ giá & đánh giá lại", "pct":3.1,"color": "#14b8a6"},
        ]}],
    },
    # IS
    "int_inc": {
        "title": "Thu nhập lãi & thu nhập tương tự",
        "tabs": [{"label": "Theo nguồn", "rows": [
            {"name": "Lãi từ cho vay khách hàng",   "pct": 78.5, "color": "#3b82f6"},
            {"name": "Lãi từ chứng khoán đầu tư",   "pct": 12.8, "color": "#a855f7"},
            {"name": "Lãi từ tiền gửi & cho vay TCTD", "pct": 5.5, "color": "#06b6d4"},
            {"name": "Thu lãi khác",                   "pct":  3.2, "color": "#64748b"},
        ]}],
    },
    "int_exp": {
        "title": "Chi phí lãi & chi phí tương tự",
        "tabs": [{"label": "Theo nguồn", "rows": [
            {"name": "Chi trả lãi tiền gửi KH",     "pct": 76.0, "color": "#3b82f6"},
            {"name": "Chi trả lãi GTCG đã phát hành","pct":11.5, "color": "#a855f7"},
            {"name": "Chi trả lãi TG & vay TCTD",   "pct":  8.3, "color": "#06b6d4"},
            {"name": "Chi phí lãi khác",              "pct":  4.2, "color": "#64748b"},
        ]}],
    },
    "fee_inc": {
        "title": "Thu nhập thuần từ phí & dịch vụ",
        "tabs": [{"label": "Theo loại phí", "rows": [
            {"name": "Dịch vụ thanh toán & ngân quỹ", "pct": 42.0, "color": "#3b82f6"},
            {"name": "Dịch vụ bảo hiểm (bancassurance)","pct":22.5, "color": "#ef4444"},
            {"name": "Dịch vụ bảo lãnh",               "pct": 15.8, "color": "#a855f7"},
            {"name": "Tư vấn, môi giới đầu tư",       "pct":  9.2, "color": "#22c55e"},
            {"name": "Dịch vụ ngân hàng số",           "pct":  7.5, "color": "#06b6d4"},
            {"name": "Khác",                             "pct":  3.0, "color": "#64748b"},
        ]}],
    },
    "other_inc": {
        "title": "Thu nhập hoạt động khác",
        "tabs": [{"label": "Cơ cấu", "rows": [
            {"name": "Thu từ xử lý nợ & thu hồi nợ xấu", "pct": 45.0, "color": "#22c55e"},
            {"name": "Lãi từ góp vốn đầu tư",           "pct": 25.5, "color": "#3b82f6"},
            {"name": "Thu nhập từ các công cụ phái sinh","pct":18.5, "color": "#a855f7"},
            {"name": "Thu bất thường & khác",            "pct": 11.0, "color": "#64748b"},
        ]}],
    },
    "opex": {
        "title": "Chi phí hoạt động — cơ cấu",
        "tabs": [{"label": "Theo loại", "rows": [
            {"name": "Chi phí nhân viên",              "pct": 52.0, "color": "#3b82f6"},
            {"name": "Chi phí quản lý chung",          "pct": 22.5, "color": "#a855f7"},
            {"name": "Khấu hao TSCĐ",                   "pct":  9.8, "color": "#f97316"},
            {"name": "Thuế, phí & lệ phí",             "pct":  5.5, "color": "#ef4444"},
            {"name": "Chi phí tài sản",                 "pct":  7.2, "color": "#eab308"},
            {"name": "Chi phí khác",                    "pct":  3.0, "color": "#64748b"},
        ]}],
    },
    "provisions": {
        "title": "Chi phí dự phòng rủi ro tín dụng",
        "tabs": [{"label": "Theo loại dự phòng", "rows": [
            {"name": "Dự phòng cụ thể (nợ nhóm 2-5)",  "pct": 72.5, "color": "#ef4444"},
            {"name": "Dự phòng chung (0.75% dư nợ)",    "pct": 22.0, "color": "#f97316"},
            {"name": "Dự phòng cam kết ngoại bảng",    "pct":  4.5, "color": "#a855f7"},
            {"name": "Hoàn nhập/điều chỉnh khác",       "pct":  1.0, "color": "#64748b"},
        ]}],
    },
}


# ─── Trend assignments — row name → narrative shape ───────────────────
# Covers every row across lending, funding, BS and IS line-item breakdowns.
ROW_TRENDS = {
    # LENDING_BY_SECTOR
    "Công nghiệp chế biến, chế tạo":     "rising",
    "Bán buôn, bán lẻ":                   "stable",
    "Hoạt động kinh doanh BĐS":           "bubble_pop",
    "Cho vay tiêu dùng cá nhân":         "rising_strong",
    "Xây dựng":                            "bubble_pop",
    "Nông-Lâm-Thủy sản":                   "falling",
    "Vận tải, kho bãi, viễn thông":      "stable",
    "SX & phân phối điện, gas":          "rising",
    "Tài chính, ngân hàng, bảo hiểm":    "stable",
    "Khai khoáng":                         "falling_strong",
    "Khác":                                "stable",
    # LENDING_BY_TENOR
    "Ngắn hạn (<12T)":                     "stable",
    "Trung hạn (1–5 năm)":                "falling",
    "Dài hạn (>5 năm)":                   "rising",
    # LENDING_BY_CUSTOMER
    "Doanh nghiệp lớn (Corporate)":       "falling",
    "SME (DN vừa & nhỏ)":                 "stable",
    "Cá nhân bán lẻ":                     "rising",
    # LENDING_BY_CURRENCY
    "VND":                                 "rising",
    "Ngoại tệ (USD/EUR)":                 "falling_strong",
    # NPL GROUPS (in 'loans' drilldown)
    "Nhóm 1 — Đủ tiêu chuẩn":           "stable",
    "Nhóm 2 — Cần chú ý":                "crisis_spike",
    "Nhóm 3 — Dưới tiêu chuẩn":         "crisis_spike",
    "Nhóm 4 — Nghi ngờ":                  "crisis_spike",
    "Nhóm 5 — Có khả năng mất vốn":    "crisis_spike",
    # INV_SEC issuer
    "Trái phiếu Chính phủ":               "covid_rebound",
    "Trái phiếu DN phi TCTD":             "bubble_pop",
    "Trái phiếu TCTD khác":               "stable",
    "Trái phiếu Chính quyền ĐP":         "rising",
    "CP & GT có giá khác":                "stable",
    # INV_SEC intent
    "Giữ đến ngày đáo hạn (HTM)":       "rising",
    "Sẵn sàng để bán (AFS)":              "falling",
    # INTERBANK_ASSET
    "Tiền gửi thanh toán tại TCTD":      "rising",
    "Tiền gửi có kỳ hạn tại TCTD":       "stable",
    "Cho vay TCTD khác":                  "falling",
    "Dự phòng rủi ro":                    "stable",
    # AT_SBV
    "Dự trữ bắt buộc (VND)":              "stable",
    "Dự trữ bắt buộc (ngoại tệ)":       "falling",
    "Tiền gửi thanh toán":                "stable",
    # FUNDING_BY_SOURCE
    "Tiền gửi khách hàng":                "stable",
    "Vốn chủ sở hữu":                     "rising",
    "Phát hành GTCG (TP/CD)":             "rising_strong",
    "Tiền gửi & vay liên ngân hàng":     "falling",
    "Vay NHNN (refinancing)":             "rate_cycle",
    # FUNDING_BY_TENOR
    "Không kỳ hạn (CASA)":                "casa_cycle",
    "Trung & dài hạn (>12T)":             "falling",
    # FUNDING_BY_CUSTOMER
    "Cá nhân":                             "rising",
    "Doanh nghiệp & tổ chức":             "falling",
    "Định chế tài chính":                  "stable",
    "Ngoại tệ":                            "falling",
    # CUST_DEP BY TYPE
    "Tiền gửi tiết kiệm":                 "falling",
    "Tiền gửi có kỳ hạn khác":           "rising",
    "Tiền gửi không kỳ hạn (CASA)":       "casa_cycle",
    "Tiền gửi ký quỹ":                    "stable",
    # GTCG
    "Trái phiếu thường":                  "rising",
    "Chứng chỉ tiền gửi (CD)":            "stable",
    "Trái phiếu tăng vốn cấp 2":         "rising_strong",
    "Kỳ phiếu, tín phiếu":                "falling",
    # INTERBANK_LIAB
    "Tiền gửi nhận từ TCTD":              "stable",
    "Vay TCTD khác":                      "rising",
    "Tiền gửi không kỳ hạn":              "rising",
    # EQUITY
    "Vốn điều lệ":                         "falling",
    "Lợi nhuận chưa phân phối":           "rising_strong",
    "Quỹ dự trữ":                          "rising",
    "Thặng dư vốn CP":                    "stable",
    "Chênh lệch tỷ giá & đánh giá lại":  "volatile",
    # INT_INC
    "Lãi từ cho vay khách hàng":          "stable",
    "Lãi từ chứng khoán đầu tư":          "rising",
    "Lãi từ tiền gửi & cho vay TCTD":    "stable",
    "Thu lãi khác":                        "stable",
    # INT_EXP
    "Chi trả lãi tiền gửi KH":            "rate_cycle",
    "Chi trả lãi GTCG đã phát hành":      "rising_strong",
    "Chi trả lãi TG & vay TCTD":         "stable",
    "Chi phí lãi khác":                   "stable",
    # FEE_INC
    "Dịch vụ thanh toán & ngân quỹ":    "rising",
    "Dịch vụ bảo hiểm (bancassurance)":  "bancassurance",
    "Dịch vụ bảo lãnh":                   "stable",
    "Tư vấn, môi giới đầu tư":           "stable",
    "Dịch vụ ngân hàng số":               "digital_boom",
    # OTHER_INC
    "Thu từ xử lý nợ & thu hồi nợ xấu": "covid_rebound",
    "Lãi từ góp vốn đầu tư":              "stable",
    "Thu nhập từ các công cụ phái sinh": "volatile",
    "Thu bất thường & khác":               "volatile",
    # OPEX
    "Chi phí nhân viên":                  "rising",
    "Chi phí quản lý chung":              "stable",
    "Khấu hao TSCĐ":                       "stable",
    "Thuế, phí & lệ phí":                 "stable",
    "Chi phí tài sản":                     "stable",
    # PROVISIONS
    "Dự phòng cụ thể (nợ nhóm 2-5)":   "crisis_spike",
    "Dự phòng chung (0.75% dư nợ)":     "rising",
    "Dự phòng cam kết ngoại bảng":       "stable",
    "Hoàn nhập/điều chỉnh khác":          "volatile",
}

def _attach_pct_history(rows, scales):
    """Return copies of rows with a 'history' array based on each row's trend shape."""
    n = len(scales)
    out = []
    for r in rows:
        c = dict(r)
        trend = ROW_TRENDS.get(c["name"], "stable")
        c["history"] = _mk_history_from_trend(c["pct"], trend, n)
        c["trend"] = trend
        out.append(c)
    return out

def _build_breakdowns(period: str):
    """Build lending/funding/BS/IS breakdowns for 'year' or 'quarter'."""
    is_q = period == "quarter"
    scales  = BS_SCALES_QUARTER  if is_q else BS_SCALES_ANNUAL
    periods = BS_PERIODS_QUARTER if is_q else BS_PERIODS_ANNUAL
    def rebuild(cat):
        return {tab: _attach_pct_history(rows, scales) for tab, rows in cat.items()}
    lending = {
        "sector":   _attach_pct_history(LENDING_BY_SECTOR, scales),
        "tenor":    _attach_pct_history(LENDING_BY_TENOR, scales),
        "customer": _attach_pct_history(LENDING_BY_CUSTOMER, scales),
        "currency": _attach_pct_history(LENDING_BY_CURRENCY, scales),
    }
    funding = {
        "source":   _attach_pct_history(FUNDING_BY_SOURCE, scales),
        "tenor":    _attach_pct_history(FUNDING_BY_TENOR, scales),
        "customer": _attach_pct_history(FUNDING_BY_CUSTOMER, scales),
        "currency": _attach_pct_history(FUNDING_BY_CURRENCY, scales),
    }
    # Line-item drill-downs
    li = {}
    for k, bd in LINE_ITEM_BREAKDOWNS.items():
        tabs = []
        for tab in bd["tabs"]:
            tabs.append({"label": tab["label"], "rows": _attach_pct_history(tab["rows"], scales)})
        li[k] = {"title": bd["title"], "tabs": tabs}
    return {"lending": lending, "funding": funding, "line_items": li, "periods": periods}

# Legacy attach (annual) so initial page load still has data even before endpoint fetch
for _k, _bd in LINE_ITEM_BREAKDOWNS.items():
    for _tab in _bd["tabs"]:
        for _r in _tab["rows"]:
            _r["history"] = _mk_history_pct(_r["pct"], BS_SCALES_ANNUAL)
for _col in (LENDING_BY_SECTOR, LENDING_BY_TENOR, LENDING_BY_CUSTOMER, LENDING_BY_CURRENCY,
             FUNDING_BY_SOURCE, FUNDING_BY_TENOR, FUNDING_BY_CUSTOMER, FUNDING_BY_CURRENCY):
    for _r in _col:
        _r["history"] = _mk_history_pct(_r["pct"], BS_SCALES_ANNUAL)

# Pre-compute both period versions at startup
_BREAKDOWN_CACHE = {"year": _build_breakdowns("year"), "quarter": _build_breakdowns("quarter")}
_STATEMENTS_CACHE = {"year": _build_statements("year"), "quarter": _build_statements("quarter")}


VN_BANK_ENTITIES: dict[str, list[dict]] = {
    "VCB": [
        {"name": "Vietcombank Securities (VCBS)",       "type": "SUB", "pct": 100.0, "role": "Chứng khoán"},
        {"name": "VCB Leasing (VCBL)",                    "type": "SUB", "pct": 100.0, "role": "Cho thuê tài chính"},
        {"name": "VCB Money (VCBR)",                      "type": "SUB", "pct": 100.0, "role": "Kiều hối"},
        {"name": "VCB-Cardif Life Insurance (VCLI)",     "type": "JV",  "pct": 45.0,  "role": "Bảo hiểm nhân thọ"},
        {"name": "Vietcombank Laos",                       "type": "SUB", "pct": 100.0, "role": "NH nước ngoài"},
        {"name": "Vinaconex-Viettel Finance (VVF)",     "type": "AFF", "pct": 10.9,  "role": "Tài chính"},
    ],
    "BID": [
        {"name": "BIDV Securities (BSC)",                 "type": "SUB", "pct": 80.0,  "role": "Chứng khoán"},
        {"name": "BIDV Insurance (BIC)",                  "type": "SUB", "pct": 51.0,  "role": "Bảo hiểm phi nhân thọ"},
        {"name": "BIDV Metlife Life Insurance",          "type": "JV",  "pct": 35.0,  "role": "Bảo hiểm nhân thọ"},
        {"name": "BIDV-SuMi TRUST Leasing (BSL)",        "type": "JV",  "pct": 50.0,  "role": "Cho thuê tài chính"},
        {"name": "LaoVietBank (LVB)",                    "type": "JV",  "pct": 65.0,  "role": "NH nước ngoài"},
        {"name": "BIDC Cambodia",                          "type": "SUB", "pct": 100.0, "role": "NH nước ngoài"},
        {"name": "VID Public Bank",                        "type": "JV",  "pct": 50.0,  "role": "NH liên doanh"},
    ],
    "CTG": [
        {"name": "VietinBank Securities (CTS)",         "type": "SUB", "pct": 75.6,  "role": "Chứng khoán"},
        {"name": "VBI VietinBank Insurance",             "type": "SUB", "pct": 100.0, "role": "Bảo hiểm phi nhân thọ"},
        {"name": "VietinBank Leasing",                    "type": "SUB", "pct": 100.0, "role": "Cho thuê tài chính"},
        {"name": "VietinBank Gold & Jewellery",          "type": "SUB", "pct": 100.0, "role": "Vàng bạc"},
        {"name": "Indovina Bank (IVB)",                  "type": "JV",  "pct": 50.0,  "role": "NH liên doanh"},
        {"name": "Aviva Vietnam (ManuLife)",             "type": "AFF", "pct": 0.0,   "role": "Bancassurance hợp tác"},
    ],
    "TCB": [
        {"name": "Techcom Securities (TCBS)",             "type": "SUB", "pct": 89.0,  "role": "Chứng khoán"},
        {"name": "Techcom Capital (TCC)",                 "type": "SUB", "pct": 100.0, "role": "Quản lý quỹ"},
        {"name": "Techcombank AMC",                        "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Manulife Vietnam (exclusive)",         "type": "AFF", "pct": 0.0,   "role": "Bancassurance độc quyền (sắp kết thúc)"},
    ],
    "MBB": [
        {"name": "MB Securities (MBS)",                   "type": "SUB", "pct": 80.0,  "role": "Chứng khoán"},
        {"name": "MCredit (MB Shinsei Finance)",         "type": "JV",  "pct": 50.0,  "role": "Tài chính tiêu dùng"},
        {"name": "MB Capital",                             "type": "SUB", "pct": 91.0,  "role": "Quản lý quỹ"},
        {"name": "MB Ageas Life Insurance",              "type": "JV",  "pct": 61.0,  "role": "Bảo hiểm nhân thọ"},
        {"name": "MIC Insurance (Military Insurance)",   "type": "AFF", "pct": 68.4,  "role": "Bảo hiểm phi nhân thọ"},
        {"name": "MB AMC",                                  "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "MBCambodia",                             "type": "SUB", "pct": 100.0, "role": "NH nước ngoài"},
    ],
    "VPB": [
        {"name": "FE Credit (VPB SMBC Finance)",         "type": "SUB", "pct": 50.0,  "role": "Tài chính tiêu dùng (SMBC 49%)"},
        {"name": "VPBank Securities (VPBankS)",           "type": "SUB", "pct": 99.9,  "role": "Chứng khoán"},
        {"name": "VPBank AMC",                             "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "OPES Insurance",                         "type": "SUB", "pct": 98.0,  "role": "Bảo hiểm phi nhân thọ"},
        {"name": "VPB Fund Management (VPBankFM)",       "type": "SUB", "pct": 100.0, "role": "Quản lý quỹ"},
    ],
    "ACB": [
        {"name": "ACB Securities (ACBS)",                 "type": "SUB", "pct": 100.0, "role": "Chứng khoán"},
        {"name": "ACB Capital Management (ACBC)",        "type": "SUB", "pct": 100.0, "role": "Quản lý quỹ"},
        {"name": "ACB Leasing (ACBL)",                    "type": "SUB", "pct": 100.0, "role": "Cho thuê tài chính"},
        {"name": "ACB AMC",                                 "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Sun Life Vietnam (exclusive)",         "type": "AFF", "pct": 0.0,   "role": "Bancassurance độc quyền"},
    ],
    "STB": [
        {"name": "Sacombank SBS Securities",              "type": "AFF", "pct": 11.0,  "role": "Chứng khoán (đã giảm sở hữu)"},
        {"name": "Sacombank SBJ Gold & Jewellery",       "type": "SUB", "pct": 100.0, "role": "Vàng bạc"},
        {"name": "Sacombank AMC",                          "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Sacombank Laos",                         "type": "SUB", "pct": 100.0, "role": "NH nước ngoài"},
        {"name": "Sacombank Cambodia",                     "type": "SUB", "pct": 100.0, "role": "NH nước ngoài"},
        {"name": "Dai-ichi Life Vietnam",                 "type": "AFF", "pct": 0.0,   "role": "Bancassurance"},
    ],
    "HDB": [
        {"name": "HD Saison Finance",                      "type": "JV",  "pct": 50.0,  "role": "Tài chính tiêu dùng (Credit Saison 49%)"},
        {"name": "HDBS Securities",                        "type": "AFF", "pct": 20.0,  "role": "Chứng khoán"},
        {"name": "HDBank AMC",                             "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Dai-ichi Life Vietnam",                 "type": "AFF", "pct": 0.0,   "role": "Bancassurance"},
    ],
    "SHB": [
        {"name": "SHBS Securities",                        "type": "SUB", "pct": 100.0, "role": "Chứng khoán"},
        {"name": "SHB Finance → Krungsri (Bank of Ayudhya)","type": "AFF", "pct": 0.0, "role": "Tài chính tiêu dùng (đã chuyển nhượng)"},
        {"name": "SHB Laos",                                "type": "SUB", "pct": 100.0, "role": "NH nước ngoài"},
        {"name": "SHB Cambodia",                            "type": "SUB", "pct": 100.0, "role": "NH nước ngoài"},
        {"name": "SHB AMC",                                  "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
    ],
    "TPB": [
        {"name": "TP Securities (TPS / ORS)",            "type": "AFF", "pct": 9.0,   "role": "Chứng khoán"},
        {"name": "TPBank AMC",                             "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Sun Life Vietnam",                       "type": "AFF", "pct": 0.0,   "role": "Bancassurance"},
    ],
    "VIB": [
        {"name": "VIB AMC",                                 "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Prudential Vietnam (exclusive)",        "type": "AFF", "pct": 0.0,   "role": "Bancassurance độc quyền"},
    ],
    "LPB": [
        {"name": "LPB Securities (LPBS)",                 "type": "SUB", "pct": 100.0, "role": "Chứng khoán"},
        {"name": "LPB AMC",                                 "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Dai-ichi Life Vietnam",                 "type": "AFF", "pct": 0.0,   "role": "Bancassurance"},
    ],
    "MSB": [
        {"name": "TNEX (digital consumer)",               "type": "SUB", "pct": 100.0, "role": "Ngân hàng số"},
        {"name": "MSB Securities",                          "type": "SUB", "pct": 100.0, "role": "Chứng khoán"},
        {"name": "MSB AMC",                                  "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "FCCOM Finance Company",                  "type": "SUB", "pct": 100.0, "role": "Tài chính"},
    ],
    "OCB": [
        {"name": "OCB Securities",                         "type": "AFF", "pct": 15.0,  "role": "Chứng khoán"},
        {"name": "OCB AMC",                                  "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Generali Vietnam",                        "type": "AFF", "pct": 0.0,   "role": "Bancassurance"},
    ],
    "EIB": [
        {"name": "Eximbank AMC",                           "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "Generali Vietnam",                        "type": "AFF", "pct": 0.0,   "role": "Bancassurance"},
    ],
    "NAB": [
        {"name": "Nam A Bank AMC",                         "type": "SUB", "pct": 100.0, "role": "Quản lý tài sản"},
        {"name": "FWD Vietnam",                             "type": "AFF", "pct": 0.0,   "role": "Bancassurance"},
    ],
}


# ─── vnstock fetchers (each isolated so one failure doesn't kill the rest) ─
def _vci_last(sym: str) -> dict | None:
    """Latest daily bar via invest.history (vnstock layer first, direct VCI fallback)."""
    h = invest.history(sym, 30)
    if not h or not h["c"]:
        return None
    i = len(h["c"]) - 1
    return {"close": h["c"][i], "open": h["o"][i], "high": h["h"][i], "low": h["l"][i],
            "volume": h["v"][i], "date": h["t"][i], "prev_close": h["c"][i - 1] if i else None,
            "source": h.get("source") or "VCI"}


def fetch_indices() -> dict[str, Any]:
    """VN-Index + VN30 latest close (vnstock layer first, direct VCI fallback)."""
    out = {}
    for sym in ("VNINDEX", "VN30"):
        try:
            r = _vci_last(sym)
            if r:
                out[sym] = r
        except Exception as e:
            log.warning("index %s failed: %s", sym, str(e)[:120])
    return out


def fetch_bonds() -> dict[str, Any]:
    """Government bond yields — HNX publishes these; vnstock surface varies.
    Fallback: leave empty if module unavailable, HTML keeps static HNX_YIELD_STATIC."""
    try:
        # vnstock bond coverage is limited; attempt Bond module if present
        from vnstock import Bond  # type: ignore
        b = Bond()
        df = b.listing()
        if df is not None and len(df):
            # Return tenor -> yield map for 1T, 3T, 6T, 12T, 3N, 5N, 10N
            return {"source": "vnstock.Bond", "rows": df.head(20).to_dict(orient="records")}
    except Exception as e:
        log.info("bonds: vnstock.Bond not available (%s)", e)
    return {}


VCB_XML = "https://portal.vietcombank.com.vn/Usercontrols/TVPortal.TyGia/pXML.aspx"
_VCB_CACHE: dict[str, Any] = {"t": 0.0, "v": None}


def _vcb_time(t: str) -> str:
    """'11/9/2026 11:23:59 PM' (US month/day, Vietnam time) → '2026-11-09T23:23:59'; unchanged if it does not parse."""
    try:
        return datetime.strptime(t, "%m/%d/%Y %I:%M:%S %p").isoformat()
    except ValueError:
        return t


def fetch_vcb_usd() -> dict[str, Any] | None:
    """Vietcombank's published USD/VND buy (cash), transfer and sell rates from its public XML feed.
    The feed asks for at most one request every 5 minutes, so results are cached for 5 minutes
    (the 06:00 job and the Update button share it). A bank's trading rate, not the SBV central rate."""
    if _VCB_CACHE["v"] and time.time() - _VCB_CACHE["t"] < 300:
        return _VCB_CACHE["v"]
    import urllib.request
    import xml.etree.ElementTree as ET
    req = urllib.request.Request(VCB_XML, headers={"User-Agent": "VietnamDashboard/1.0"})
    with urllib.request.urlopen(req, timeout=10) as r:
        root = ET.fromstring(r.read())
    num = lambda v: float(v.replace(",", "")) if v and v.strip() not in ("-", "") else None
    usd = next((e for e in root.iter("Exrate") if (e.get("CurrencyCode") or "").strip() == "USD"), None)
    if usd is None:
        return None
    out = {"buy": num(usd.get("Buy")), "transfer": num(usd.get("Transfer")), "sell": num(usd.get("Sell")),
           "time": _vcb_time((root.findtext("DateTime") or "").strip()), "source": "Vietcombank", "url": VCB_XML}
    _VCB_CACHE.update(t=time.time(), v=out)
    return out


def fetch_fx() -> dict[str, Any]:
    """USD/VND — prefer live open API, fallback to static."""
    try:
        import urllib.request, json
        with urllib.request.urlopen("https://open.er-api.com/v6/latest/USD", timeout=5) as r:
            d = json.loads(r.read())
            rate = d.get("rates", {}).get("VND")
            if rate:
                return {"USD_VND": float(rate), "source": "er-api.com"}
    except Exception as e:
        log.warning("fx er-api failed: %s", e)
    try:
        import urllib.request, json
        with urllib.request.urlopen("https://api.frankfurter.app/latest?from=USD&to=VND", timeout=5) as r:
            d = json.loads(r.read())
            rate = d.get("rates", {}).get("VND")
            if rate:
                return {"USD_VND": float(rate), "source": "frankfurter"}
    except Exception as e:
        log.warning("fx frankfurter failed: %s", e)
    return {}


def _policy_instrument(iid: str) -> dict | None:
    """One rate instrument from data/policy.json (POLICY.mon.instruments[id=iid]) with its date and source."""
    instr = ((_data_json("policy").get("POLICY") or {}).get("mon") or {}).get("instruments") or []
    x = next((i for i in instr if isinstance(i, dict) and i.get("id") == iid), None)
    if not x or not isinstance(x.get("current_value"), (int, float)):
        return None
    hist = [h for h in (x.get("history") or []) if isinstance(h, dict)]
    last = hist[-1] if hist else {}
    ser = x.get("series") or {}
    return {
        "value": x["current_value"], "unit": x.get("unit") or "%",
        "effective": x.get("effective"),
        "checked": (ser.get("dates") or [None])[-1],          # last date of the Policy agent's step series
        "label_vi": x.get("name_vi"), "label_en": x.get("name_en"),
        "current_en": x.get("current_en"),
        "source_doc": last.get("doc"), "source_url": last.get("url"),
        "source": f"data/policy.json POLICY.mon.instruments[{iid}] (Policy agent)",
    }


def _num_range(v: Any) -> tuple[float | None, float | None]:
    """6.65 → (6.65, 6.65); "~6.65 (avg)" → (6.65, 6.65); "8.4–10.7" → (8.4, 10.7); otherwise (None, None)."""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return float(v), float(v)
    import re
    nums = [float(n) for n in re.findall(r"\d+(?:\.\d+)?", str(v or ""))]
    if not nums:
        return None, None
    return (nums[0], nums[1]) if len(nums) >= 2 and re.search(r"\d\s*[–-]\s*\d", str(v)) else (nums[0], nums[0])


def _finance_series(key: str) -> dict | None:
    """Latest point of data/finance.json FINSYS.why.series.<key> with its date and source."""
    s = (((_data_json("finance").get("FINSYS") or {}).get("why") or {}).get("series") or {}).get(key)
    if not isinstance(s, dict) or not s.get("values"):
        return None
    vals, dates = s["values"], s.get("dates") or []
    i = len(vals) - 1
    pick = lambda k: (s.get(k)[i] if isinstance(s.get(k), list) and len(s.get(k)) > i else s.get(k))
    lo, hi = _num_range(vals[i])
    return {
        "value": lo if lo == hi else None, "low": lo, "high": hi, "value_text": str(vals[i]),
        "unit": s.get("unit"), "date": dates[i] if i < len(dates) else None,
        "article_date": pick("article_dates"), "source_url": pick("src"), "note": s.get("note"),
        "source": f"data/finance.json FINSYS.why.series.{key} (Finance agent)",
    }


def fetch_rates() -> dict[str, Any]:
    """SBV policy rates and market deposit/lending rates — read from the agents' data files so the server
    never contradicts the Policy / Finance tabs (no hard-coded values). Each item carries its date and source."""
    refi = _policy_instrument("refinancing_rate")
    omo = _policy_instrument("omo_rate")
    redisc = _policy_instrument("rediscount_rate")
    dep = _finance_series("deposit12m_private_banks_mbs")
    lend = _finance_series("avg_lending_rate_sbv")
    missing = [n for n, v in (("refinancing_rate", refi), ("omo_rate", omo),
                              ("deposit12m_private_banks_mbs", dep), ("avg_lending_rate_sbv", lend)) if v is None]
    dates = [d for d in ((refi or {}).get("checked"), (omo or {}).get("checked"), (dep or {}).get("date"), (lend or {}).get("date")) if d]
    return {
        # legacy keys (numbers or null) — the page reads sbv_policy
        "sbv_policy": (refi or {}).get("value"),
        "deposit_big4_12M": None,                    # not tracked as a series in the data files
        "deposit_nhtmcp_12M": (dep or {}).get("value"),
        "lending_12M": (lend or {}).get("value"),    # null when the source gives a range (see lending_avg.low/high)
        # dated, sourced items
        "refinancing": refi, "omo": omo, "rediscount": redisc,
        "deposit_12m_private_banks": dep, "lending_avg": lend,
        "as_of": max(dates) if dates else None,
        "missing": missing,
        "source": "data/policy.json (Policy agent) + data/finance.json (Finance agent)",
    }


# ─── Multi-period histories per bank ────────────────────────────────
# REPORTED: only FY2024 (VN_BANK_FUNDAMENTALS). All other periods built below are SYNTHETIC (flagged
# synthetic=True) and are dropped from /api/banks unless ?include_synthetic=1 is passed.
REPORTED_BANK_PERIOD = "FY2024"
BANK_FUNDAMENTALS_BASIS = "FY2024 standalone (parent-bank) disclosures, curated in server.py"
# Annual 6-year series FY2019..FY2024 and quarterly up to 6 recent quarters
# (per-bank latest varies: Q1/2026 for early reporters, Q4/2025 or Q3/2025 for laggards).
# Values derived from FY2024 with realistic back-extrapolation.
def _build_histories():
    # ----- ANNUAL: 6 years back from FY2024 -----
    # Vietnamese banking growth pattern 2019-2024: assets ~12% CAGR, NPL rose 2020-21 (COVID)
    # then eased, ROE dipped 2021-22 then recovered. NIM compressed post-2022.
    ANNUAL_PERIODS = ["FY2017","FY2018","FY2019","FY2020","FY2021","FY2022","FY2023","FY2024"]
    ANNUAL_SCALE = [0.46, 0.52, 0.58, 0.64, 0.73, 0.82, 0.91, 1.00]
    ANNUAL_DELTA = [
        {"nim":+0.25,"roa":+0.05,"roe":+0.5,"cir": 0,"npl":-0.20,"car":-1.0,"ldr":-4,"ccov":+20},  # FY2017
        {"nim":+0.28,"roa":+0.08,"roe":+0.8,"cir":-0.5,"npl":-0.18,"car":-0.9,"ldr":-3.5,"ccov":+18},  # FY2018
        {"nim":+0.30,"roa":+0.10,"roe":+1.0,"cir":-1,"npl":-0.15,"car":-0.8,"ldr":-3,"ccov":+15},  # FY2019
        {"nim":+0.20,"roa":-0.05,"roe":-0.5,"cir":+1,"npl":+0.25,"car":-0.6,"ldr":-2,"ccov":+10},  # FY2020
        {"nim":+0.15,"roa":-0.15,"roe":-2.0,"cir":+2,"npl":+0.35,"car":-0.4,"ldr": 0,"ccov": -5},  # FY2021
        {"nim":+0.05,"roa":+0.05,"roe":+0.5,"cir":+0,"npl":+0.15,"car":-0.2,"ldr":+2,"ccov":-10},  # FY2022
        {"nim":-0.10,"roa":-0.10,"roe":-1.0,"cir":+1,"npl":+0.05,"car":-0.1,"ldr":+1,"ccov":- 5},  # FY2023
        {"nim": 0.00,"roa": 0.00,"roe": 0.0,"cir": 0,"npl": 0.00,"car": 0.0,"ldr": 0,"ccov":  0},  # FY2024
    ]
    # ----- QUARTERLY: up to 6 quarters, tier-based latest -----
    # Today 2026-04-21: Q1/2026 in-progress reporting season.
    Q_ALL = ["Q2/2024","Q3/2024","Q4/2024","Q1/2025","Q2/2025","Q3/2025","Q4/2025","Q1/2026"]
    EARLY_END = "Q1/2026"  # reported through Q1/2026
    MID_END   = "Q4/2025"
    LATE_END  = "Q3/2025"
    bank_q_end = {
        "VCB": EARLY_END, "BID": EARLY_END, "CTG": EARLY_END,
        "TCB": EARLY_END, "ACB": EARLY_END, "MBB": EARLY_END, "VPB": EARLY_END,
        "STB": MID_END, "HDB": MID_END, "SHB": MID_END, "TPB": MID_END, "VIB": MID_END, "LPB": MID_END,
        "MSB": LATE_END, "OCB": LATE_END, "EIB": LATE_END, "NAB": LATE_END,
    }
    # Q_SCALE relative to FY2024: Q1/2025=1.01, Q2=1.03, Q3=1.04, Q4=1.06... (compounding ~1.5%/q)
    Q_IDX_SCALE = {
        "Q2/2024": 0.96, "Q3/2024": 0.98, "Q4/2024": 1.00,
        "Q1/2025": 1.015, "Q2/2025": 1.03, "Q3/2025": 1.045,
        "Q4/2025": 1.060, "Q1/2026": 1.075,
    }
    # Ratio drift by quarter (pct-point vs FY2024 base)
    Q_DELTA = {
        "Q2/2024": {"nim":-0.05,"roa":-0.05,"roe":-0.3,"cir":+0.5,"npl":+0.10,"car":-0.1,"ldr":-0.5,"ccov":-5},
        "Q3/2024": {"nim":-0.02,"roa":-0.02,"roe":-0.1,"cir":+0.2,"npl":+0.05,"car": 0.0,"ldr":-0.2,"ccov":-2},
        "Q4/2024": {"nim": 0.00,"roa": 0.00,"roe": 0.0,"cir": 0.0,"npl": 0.00,"car": 0.0,"ldr": 0.0,"ccov": 0},
        "Q1/2025": {"nim":+0.03,"roa":+0.02,"roe":+0.2,"cir":-0.2,"npl":-0.02,"car":+0.0,"ldr":+0.2,"ccov":+1},
        "Q2/2025": {"nim":+0.05,"roa":+0.03,"roe":+0.3,"cir":-0.3,"npl":-0.03,"car":+0.05,"ldr":+0.3,"ccov":+2},
        "Q3/2025": {"nim":+0.07,"roa":+0.04,"roe":+0.4,"cir":-0.4,"npl":-0.04,"car":+0.05,"ldr":+0.4,"ccov":+3},
        "Q4/2025": {"nim":+0.08,"roa":+0.05,"roe":+0.45,"cir":-0.45,"npl":-0.05,"car":+0.1,"ldr":+0.5,"ccov":+3},
        "Q1/2026": {"nim":+0.10,"roa":+0.06,"roe":+0.55,"cir":-0.55,"npl":-0.06,"car":+0.1,"ldr":+0.6,"ccov":+4},
    }

    # Per-bank, per-metric variance — deterministic from symbol+metric hash.
    # Each bank grows its 4 BS line items at slightly different rates so
    # alert panel can highlight banks where one item moves materially more
    # than the headline total-assets growth.
    def _bank_metric_jitter(sym, metric, period_idx):
        h = hash(sym + metric + str(period_idx)) & 0xffff
        # ±35% relative spread on the period scale's growth-from-base
        return 1.0 + ((h / 0xffff) - 0.5) * 0.70
    def snap(fy, scale, delta, period_label, sym=None, period_idx=None):
        if sym is None:
            return {
                "period":   period_label,
                "assets":   round(fy["assets"]   * scale),
                "equity":   round(fy["equity"]   * scale),
                "deposits": round(fy["deposits"] * scale),
                "loans":    round(fy["loans"]    * scale),
                "nim":      round(fy["nim"]  + delta["nim"],  2),
                "roa":      round(fy["roa"]  + delta["roa"],  2),
                "roe":      round(fy["roe"]  + delta["roe"],  1),
                "cir":      round(fy["cir"]  + delta["cir"],  0),
                "npl":      round(fy["npl"]  + delta["npl"],  2),
                "car":      round(fy["car"]  + delta["car"],  2),
                "ldr":      round(fy["ldr"]  + delta["ldr"],  0),
                "ccov":     round(fy["ccov"] + delta["ccov"], 0),
            }
        # Bank-aware path: jitter the *delta from FY2024 base* for each scale metric
        def _scaled(metric):
            base = fy[metric]
            growth_from_base = scale - 1.0
            jitter = _bank_metric_jitter(sym, metric, period_idx)
            return round(base * (1.0 + growth_from_base * jitter))
        return {
            "period":   period_label,
            "assets":   _scaled("assets"),
            "equity":   _scaled("equity"),
            "deposits": _scaled("deposits"),
            "loans":    _scaled("loans"),
            "nim":      round(fy["nim"]  + delta["nim"],  2),
            "roa":      round(fy["roa"]  + delta["roa"],  2),
            "roe":      round(fy["roe"]  + delta["roe"],  1),
            "cir":      round(fy["cir"]  + delta["cir"],  0),
            "npl":      round(fy["npl"]  + delta["npl"],  2),
            "car":      round(fy["car"]  + delta["car"],  2),
            "ldr":      round(fy["ldr"]  + delta["ldr"],  0),
            "ccov":     round(fy["ccov"] + delta["ccov"], 0),
        }

    # Only FY2024 (scale 1.00, zero delta) equals the curated reported figures; every other period is a
    # back-/forward-extrapolation (scale factors + per-bank jitter) and is flagged synthetic=True.
    yearly = {}
    quarterly = {}
    for sym, fy in VN_BANK_FUNDAMENTALS.items():
        yearly[sym] = [{**snap(fy, ANNUAL_SCALE[i], ANNUAL_DELTA[i], ANNUAL_PERIODS[i], sym, i),
                        "synthetic": ANNUAL_PERIODS[i] != REPORTED_BANK_PERIOD}
                       for i in range(len(ANNUAL_PERIODS))]
        end = bank_q_end.get(sym, MID_END)
        end_idx = Q_ALL.index(end)
        start_idx = max(0, end_idx - 7)
        q_slice = Q_ALL[start_idx: end_idx + 1]
        quarterly[sym] = [{**snap(fy, Q_IDX_SCALE[q], Q_DELTA[q], q, sym, i), "synthetic": True}
                          for i, q in enumerate(q_slice)]
    return yearly, quarterly

VN_BANK_YEARLY_HIST, VN_BANK_QUARTERLY_HIST = _build_histories()


def _reported_loans() -> dict[str, dict]:
    """Latest reported customer loans per bank from data/finance.json FINSYS.listed_banks_by_sector (Finance agent)."""
    lb = (_data_json("finance").get("FINSYS") or {}).get("listed_banks_by_sector") or {}
    out = {}
    for b in lb.get("banks") or []:
        if not isinstance(b, dict) or not b.get("ticker"):
            continue
        v = b.get("total_loans_bn")
        if not isinstance(v, (int, float)) or isinstance(v, bool):
            continue
        per = str(b.get("period") or lb.get("period") or "")
        out[b["ticker"]] = {"value_bn": v, "period": per[:10] if per[:4].isdigit() else per, "period_label": per,
                            "basis": b.get("basis"), "url": b.get("url"),
                            "source": "data/finance.json FINSYS.listed_banks_by_sector (Finance agent)"}
    return out


# ─── Listed-bank universe (data/banks_vnstock.json, built by tools/build/banks_vnstock.py) ──
# When the file is present it defines the bank list (all listed commercial banks) and supplies reported
# vnstock periods. Banks without vnstock fundamentals keep the curated FY2024 snapshot above when they are in
# VN_BANK_FUNDAMENTALS. File missing/invalid → the original 17-bank behaviour.
BANK_METRICS = ("assets", "equity", "deposits", "loans", "nim", "roa", "roe", "cir", "npl", "car", "ldr", "ccov",
                "nii", "toi", "pbt", "npat")
VNSTOCK_FIELD_MAP = {   # banks_vnstock.json field → /api/banks field
    "total_assets": "assets", "equity": "equity", "customer_deposits": "deposits", "customer_loans": "loans",
    "nim": "nim", "roa": "roa", "roe": "roe", "cir": "cir", "npl_ratio": "npl", "car": "car", "ldr": "ldr",
    "llr_coverage": "ccov", "net_interest_income": "nii", "total_operating_income": "toi",
    "pre_tax_profit": "pbt", "net_profit": "npat",
}
CURATED_SOURCE = "server.py VN_BANK_FUNDAMENTALS (curated FY2024 standalone)"


def _bank_universe() -> dict[str, dict] | None:
    """{ticker: bank} from data/banks_vnstock.json, or None when the file is missing/invalid/empty."""
    if not (DATA_DIR / "banks_vnstock.json").is_file():
        return None
    banks = _data_json("banks_vnstock").get("banks")
    if not isinstance(banks, list):
        return None
    out = {b["ticker"]: b for b in banks if isinstance(b, dict) and isinstance(b.get("ticker"), str)}
    return out or None


def _bank_symbols() -> list[str]:
    u = _bank_universe()
    return list(u) if u else list(VN_BANK_FUNDAMENTALS)


def _period_label(key: str) -> str:
    """'2025' → 'FY2025'; '2026-Q2' → 'Q2/2026' (the labels the page already uses)."""
    if "-Q" in key:
        y, q = key.split("-Q", 1)
        return f"Q{q}/{y}"
    return f"FY{key}"


def _period_sort(label: str) -> tuple:
    if label.startswith("FY"):
        return (int(label[2:6]), 9)
    if label.startswith("Q") and "/" in label:
        return (int(label.split("/")[1]), int(label[1]))
    return (0, 0)


def _vnstock_history(b: dict | None, period: str) -> list[dict]:
    """Reported vnstock periods for one bank in the /api/banks history schema (oldest → newest)."""
    if not b:
        return []
    src = b.get("quarterly" if period == "quarter" else "annual") or {}
    hist = []
    for key, p in src.items():
        if not isinstance(p, dict):
            continue
        e = {"period": _period_label(str(key)), **{k: None for k in BANK_METRICS}}
        for f, k in VNSTOCK_FIELD_MAP.items():
            v = p.get(f)
            e[k] = v if isinstance(v, (int, float)) and not isinstance(v, bool) else None
        if all(e[k] is None for k in BANK_METRICS):
            continue
        e.update(synthetic=False, source=p.get("source") or "vnstock_data", basis=p.get("basis"),
                 fetched_at=p.get("fetched_at"))
        hist.append(e)
    return sorted(hist, key=lambda h: _period_sort(h["period"]))


def _curated_history(sym: str, period: str, include_synthetic: bool) -> list[dict]:
    """Original behaviour for the curated 17: reported FY2024 (or the flagged synthetic series)."""
    if sym not in VN_BANK_FUNDAMENTALS:
        return []
    meta = VN_BANK_FUNDAMENTALS[sym]
    hist_all = (VN_BANK_QUARTERLY_HIST if period == "quarter" else VN_BANK_YEARLY_HIST).get(sym) or []
    hist = hist_all if include_synthetic else [h for h in hist_all if not h.get("synthetic")]
    if not hist:   # quarter view without synthetic periods → latest reported (FY2024)
        hist = [h for h in VN_BANK_YEARLY_HIST.get(sym, []) if not h.get("synthetic")] or \
               [{"period": REPORTED_BANK_PERIOD, **{k: meta[k] for k in ("assets", "equity", "deposits", "loans", "nim", "roa",
                                                                         "roe", "cir", "npl", "car", "ldr", "ccov")}, "synthetic": False}]
    return [{**{k: None for k in BANK_METRICS}, **h, "source": CURATED_SOURCE, "basis": BANK_FUNDAMENTALS_BASIS}
            for h in hist]


def _build_bank_row(sym: str, period: str, include_synthetic: bool = False,
                    loans_rep: dict[str, dict] | None = None, universe: dict[str, dict] | None = None,
                    quarter_grid: bool = False) -> dict:
    """One bank's entry: metadata + latest snapshot + history (oldest→newest).

    History = reported vnstock periods from data/banks_vnstock.json when the bank has them; otherwise the curated
    FY2024 snapshot (17 banks; include_synthetic=True restores their old extrapolated series); otherwise empty.
    quarter_grid=True (some bank has reported quarters) stops the quarter view falling back to FY2024.
    Histories are padded to a common period grid later (_align_histories).
    """
    u = universe if universe is not None else (_bank_universe() or {})
    b = u.get(sym)
    cur = VN_BANK_FUNDAMENTALS.get(sym) or {}
    hist = _vnstock_history(b, period)
    if not hist and not (period == "quarter" and quarter_grid):
        hist = _curated_history(sym, period, include_synthetic)
    latest = hist[-1] if hist else {k: None for k in BANK_METRICS}
    rep = (loans_rep if loans_rep is not None else _reported_loans()).get(sym)
    mk = (b or {}).get("market") or {}
    state_owned = (b or {}).get("state_owned")
    return {
        "symbol": sym, "name": cur.get("name") or (b or {}).get("name") or sym,
        "type": cur.get("type") or (b or {}).get("type") or ("SOCB" if state_owned else "JSCB"),
        "exchange": (b or {}).get("exchange"), "organ_name": (b or {}).get("organ_name"),
        "state_owned": bool(state_owned) if b else cur.get("type") == "SOCB",
        "period_label": latest.get("period"),
        **{k: latest.get(k) for k in BANK_METRICS},
        "synthetic": bool(latest.get("synthetic")),
        "source": latest.get("source"),
        "basis": latest.get("basis") if latest.get("source") != CURATED_SOURCE else BANK_FUNDAMENTALS_BASIS,
        "history": hist,  # reported snapshots only (or flagged series with include_synthetic)
        # latest reported customer loans (newer than the FY2024 fundamentals), when the Finance agent has it
        "latest_reported_loans": rep,
        "loans_latest_bn": rep["value_bn"] if rep else None,
        "loans_latest_period": rep["period"] if rep else None,
        "listed_shares": mk.get("listed_shares"),
        "market_cap_bn": mk.get("market_cap_bn"),
        "market_date": mk.get("date"),
        "listing_status": (b or {}).get("listing_status"),
    }


def _align_histories(rows: list[dict]) -> list[str]:
    """Pad every row's history to the union of periods (oldest→newest) so the page can sum by index.
    Padding entries carry only nulls and missing: true. Returns the period grid."""
    grid = sorted({h["period"] for r in rows for h in r["history"] if h.get("period")}, key=_period_sort)
    for r in rows:
        have = {h["period"]: h for h in r["history"]}
        r["history"] = [have.get(p) or {"period": p, **{k: None for k in BANK_METRICS}, "synthetic": False,
                                         "missing": True} for p in grid]
    return grid


def _price_into(row: dict) -> bool:
    row["price"] = row["chg_pct"] = row["volume"] = None
    row["price_source"] = None
    try:                                   # live price (cached 30 min in invest.py)
        r = _vci_last(row["symbol"])
    except Exception as e:
        log.info("bank %s price failed: %s", row["symbol"], str(e)[:80])
        return False
    if not r:
        return False
    row["price"], row["volume"], row["price_source"] = r["close"], r["volume"], r.get("source")
    row["chg_pct"] = round((r["close"] / r["prev_close"] - 1) * 100, 2) if r["prev_close"] else None
    if row.get("listed_shares"):
        row["market_cap_bn"] = round(r["close"] * row["listed_shares"] / 1e9, 1)
        row["market_date"] = r.get("date")
    return True


def _bank_rows(period: str, include_synthetic: bool = False) -> list[dict]:
    universe = _bank_universe() or {}
    syms = list(universe) or list(VN_BANK_FUNDAMENTALS)
    loans_rep = _reported_loans()
    qgrid = period == "quarter" and any(_vnstock_history(universe.get(s), "quarter") for s in syms)
    return [_build_bank_row(s, period, include_synthetic, loans_rep, universe, qgrid) for s in syms]


def fetch_banks(period: str = "year") -> dict[str, Any]:
    """Bank rows (universe from data/banks_vnstock.json, else the curated 17) with live prices
    (vnstock layer first, direct VCI fallback)."""
    rows = _bank_rows(period)
    live = sum(1 for row in rows if _price_into(row))
    rows.sort(key=lambda r: r.get("assets") or 0, reverse=True)
    label_counts: dict[str, int] = {}
    for r in rows:
        lbl = r.get("period_label") or "—"
        label_counts[lbl] = label_counts.get(lbl, 0) + 1
    srcs = {r["price_source"] for r in rows if r.get("price_source")}
    return {"period": period, "period_summary": label_counts, "count": len(rows), "rows": rows,
            "live_count": live, "total_count": len(rows),
            "price_source": "/".join(sorted(srcs)) if srcs else ("vnstock_data" if VNSTOCK_AVAILABLE else "VCI")}


def refresh_snapshot(trigger: str = "auto") -> None:
    """Refresh all data sources. trigger='auto'|'manual'|'startup'"""
    t0 = time.time()
    _log_event(trigger, "snapshot", "started", message="Bắt đầu cập nhật toàn bộ dữ liệu")
    log.info("Refreshing snapshot (trigger=%s)…", trigger)
    errors: list[str] = []
    indices, bonds, fx, rates, banks = {}, {}, {}, {}, {}

    # Indices
    s_t0 = time.time()
    try:
        indices = fetch_indices()
        ms = int((time.time() - s_t0) * 1000)
        if indices:
            _log_event(trigger, "indices", "ok", count=len(indices), total=2, duration_ms=ms,
                       message=f"VN-Index/HNX-Index ({len(indices)}/2)")
        else:
            _log_event(trigger, "indices", "empty", count=0, total=2, duration_ms=ms,
                       message="Không lấy được dữ liệu chỉ số")
    except BaseException as e:
        errors.append(f"indices: {str(e)[:120]}")
        _log_event(trigger, "indices", "error", duration_ms=int((time.time()-s_t0)*1000), message=str(e)[:200])

    # Bonds
    s_t0 = time.time()
    try:
        bonds = fetch_bonds()
        _log_event(trigger, "bonds", "ok" if bonds else "empty",
                   duration_ms=int((time.time()-s_t0)*1000),
                   message="Bond yields" + ("" if bonds else " — vnstock.Bond không khả dụng"))
    except Exception as e:
        errors.append(f"bonds: {e}")
        _log_event(trigger, "bonds", "error", duration_ms=int((time.time()-s_t0)*1000), message=str(e)[:200])

    # FX
    s_t0 = time.time()
    try:
        fx = fetch_fx()
        try:
            vcb = fetch_vcb_usd()
            if vcb:
                fx["vcb_usd"] = vcb
        except Exception as e:
            errors.append(f"vcb: {str(e)[:120]}")
            log.warning("fx vcb failed: %s", e)
        _log_event(trigger, "fx", "ok" if fx.get("USD_VND") else "empty",
                   duration_ms=int((time.time()-s_t0)*1000),
                   source_api=fx.get("source"),
                   message=(f"USD/VND = {fx.get('USD_VND')} từ {fx.get('source')}" + (f" · VCB bán {fx['vcb_usd']['sell']}" if fx.get("vcb_usd") else "")) if fx.get("USD_VND") else "Không lấy được tỷ giá")
    except Exception as e:
        errors.append(f"fx: {e}")
        _log_event(trigger, "fx", "error", duration_ms=int((time.time()-s_t0)*1000), message=str(e)[:200])

    # Rates
    s_t0 = time.time()
    try:
        rates = fetch_rates()
        _log_event(trigger, "rates", "ok" if rates else "empty",
                   duration_ms=int((time.time()-s_t0)*1000),
                   message=("Lãi suất từ data/policy.json + data/finance.json" + (f" — thiếu {', '.join(rates['missing'])}" if rates.get("missing") else "")))
    except Exception as e:
        errors.append(f"rates: {e}")
        _log_event(trigger, "rates", "error", duration_ms=int((time.time()-s_t0)*1000), message=str(e)[:200])

    # Banks
    s_t0 = time.time()
    try:
        banks_y = fetch_banks("year")
        banks_q = fetch_banks("quarter")
        banks = {"year": banks_y, "quarter": banks_q}
        live = banks_y.get("live_count", 0)
        total = banks_y.get("total_count", 0)
        _log_event(trigger, "banks",
                   "ok" if live == total else ("partial" if live > 0 else "empty"),
                   live=live, total=total,
                   duration_ms=int((time.time()-s_t0)*1000),
                   message=f"Giá NH: {live}/{total} ngân hàng có dữ liệu live")
    except BaseException as e:
        errors.append(f"banks: {str(e)[:120]}")
        _log_event(trigger, "banks", "error", duration_ms=int((time.time()-s_t0)*1000), message=str(e)[:200])

    SNAPSHOT.update(
        updated_at=datetime.now(timezone.utc).isoformat(),
        indices=indices, bonds=bonds, fx=fx, rates=rates, banks=banks,
        errors=errors,
    )
    total_ms = int((time.time() - t0) * 1000)
    _log_event(trigger, "snapshot",
               "ok" if not errors else "partial",
               errors_count=len(errors),
               duration_ms=total_ms,
               message=f"Hoàn tất ({total_ms} ms, {len(errors)} lỗi)")
    log.info("Snapshot refreshed. Errors: %d (took %d ms)", len(errors), total_ms)


# ─── FastAPI app ───────────────────────────────────────────────────
app = FastAPI(title="Vietnam Dashboard API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


@app.get("/")
def root():
    return FileResponse(HTML_FILE)


# pre-recorded film narration (tools/build/record_narration.py): audio/<lang>/<hash>.mp3 + manifest.json
AUDIO_DIR = (ROOT / "audio").resolve()


@app.get("/audio/{path:path}")
def audio_file(path: str):
    f = (AUDIO_DIR / path).resolve()
    if AUDIO_DIR not in f.parents or not f.is_file() or f.suffix not in (".mp3", ".json"):
        return JSONResponse({"error": "not found"}, status_code=404)
    if f.suffix == ".mp3":   # clip names are content hashes, so they never change
        return FileResponse(f, media_type="audio/mpeg", headers={"Cache-Control": "public, max-age=31536000, immutable"})
    return FileResponse(f, media_type="application/json", headers={"Cache-Control": "no-cache"})


@app.get("/api/snapshot")
def api_snapshot():
    return JSONResponse({**SNAPSHOT, "rates": fetch_rates()})   # rates re-read from the agents' data files


@app.get("/api/indices")
def api_indices():
    return JSONResponse(SNAPSHOT.get("indices") or {})


@app.get("/api/bonds")
def api_bonds():
    return JSONResponse(SNAPSHOT.get("bonds") or {})


@app.get("/api/fx")
def api_fx():
    return JSONResponse(SNAPSHOT.get("fx") or {})


@app.get("/api/rates")
def api_rates():
    return JSONResponse(fetch_rates())


@app.get("/api/logs")
def api_logs(limit: int = 100):
    """Recent activity log (newest first). limit ≤ 400."""
    next_run = None
    try:
        job = scheduler.get_job("daily-midnight")
        if job and job.next_run_time:
            next_run = job.next_run_time.isoformat()
    except Exception:
        pass
    return JSONResponse({
        "logs":      list(REFRESH_LOG)[: max(1, min(limit, 400))],
        "count":     len(REFRESH_LOG),
        "next_run":  next_run,
        "schedule":  "Hàng ngày · 06:00 Asia/Ho_Chi_Minh",
        "schedule_auto": AUTO_SCHEDULE,
    })


SYNTHETIC_NOTE = ("Bank histories other than FY2024 were extrapolated in server.py (scale factors + per-bank jitter), "
                  "not reported figures; they are omitted unless include_synthetic=1, and flagged synthetic=true then.")
PRICE_FIELDS = ("price", "chg_pct", "volume")


@app.get("/api/banks")
def api_banks(period: str = "year", include_synthetic: bool = False):
    """?period=year (default) | quarter. All listed banks (data/banks_vnstock.json; curated 17 when the file is
    missing). Reported periods only; ?include_synthetic=1 adds the curated banks' extrapolated periods (each
    history entry carries synthetic: true/false). Histories are aligned on a common period grid; padding entries
    are null with missing: true."""
    period = "quarter" if period == "quarter" else "year"
    base = (SNAPSHOT.get("banks") or {}).get(period) or {}
    prices = {r.get("symbol"): r for r in base.get("rows") or []}
    rows = _bank_rows(period, include_synthetic)                    # fundamentals re-read now
    for row in rows:
        p = prices.get(row["symbol"]) or {}
        row.update({k: p.get(k) for k in PRICE_FIELDS})
        row["price_source"] = p.get("price_source")
        if p.get("market_cap_bn") is not None:                      # live price × listed shares
            row["market_cap_bn"], row["market_date"] = p["market_cap_bn"], p.get("market_date")
    rows.sort(key=lambda r: r.get("assets") or 0, reverse=True)
    grid = _align_histories(rows)
    label_counts: dict[str, int] = {}
    for r in rows:
        lbl = r["period_label"] or "—"
        label_counts[lbl] = label_counts.get(lbl, 0) + 1
    vn_backed = {r["symbol"] for r in rows if (r.get("source") or "").startswith("vnstock")}
    removed = sum(1 for sym in VN_BANK_FUNDAMENTALS if sym in {r["symbol"] for r in rows} and sym not in vn_backed
                  for h in ((VN_BANK_QUARTERLY_HIST if period == "quarter" else VN_BANK_YEARLY_HIST).get(sym) or [])
                  if h.get("synthetic")) if not include_synthetic else 0
    universe = _bank_universe()
    um = (_data_json("banks_vnstock").get("_meta") or {}) if universe else {}
    return JSONResponse({
        **{k: v for k, v in base.items() if k != "rows"},
        "period": period, "period_summary": label_counts, "count": len(rows), "rows": rows,
        "total_count": len(rows),
        "periods": grid,
        "reported_only": not include_synthetic,
        "synthetic_periods_removed": removed,
        "fundamentals_basis": f"vnstock_data reported periods for all {len(vn_backed)} banks" if len(vn_backed) == len(rows)
                              else (f"vnstock_data reported periods for {len(vn_backed)} banks; " if vn_backed else "")
                              + f"{BANK_FUNDAMENTALS_BASIS} for the rest of the curated 17"
                              + ("; no fundamentals for the other listed banks" if universe else ""),
        "quarterly_reported": any((r.get("source") or "").startswith("vnstock") and r["period_label"]
                                  and r["period_label"].startswith("Q") for r in rows),
        "latest_reported_loans_period": next((r["loans_latest_period"] for r in rows if r.get("loans_latest_period")), None),
        "universe_source": "data/banks_vnstock.json" if universe else "server.py VN_BANK_FUNDAMENTALS (fallback)",
        "universe_as_of": um.get("as_of") if universe else None,
        "vnstock_backed_count": len(vn_backed),
        "note": SYNTHETIC_NOTE,
    })


@app.get("/api/banks/universe")
def api_banks_universe():
    """Listed-bank universe with per-bank coverage (which periods/fields have reported data, and from where)."""
    universe = _bank_universe()
    um = (_data_json("banks_vnstock").get("_meta") or {}) if universe else {}
    out = []
    for sym in (list(universe) if universe else list(VN_BANK_FUNDAMENTALS)):
        b = (universe or {}).get(sym) or {}
        cur = VN_BANK_FUNDAMENTALS.get(sym)
        ann, qtr = _vnstock_history(b, "year"), _vnstock_history(b, "quarter")
        fields = sorted({k for h in ann + qtr for k in BANK_METRICS if h.get(k) is not None})
        out.append({
            "ticker": sym, "name": (cur or {}).get("name") or b.get("name") or sym, "organ_name": b.get("organ_name"),
            "exchange": b.get("exchange"), "state_owned": b.get("state_owned", (cur or {}).get("type") == "SOCB"),
            "type": (cur or {}).get("type") or b.get("type"), "listing_status": b.get("listing_status"),
            "market": b.get("market"),
            "coverage": {"vnstock_annual": [h["period"] for h in ann], "vnstock_quarterly": [h["period"] for h in qtr],
                         "vnstock_fields": fields, "curated_fy2024": cur is not None,
                         "fundamentals": "vnstock" if ann or qtr else ("curated FY2024" if cur else "none")},
        })
    return JSONResponse({
        "source": "data/banks_vnstock.json" if universe else "server.py VN_BANK_FUNDAMENTALS (fallback: file missing)",
        "meta": {k: um.get(k) for k in ("owner", "as_of", "fetched_at", "source", "note")} if universe else None,
        "finance_sources": ((um.get("coverage") or {}).get("sources")) if universe else None,
        "delisted_or_suspended": ((um.get("coverage") or {}).get("delisted_or_suspended")) if universe else None,
        "count": len(out),
        "with_vnstock_fundamentals": sum(1 for b in out if b["coverage"]["fundamentals"] == "vnstock"),
        "with_curated_fy2024": sum(1 for b in out if b["coverage"]["curated_fy2024"]),
        "banks": out,
        "vnstock": vnstock_layer.status(),
    })


# ─── Per-item balance-sheet history (8 quarters) for the Appendix mini charts ──
BS_HISTORY_QUARTERS = ["2024-Q4", "2025-Q1", "2025-Q2", "2025-Q3", "2025-Q4", "2026-Q1", "2026-Q2", "2026-Q3"]
FINANCE_LATEST_MAP = {"total_assets": "total_assets", "customer_loans": "customer_loans_gross",
                      "customer_deposits": "customer_deposits", "equity": "equity_total"}
_BS_TEMPLATE_CACHE: list[dict] = []


def _bs_template() -> list[dict]:
    """Ordered TT49 item list, from tools/build/banks_vnstock.py (the builder owns it; same list it writes to
    _meta.bs_items) — used when the data file predates the full-balance-sheet build."""
    if not _BS_TEMPLATE_CACHE:
        try:
            import importlib.util
            spec = importlib.util.spec_from_file_location("_banks_vnstock_tpl", ROOT / "tools" / "build" / "banks_vnstock.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            _BS_TEMPLATE_CACHE.extend(mod.BS_ITEMS)
        except Exception as e:
            log.warning("bs template unavailable: %s", str(e)[:120])
    return list(_BS_TEMPLATE_CACHE)


def _is_num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v


def _date_quarter(d: str) -> str | None:
    """'2025-12-31' → '2025-Q4'."""
    m = re.match(r"^(\d{4})-(\d{2})", str(d or ""))
    if not m or not 1 <= int(m.group(2)) <= 12:
        return None
    return f"{m.group(1)}-Q{(int(m.group(2)) - 1) // 3 + 1}"


def _bs_history(vn: dict, fin: dict, fallback_items: list[dict] | None = None) -> dict:
    """Pure builder for /api/banks/bs_history (vn = data/banks_vnstock.json, fin = data/finance.json)."""
    meta = vn.get("_meta") or {}
    items = meta.get("bs_items") or fallback_items or []
    keys = [i["key"] for i in items if isinstance(i, dict) and i.get("key")]
    periods = list(BS_HISTORY_QUARTERS)
    n = len(periods)
    banks_in = [b for b in (vn.get("banks") or []) if isinstance(b, dict) and isinstance(b.get("ticker"), str)]
    latest = (((fin.get("FINSYS") or {}).get("listed_banks_latest") or {}).get("banks") or {})
    banks: dict[str, dict] = {}
    for b in banks_in:
        t = b["ticker"]
        vals = {k: [None] * n for k in keys}
        basis, source, url = [None] * n, [None] * n, [None] * n
        q = b.get("quarterly") or {}
        for i, pk in enumerate(periods):
            p = q.get(pk) if isinstance(q.get(pk), dict) else {}
            bs = p.get("bs") if isinstance(p.get("bs"), dict) else {}
            got = {k: bs[k] for k in keys if _is_num(bs.get(k))}
            if got:
                for k, v in got.items():
                    vals[k][i] = v
                basis[i], source[i] = p.get("basis"), p.get("source") or "vnstock_data"
        # data/finance.json FINSYS.listed_banks_latest fills bank-periods vnstock left empty. A bank-period never
        # mixes bases: finance values are added only to an empty period, or to one whose (labelled) basis matches.
        fb = latest.get(t) if isinstance(latest, dict) else None
        for d, e in (fb.items() if isinstance(fb, dict) else []):
            pk = _date_quarter(d)
            if pk not in periods or not isinstance(e, dict):
                continue
            i = periods.index(pk)
            has_vn = any(vals[k][i] is not None for k in keys)
            if has_vn and not (basis[i] and e.get("basis") and basis[i] == e.get("basis")):
                continue
            add = {}
            for src_k, item in FINANCE_LATEST_MAP.items():
                if item in vals and _is_num(e.get(src_k)):
                    add[item] = e[src_k]
            for k, v in (e.get("items") or {}).items() if isinstance(e.get("items"), dict) else []:
                if k in vals and k not in add and _is_num(v):
                    add[k] = v
            add = {k: v for k, v in add.items() if vals[k][i] is None}
            if not add:
                continue
            for k, v in add.items():
                vals[k][i] = v
            tag = "data/finance.json FINSYS.listed_banks_latest" + (f" ({e['source']})" if e.get("source") else "")
            source[i] = f"{source[i]} + {tag}" if has_vn else tag
            basis[i] = basis[i] or e.get("basis")
            url[i] = e.get("url")
        banks[t] = {"name": b.get("name") or t, "exchange": b.get("exchange"), "values": vals,
                    "basis": basis, "source": source, "url": url}
    agg_v = {k: [None] * n for k in keys}
    cov = {k: [0] * n for k in keys}
    for bk in banks.values():
        for k in keys:
            for i, v in enumerate(bk["values"][k]):
                if v is not None:
                    cov[k][i] += 1
                    agg_v[k][i] = (agg_v[k][i] or 0) + v
    agg_v = {k: [round(v, 1) if v is not None else None for v in arr] for k, arr in agg_v.items()}
    basis_mix = [{} for _ in range(n)]
    for bk in banks.values():
        for i in range(n):
            if bk["source"][i]:
                lab = bk["basis"][i] or "unlabelled"
                basis_mix[i][lab] = basis_mix[i].get(lab, 0) + 1
    with_any = sum(1 for bk in banks.values() if any(s for s in bk["source"]))
    return {
        "periods": periods, "items": items, "banks": banks,
        "aggregate": {"values": agg_v, "coverage": cov, "basis_mix": basis_mix},
        "banks_total": len(banks), "banks_with_data": with_any,
        "units": "bn VND", "as_of": meta.get("as_of"),
        "note": ("Full balance sheet per listed bank, last 8 quarters, mapped to the TT49 bank template (items). Values "
                 "are as reported by vnstock_data Finance (data/banks_vnstock.json; built locally with "
                 "tools/build/banks_vnstock.py) and, where vnstock has nothing for a bank-quarter, data/finance.json "
                 "FINSYS.listed_banks_latest; null = not reported, never estimated. A bank-quarter never mixes "
                 "consolidated and parent-only figures. aggregate.values = sum over the banks that report the item in "
                 "that quarter — read it with aggregate.coverage (number of banks summed, out of banks_total); "
                 "aggregate.basis_mix counts each quarter's banks by basis."
                 + ("" if with_any else " No balance-sheet data yet: every fundamentals host was unreachable from the "
                    "build machine — run the builder where they are reachable.")),
    }


@app.get("/api/banks/bs_history")
def api_banks_bs_history():
    """Per-item balance-sheet history (8 quarters) for every listed bank + coverage-aware aggregate."""
    return JSONResponse(_bs_history(_data_json("banks_vnstock"), _data_json("finance"), _bs_template()))


REPORTED_MIN_BANKS = 20   # a period needs this many banks before the system card shows it


def _reported_statements(period: str) -> dict | None:
    """Income statement summed over the listed banks' reported figures (data/banks_vnstock.json). The lines the
    statements do not break out (non-interest income, costs and provisions, tax) are differences of reported totals.
    None when the file has no period with enough banks; the caller then keeps the FY2024 model."""
    kind = "quarterly" if period == "quarter" else "annual"
    keys = ("net_interest_income", "total_operating_income", "pre_tax_profit", "net_profit")
    banks = [b.get(kind) or {} for b in (_data_json("banks_vnstock").get("banks") or []) if isinstance(b, dict)]
    rows: dict[str, dict] = {}
    for b in banks:
        for pk, p in b.items():
            if isinstance(p, dict) and all(_is_num(p.get(k)) for k in keys):
                r = rows.setdefault(pk, {**{k: 0.0 for k in keys}, "assets": 0.0, "equity": 0.0, "loans": 0.0, "deposits": 0.0, "n": 0})
                for k in keys:
                    r[k] += p[k]
                for k, f in (("assets", "total_assets"), ("equity", "equity"), ("loans", "customer_loans"), ("deposits", "customer_deposits")):
                    r[k] += p.get(f) if _is_num(p.get(f)) else 0
                r["n"] += 1
    pks = sorted((k for k, r in rows.items() if r["n"] >= REPORTED_MIN_BANKS), key=lambda k: _period_sort(_period_label(k)))
    if not pks:
        return None
    nii = [rows[k]["net_interest_income"] for k in pks]
    toi = [rows[k]["total_operating_income"] for k in pks]
    pbt = [rows[k]["pre_tax_profit"] for k in pks]
    npat = [rows[k]["net_profit"] for k in pks]
    diff = lambda a, b: [x - y for x, y in zip(a, b)]

    def line(key, vi, en, hist, section, level=1, subtotal=False):
        h = [round(v) for v in hist]
        return {"key": key, "name": vi, "name_en": en, "value": h[-1], "history": h, "section": section, "level": level,
                "subtotal": subtotal, "breakdown": None}

    last = rows[pks[-1]]
    return {
        "periods": [_period_label(k) for k in pks], "bank_counts": [rows[k]["n"] for k in pks],
        "income_statement": [
            line("nii", "Thu nhập lãi thuần (NII)", "Net interest income (NII)", nii, "revenue", 0, True),
            line("non_int", "Thu nhập ngoài lãi", "Non-interest income", diff(toi, nii), "revenue"),
            line("toi", "Tổng thu nhập hoạt động (TOI)", "Total operating income (TOI)", toi, "revenue", 0, True),
            line("costs", "Chi phí hoạt động và dự phòng", "Operating costs and provisions", diff(pbt, toi), "cost"),
            line("pbt", "Lợi nhuận trước thuế (PBT)", "Profit before tax (PBT)", pbt, "profit", 0, True),
            line("tax", "Thuế và khoản khác", "Tax and other items", diff(npat, pbt), "cost"),
            line("npat", "Lợi nhuận sau thuế (NPAT)", "Net profit (NPAT)", npat, "profit", 0, True),
        ],
        "totals": {"assets": round(last["assets"]), "equity": round(last["equity"]), "loans": round(last["loans"]),
                   "deposits": round(last["deposits"]), "nii": round(nii[-1]), "toi": round(toi[-1]),
                   "npat": round(npat[-1]), "bank_count": last["n"]},
    }


@app.get("/api/banks/statements")
def api_banks_statements(period: str = "year"):
    """System-aggregate Balance Sheet + Income Statement. period=year|quarter"""
    rep = _reported_statements("quarter" if period == "quarter" else "year")
    if rep:
        return JSONResponse({
            "period": period, **rep, "balance_sheet": {"assets": [], "liab_equity": []},
            "as_of": f"{rep['periods'][-1]} · tổng {rep['totals']['bank_count']} NHTM niêm yết (số báo cáo)",
            "synthetic_history": False,
            "history_note": "Sum of the listed banks' reported figures (data/banks_vnstock.json); basis not labelled by the source.",
        })
    s = _STATEMENTS_CACHE.get(period) or _STATEMENTS_CACHE["year"]
    latest_period = s["periods"][-1]
    return JSONResponse({
        "period": period,
        "totals": {
            "assets":   SYS_TOTAL_ASSETS,
            "equity":   SYS_TOTAL_EQUITY,
            "loans":    SYS_TOTAL_LOANS,
            "deposits": SYS_TOTAL_DEPOSITS,
            "nii":      SYS_NII,
            "toi":      SYS_TOI,
            "npat":     SYS_NPAT,
            "bank_count": len(VN_BANK_FUNDAMENTALS),
        },
        "balance_sheet": {
            "assets":     s["bs_assets"],
            "liab_equity": s["bs_leq"],
        },
        "income_statement": s["is_list"],
        "periods": s["periods"],
        "as_of": f"{latest_period} hợp nhất 17 NHTM niêm yết" + (" (ước tính 1 quý)" if period=="quarter" else ""),
        "synthetic_history": True,
        "history_note": "System aggregate derived from 17 banks' FY2024 totals × fixed ratios; every period's history "
                        "(and the quarterly view) is a modelled scale-factor series, not reported data.",
    })


@app.get("/api/banks/lineitem/{key}")
def api_banks_lineitem(key: str, period: str = "year"):
    """Breakdown for a specific BS/IS line item. period=year|quarter"""
    bd_map = _BREAKDOWN_CACHE.get(period) or _BREAKDOWN_CACHE["year"]
    bd = bd_map["line_items"].get(key)
    if not bd:
        return JSONResponse({"error": "no breakdown"}, status_code=404)
    return JSONResponse({"key": key, **bd, "periods": bd_map["periods"], "synthetic_history": True,
                         "history_note": "Shares are FY2024 system estimates; histories follow modelled trend shapes, not reported data."})


@app.get("/api/banks/breakdown")
def api_banks_breakdown(period: str = "year"):
    """System-wide lending and funding breakdowns. period=year|quarter"""
    bd = _BREAKDOWN_CACHE.get(period) or _BREAKDOWN_CACHE["year"]
    latest = bd["periods"][-1]
    return JSONResponse({
        "period":   period,
        "lending":  bd["lending"],
        "funding":  bd["funding"],
        "periods":  bd["periods"],
        "as_of":    f"{latest} — hệ thống ngân hàng VN",
        "synthetic_history": True,
        "history_note": "Shares are FY2024 system estimates; histories follow modelled trend shapes, not reported data.",
    })


@app.get("/api/banks/{symbol}/entities")
def api_bank_entities(symbol: str):
    """Subsidiaries & affiliates for a given bank symbol."""
    sym = symbol.upper()
    meta = VN_BANK_FUNDAMENTALS.get(sym)
    if not meta:
        b = (_bank_universe() or {}).get(sym)
        if not b:
            return JSONResponse({"error": "unknown bank"}, status_code=404)
        meta = {"name": b.get("name") or sym, "type": b.get("type") or ("SOCB" if b.get("state_owned") else "JSCB")}
    entities = VN_BANK_ENTITIES.get(sym, [])
    # Group by type for easier UI rendering
    groups: dict[str, list] = {"SUB": [], "JV": [], "AFF": []}
    for e in entities:
        groups.setdefault(e["type"], []).append(e)
    return JSONResponse({
        "symbol": sym,
        "name": meta["name"],
        "type": meta["type"],
        "count": len(entities),
        "entities": entities,
        "groups": groups,
    })


# ─── Strategic directives (maintained by the "Strategy" agent) ──────
@app.get("/api/strategy")
def api_strategy():
    f = ROOT / "strategy_directives.json"
    if not f.exists():
        return JSONResponse({"directives": [], "relations": [], "news": [], "pillars": []})
    return FileResponse(f, media_type="application/json")


# ─── i18n dictionary for the English version ───────────────────────
@app.get("/api/i18n/{lang}")
def api_i18n(lang: str):
    if lang not in ("en",):
        return JSONResponse({"error": "unsupported language"}, status_code=404)
    f = ROOT / f"i18n_{lang}.json"
    if not f.exists():
        return JSONResponse({"exact": {}, "templates": {}})
    return FileResponse(f, media_type="application/json")


# ─── Đầu tư (investment screening) ─────────────────────────────────
@app.get("/api/invest/context")
def api_invest_context():
    try:
        mkt = invest.market()
    except Exception as e:
        log.warning("invest market failed: %s", e)
        mkt = {}
    return JSONResponse({
        "rules": {"max_symbols": invest.MAX_SYMBOLS, "max_horizon": invest.MAX_HORIZON,
                  "horizons": invest.HORIZONS, "certainty_target": invest.CERTAINTY_TARGET,
                  "min_sample": invest.MIN_SAMPLE, "min_volume": invest.MIN_VOLUME,
                  "min_charter_bn": invest.MIN_CHARTER_BN},
        "macro": invest.macro(), "market": mkt,
        "research": {k: v for k, v in invest.research().items() if k.startswith("_")},
    })


@app.get("/api/invest/research")
def api_invest_research():
    """Hand-curated, sourced research notes (invest_research.json) for the Đầu tư story."""
    return JSONResponse(invest.research())


@app.get("/api/invest/screen")
def api_invest_screen(group: str = "VN30", horizon: int = 63, target: float = 0.0):
    if group not in ("VN30", "VN100", "HNX30"):
        return JSONResponse({"error": "group không hợp lệ"}, status_code=400)
    try:
        return JSONResponse(invest.screen(group, horizon, target))
    except Exception as e:
        return JSONResponse({"error": str(e)[:200]}, status_code=502)


@app.get("/api/invest/analyze")
def api_invest_analyze(symbols: str, horizon: int = 63, target: float = 0.0):
    syms = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    syms = list(dict.fromkeys(syms))
    if not syms:
        return JSONResponse({"error": "Chưa chọn mã"}, status_code=400)
    if len(syms) > invest.MAX_SYMBOLS:
        return JSONResponse({"error": f"Tối đa {invest.MAX_SYMBOLS} mã"}, status_code=400)
    if any(not s.isalnum() or len(s) > 10 for s in syms):
        return JSONResponse({"error": "Mã không hợp lệ"}, status_code=400)
    if horizon > invest.MAX_HORIZON:
        return JSONResponse({"error": "Thời gian nắm giữ tối đa 3 tháng (63 phiên)"}, status_code=400)
    out = []
    for s in syms:
        try:
            out.append(invest.analyze(s, horizon, target))
        except Exception as e:
            out.append({"symbol": s, "error": str(e)[:200]})
    return JSONResponse({"horizon": horizon, "target_pct": target, "results": out})


# ─── Data freshness (P-1) ──────────────────────────────────────────
@app.get("/api/freshness")
def api_freshness(tab: str | None = None, status: str | None = None):
    """Per-series freshness from data/research/{inventory,release_calendar}.json, against today (Asia/Ho_Chi_Minh).
    Optional filters: ?tab=<inventory tab name>, ?status=fresh|due|overdue|waiting (filter the series list only)."""
    srv = None
    try:
        if SNAPSHOT.get("updated_at"):
            srv = datetime.fromisoformat(SNAPSHOT["updated_at"]).astimezone(freshness.TZ).date()
    except Exception:
        pass
    return JSONResponse(freshness.report(DATA_DIR / "research", server_last_refresh=srv, tab=tab, status=status))


# ─── Update log: minor (daily data refresh) and major (weekly agents run) ──
WEEKLY_LOG_DIR = DATA_DIR / "research" / "weekly_log"
WEEKLY_SCHEDULE = "Thứ Năm hàng tuần · 23:59 Asia/Ho_Chi_Minh"


@app.get("/api/update-log")
def api_update_log():
    """Latest minor update (the server's daily snapshot refresh) and the weekly all-agents run, read from
    data/research/weekly_log/index.json (written by the scheduled task weekly-all-agents-update). The weekly
    entries carry the Narrator's decision: MINOR or STRATEGIC (redirection)."""
    next_daily = None
    try:
        job = scheduler.get_job("daily-midnight")
        if job and job.next_run_time:
            next_daily = job.next_run_time.isoformat()
    except Exception:
        pass
    last_snap = next((l for l in REFRESH_LOG if l.get("source") == "snapshot" and l.get("status") != "started"), None)
    entries = []
    try:
        entries = json.loads((WEEKLY_LOG_DIR / "index.json").read_text(encoding="utf-8")).get("runs") or []
    except Exception:
        pass
    entries = sorted(entries, key=lambda e: e.get("date") or "", reverse=True)
    latest = entries[0] if entries else None
    md = None
    if latest and latest.get("file"):
        p = (WEEKLY_LOG_DIR / Path(latest["file"]).name)
        if p.is_file():
            md = p.read_text(encoding="utf-8")[:60000]
    today = datetime.now(ZoneInfo(VN_TZ))
    nxt = (today + timedelta(days=(3 - today.weekday()) % 7)).replace(hour=23, minute=59, second=0, microsecond=0)
    if nxt <= today:
        nxt += timedelta(days=7)
    return JSONResponse({
        "minor": {"updated_at": SNAPSHOT.get("updated_at"), "errors": SNAPSHOT.get("errors") or [],
                  "last_event": last_snap, "next_run": next_daily, "schedule": "Hàng ngày · 06:00 Asia/Ho_Chi_Minh"},
        "weekly": {"latest": latest, "latest_md": md, "runs": entries[:12], "next_run": nxt.isoformat(),
                   "schedule": WEEKLY_SCHEDULE,
                   "last_minor": next((e for e in entries if (e.get("decision") or "").upper() == "MINOR"), None),
                   "last_major": next((e for e in entries if (e.get("decision") or "").upper().startswith("STRATEGIC")), None)},
    })


# ─── Public macro APIs → data/auto (P-3/P-4) ───────────────────────
_AUTO_LOCK = threading.Lock()
AUTO_SCHEDULE = "Hàng tháng · ngày 15, 01:00 Asia/Ho_Chi_Minh"


def run_auto_sources(trigger: str = "auto", names: list[str] | None = None) -> dict:
    """Pull World Bank / IMF / FRED into data/auto/*.json. Never raises; one run at a time."""
    if not _AUTO_LOCK.acquire(blocking=False):
        return {"_busy": {"status": "error", "error": "an auto-source run is already in progress"}}
    try:
        _log_event(trigger, "auto", "started", message="World Bank / IMF / FRED → data/auto")
        return auto_sources.run(names, log_event=_log_event, trigger=trigger)
    except BaseException as e:
        _log_event(trigger, "auto", "error", message=str(e)[:200])
        return {"_run": {"status": "error", "error": str(e)[:200]}}
    finally:
        _AUTO_LOCK.release()


@app.get("/api/auto")
def api_auto(source: str | None = None):
    """Latest snapshots in data/auto/ with fetch status. ?source=world_bank|imf_datamapper|fed_funds"""
    if source and source not in auto_sources.SOURCES:
        return JSONResponse({"error": "unknown source", "sources": list(auto_sources.SOURCES)}, status_code=404)
    names = [source] if source else list(auto_sources.SOURCES)
    status = auto_sources.read_status()
    next_run = None
    try:
        job = scheduler.get_job("monthly-auto")
        if job and job.next_run_time:
            next_run = job.next_run_time.isoformat()
    except Exception:
        pass
    return JSONResponse({
        "dir": "data/auto",
        "schedule": AUTO_SCHEDULE,
        "next_run": next_run,
        "running": _AUTO_LOCK.locked(),
        "sources": {n: {"status": status.get(n), "snapshot": auto_sources.read_snapshot(n)} for n in names},
        "note": "Server-fetched raw snapshots for the tab agents to review; the page's figures come from data/<tab>.json.",
    })


@app.post("/api/auto/refresh")
def api_auto_refresh(source: str | None = None):
    """Manual re-pull of the public macro APIs (all, or ?source=...). Same pattern as /api/refresh."""
    if source and source not in auto_sources.SOURCES:
        return JSONResponse({"ok": False, "error": "unknown source", "sources": list(auto_sources.SOURCES)}, status_code=400)
    res = run_auto_sources("manual", [source] if source else None)
    return JSONResponse({"ok": all((r or {}).get("status") != "error" for r in res.values()), "results": res})


@app.get("/api/refresh")
def api_refresh():
    """Manual refresh endpoint."""
    try:
        refresh_snapshot("manual")
    except BaseException as e:
        _log_event("manual", "snapshot", "error", message=str(e)[:200])
        return JSONResponse({"ok": False, "error": str(e)[:200], "updated_at": SNAPSHOT.get("updated_at")}, status_code=200)
    banks_year = (SNAPSHOT.get("banks") or {}).get("year") or {}
    banks_quarter = (SNAPSHOT.get("banks") or {}).get("quarter") or {}
    return JSONResponse({
        "ok": True,
        "updated_at": SNAPSHOT.get("updated_at"),
        "errors": SNAPSHOT.get("errors") or [],
        "live_indices": list((SNAPSHOT.get("indices") or {}).keys()),
        "indices_total": 2,  # VNINDEX + VN30 (VCI)
        "fx_source": (SNAPSHOT.get("fx") or {}).get("source"),
        "banks_live": banks_year.get("live_count", 0),
        "banks_total": banks_year.get("total_count", len(_bank_symbols())),
        "banks_quarter_live": banks_quarter.get("live_count", 0),
    })


# Scheduler: daily at 06:00 Asia/Ho_Chi_Minh (06:00 VN time)
# CronTrigger defaults to the *system* timezone in APScheduler 3 (UTC on Render), so pass it explicitly.
VN_TZ = "Asia/Ho_Chi_Minh"
scheduler = BackgroundScheduler(timezone=VN_TZ)
def daily_refresh() -> None:
    """06:00 ICT: market snapshot (indices, FX, bank prices). The Fed rate is not part of it (weekly Finance agent + monthly FRED pull)."""
    refresh_snapshot("auto")


scheduler.add_job(daily_refresh,
                  CronTrigger(hour=6, minute=0, timezone=VN_TZ),
                  id="daily-midnight", replace_existing=True)
# Monthly: public macro APIs (World Bank WDI, IMF DataMapper, FRED) → data/auto/*.json
scheduler.add_job(lambda: run_auto_sources("auto"),
                  CronTrigger(day=15, hour=1, minute=0, timezone=VN_TZ),
                  id="monthly-auto", replace_existing=True)


@app.on_event("startup")
def on_startup():
    _load_log_from_disk()
    _log_event("startup", "scheduler", "started",
               message="Server khởi động · lịch tự cập nhật 06:00 Asia/Ho_Chi_Minh")
    refresh_snapshot("startup")
    scheduler.start()
    log.info("Scheduler started: daily auto-refresh at 06:00, macro APIs monthly (15th 01:00) Asia/Ho_Chi_Minh")
    # Back-fill data/auto when a snapshot is missing or > 31 days old (e.g. fresh Render disk); background, non-blocking
    stale = auto_sources.stale_sources()
    if stale and os.environ.get("AUTO_FETCH_ON_STARTUP", "1") != "0":
        threading.Thread(target=run_auto_sources, args=("startup", stale), daemon=True).start()


@app.on_event("shutdown")
def on_shutdown():
    scheduler.shutdown(wait=False)
