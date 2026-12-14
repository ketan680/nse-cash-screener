"""
NSE Cash Screener — Zero-Dependency Android & Windows Live Server
Uses ONLY Python 3 standard library (no pip install required!).
Works standalone on Android (Termux) and on Windows PC (accessible from Android over Wi-Fi).
"""

from __future__ import annotations

import csv
import http.cookiejar
import io
import json
import mimetypes
import os
import socket
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional

# ---------------------------------------------------------------------------
# Paths & Configuration
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
CACHE_DIR = BASE_DIR / "cache"
CACHE_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = CACHE_DIR / "nse_bhavcopy.db"
SETTINGS_PATH = CACHE_DIR / "settings.json"

HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8765"))
DEFAULT_LOOKBACK_DAYS = int(os.environ.get("SYNC_LOOKBACK_DAYS", "90"))

DEFAULT_SETTINGS: Dict[str, Any] = {
    "data_source": "nse_direct",
    "mcp_server_url": os.environ.get("MCP_SERVER_URL", ""),
    "mcp_auth_token": os.environ.get("MCP_AUTH_TOKEN", ""),
    "lookback_days": DEFAULT_LOOKBACK_DAYS,
}


def get_lan_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def get_settings() -> Dict[str, Any]:
    settings = dict(DEFAULT_SETTINGS)
    if SETTINGS_PATH.exists():
        try:
            saved = json.loads(SETTINGS_PATH.read_text(encoding="utf-8"))
            if isinstance(saved, dict):
                settings.update(saved)
        except Exception:
            pass
    return settings


def save_settings(updates: Dict[str, Any]) -> Dict[str, Any]:
    current = get_settings()
    for key in ("data_source", "mcp_server_url", "mcp_auth_token", "lookback_days"):
        if key in updates and updates[key] is not None:
            current[key] = updates[key]
    SETTINGS_PATH.write_text(json.dumps(current, indent=2), encoding="utf-8")
    return current


# ---------------------------------------------------------------------------
# SQLite Database Layer (Compatible with PC version cache/nse_bhavcopy.db)
# ---------------------------------------------------------------------------
def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    conn = get_db()
    try:
        conn.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS symbols (
                symbol TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                series TEXT DEFAULT 'EQ',
                isin TEXT DEFAULT '',
                is_etf INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS eod_data (
                symbol TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                series TEXT DEFAULT 'EQ',
                prev_close REAL NOT NULL,
                open_price REAL NOT NULL,
                high_price REAL NOT NULL,
                low_price REAL NOT NULL,
                close_price REAL NOT NULL,
                vwap REAL NOT NULL,
                volume INTEGER NOT NULL,
                turnover_cr REAL NOT NULL,
                no_of_trades INTEGER DEFAULT 0,
                deliv_qty INTEGER DEFAULT 0,
                deliv_pct REAL DEFAULT 0.0,
                PRIMARY KEY (symbol, trade_date)
            );
            CREATE INDEX IF NOT EXISTS idx_eod_symbol_date ON eod_data (symbol, trade_date DESC);
            CREATE INDEX IF NOT EXISTS idx_eod_date ON eod_data (trade_date DESC);
            CREATE TABLE IF NOT EXISTS sync_log (
                trade_date TEXT PRIMARY KEY,
                row_count INTEGER NOT NULL,
                synced_at TEXT NOT NULL
            );
            """
        )
        conn.commit()
    finally:
        conn.close()


init_db()

# ---------------------------------------------------------------------------
# Pure-Python HTTP Client (Zero pip dependencies)
# ---------------------------------------------------------------------------
NSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Linux; Android 14; Pixel 8) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Mobile Safari/537.36"
    ),
    "Accept": "text/csv,application/json,text/plain,*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
}

NSE_EQUITY_MASTER_URL = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"
NSE_ETF_MASTER_URL = "https://archives.nseindia.com/content/equities/eq_etfseclist.csv"
NSE_BHAV_FULL_URL = "https://archives.nseindia.com/products/content/sec_bhavdata_full_{ddmmyyyy}.csv"

SYNC_LOCK = threading.Lock()
SYNC_STATE: Dict[str, Any] = {
    "running": False,
    "stage": "idle",
    "message": "Ready",
    "completed": 0,
    "total": 0,
    "synced_days": 0,
    "symbols_loaded": 0,
    "last_error": None,
}


def _make_opener() -> urllib.request.OpenerDirector:
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    opener.addheaders = list(NSE_HEADERS.items())
    try:
        with opener.open("https://www.nseindia.com", timeout=8):
            pass
    except Exception:
        pass
    return opener


def _http_get_text(opener: urllib.request.OpenerDirector, url: str, timeout: int = 15) -> Optional[str]:
    try:
        with opener.open(url, timeout=timeout) as resp:
            if resp.status == 200:
                return resp.read().decode("utf-8-sig", errors="replace")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise
    return None


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    s = str(val).strip().replace(",", "")
    if not s or s in ("-", "NA", "N/A", "null", "None"):
        return default
    try:
        return float(s)
    except ValueError:
        return default


def _safe_int(val: Any, default: int = 0) -> int:
    return int(round(_safe_float(val, float(default))))


def _parse_nse_date(raw: str) -> Optional[str]:
    s = (raw or "").strip()
    for fmt in ("%d-%b-%Y", "%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%m/%d/%Y", "%d-%B-%Y"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def sync_symbol_master(opener: urllib.request.OpenerDirector) -> int:
    rows: List[tuple] = []
    try:
        txt = _http_get_text(opener, NSE_EQUITY_MASTER_URL, timeout=15)
        if txt:
            for r in csv.DictReader(io.StringIO(txt)):
                norm = {k.strip().upper(): (v or "").strip() for k, v in r.items() if k}
                sym = norm.get("SYMBOL", "")
                if sym:
                    rows.append((sym, norm.get("NAME OF COMPANY", sym), norm.get("SERIES", "EQ"), norm.get("ISIN NUMBER", ""), 0))
    except Exception:
        pass

    try:
        txt = _http_get_text(opener, NSE_ETF_MASTER_URL, timeout=15)
        if txt:
            for r in csv.DictReader(io.StringIO(txt)):
                norm = {k.strip().upper(): (v or "").strip() for k, v in r.items() if k}
                sym = norm.get("SYMBOL", "")
                if sym:
                    rows.append((sym, norm.get("SECURITY NAME", norm.get("UNDERLYING", sym)), "EQ", norm.get("ISIN", ""), 1))
    except Exception:
        pass

    if not rows:
        return 0
    conn = get_db()
    try:
        conn.executemany(
            """
            INSERT INTO symbols (symbol, name, series, isin, is_etf)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                name=excluded.name, series=excluded.series,
                isin=excluded.isin, is_etf=excluded.is_etf
            """,
            rows,
        )
        conn.commit()
    finally:
        conn.close()
    return len(rows)


def parse_bhavcopy_full_csv(csv_text: str, fallback_date: Optional[str] = None) -> List[tuple]:
    parsed: List[tuple] = []
    for r in csv.DictReader(io.StringIO(csv_text)):
        norm = {k.strip().upper(): (v or "").strip() for k, v in r.items() if k}
        sym = norm.get("SYMBOL", "")
        series = norm.get("SERIES", "EQ").upper()
        if not sym or series not in ("EQ", "BE", "BZ", "SM", "ST"):
            continue
        trade_date = _parse_nse_date(norm.get("DATE1", norm.get("DATE", ""))) or fallback_date
        if not trade_date:
            continue
        prev_close = _safe_float(norm.get("PREV_CLOSE", norm.get("PREV CLOSE", 0)))
        open_p = _safe_float(norm.get("OPEN_PRICE", norm.get("OPEN", 0)))
        high_p = _safe_float(norm.get("HIGH_PRICE", norm.get("HIGH", 0)))
        low_p = _safe_float(norm.get("LOW_PRICE", norm.get("LOW", 0)))
        close_p = _safe_float(norm.get("CLOSE_PRICE", norm.get("CLOSE", 0)))
        vwap = _safe_float(norm.get("AVG_PRICE", norm.get("VWAP", close_p)))
        if vwap <= 0:
            vwap = close_p
        volume = _safe_int(norm.get("TTL_TRD_QNTY", norm.get("VOLUME", 0)))
        turnover_lacs = _safe_float(norm.get("TURNOVER_LACS", 0))
        turnover_cr = round(turnover_lacs / 100.0, 4) if turnover_lacs > 0 else round((volume * vwap) / 1e7, 4)
        no_of_trades = _safe_int(norm.get("NO_OF_TRADES", norm.get("ACTION", 0)))
        deliv_qty = _safe_int(norm.get("DELIV_QTY", norm.get("DELIV QTY", 0)))
        deliv_pct = _safe_float(norm.get("DELIV_PER", norm.get("% DELIVERY", 0)))
        if deliv_pct <= 0 and volume > 0 and deliv_qty > 0:
            deliv_pct = round((deliv_qty / volume) * 100.0, 2)
        if close_p <= 0:
            continue
        parsed.append((sym, trade_date, series, prev_close, open_p, high_p, low_p, close_p, vwap, volume, turnover_cr, no_of_trades, deliv_qty, deliv_pct))
    return parsed


def upsert_eod_rows(rows: List[tuple], trade_date_label: Optional[str] = None) -> int:
    if not rows:
        return 0
    conn = get_db()
    try:
        conn.executemany(
            """
            INSERT INTO eod_data (
                symbol, trade_date, series, prev_close, open_price, high_price,
                low_price, close_price, vwap, volume, turnover_cr,
                no_of_trades, deliv_qty, deliv_pct
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol, trade_date) DO UPDATE SET
                series=excluded.series, prev_close=excluded.prev_close,
                open_price=excluded.open_price, high_price=excluded.high_price,
                low_price=excluded.low_price, close_price=excluded.close_price,
                vwap=excluded.vwap, volume=excluded.volume,
                turnover_cr=excluded.turnover_cr, no_of_trades=excluded.no_of_trades,
                deliv_qty=excluded.deliv_qty, deliv_pct=excluded.deliv_pct
            """,
            rows,
        )
        sym_set = {(r[0], r[0], r[2]) for r in rows}
        conn.executemany(
            "INSERT OR IGNORE INTO symbols (symbol, name, series, isin, is_etf) VALUES (?, ?, ?, '', 0)",
            list(sym_set),
        )
        if trade_date_label:
            conn.execute(
                """
                INSERT INTO sync_log (trade_date, row_count, synced_at)
                VALUES (?, ?, ?)
                ON CONFLICT(trade_date) DO UPDATE SET
                    row_count=excluded.row_count, synced_at=excluded.synced_at
                """,
                (trade_date_label, len(rows), datetime.now().isoformat(timespec="seconds")),
            )
        conn.commit()
    finally:
        conn.close()
    return len(rows)


def run_background_sync(lookback_days: int = 90) -> None:
    if not SYNC_LOCK.acquire(blocking=False):
        return
    try:
        SYNC_STATE.update({
            "running": True, "stage": "symbols",
            "message": "Fetching all NSE listed companies & ETFs...",
            "completed": 0, "total": 0, "synced_days": 0, "last_error": None,
        })
        opener = _make_opener()
        SYNC_STATE["symbols_loaded"] = sync_symbol_master(opener)

        today = date.today()
        candidates = [today - timedelta(days=o) for o in range(lookback_days + 1) if (today - timedelta(days=o)).weekday() < 5]
        conn = get_db()
        try:
            existing = {r["trade_date"] for r in conn.execute("SELECT trade_date FROM sync_log WHERE row_count > 0").fetchall()}
        finally:
            conn.close()

        pending = [d for d in candidates if d.strftime("%Y-%m-%d") not in existing]
        SYNC_STATE.update({
            "stage": "bhavcopy", "total": len(pending), "completed": 0,
            "message": f"Syncing {len(pending)} trading days from NSE Bhavcopy + Delivery...",
        })

        synced_days = 0
        for idx, d in enumerate(pending, start=1):
            iso_date = d.strftime("%Y-%m-%d")
            url = NSE_BHAV_FULL_URL.format(ddmmyyyy=d.strftime("%d%m%Y"))
            SYNC_STATE["message"] = f"Downloading {iso_date} ({idx}/{len(pending)})..."
            try:
                txt = _http_get_text(opener, url, timeout=15)
                if txt and "SYMBOL" in txt[:300].upper():
                    parsed = parse_bhavcopy_full_csv(txt, fallback_date=iso_date)
                    if parsed:
                        upsert_eod_rows(parsed, trade_date_label=iso_date)
                        synced_days += 1
            except Exception as exc:
                SYNC_STATE["last_error"] = f"{iso_date}: {exc}"
            SYNC_STATE["completed"] = idx
            SYNC_STATE["synced_days"] = synced_days
            time.sleep(0.18)

        SYNC_STATE.update({
            "running": False, "stage": "done",
            "message": f"Sync complete! {synced_days} new trading days synced.",
        })
    except Exception as exc:
        SYNC_STATE.update({"running": False, "stage": "error", "message": f"Sync failed: {exc}", "last_error": str(exc)})
    finally:
        SYNC_LOCK.release()


# ---------------------------------------------------------------------------
# Optional NSE Bhavcopy Redis MCP HTTP Client
# ---------------------------------------------------------------------------
def call_mcp_tool(tool_name: str, arguments: Dict[str, Any]) -> Any:
    settings = get_settings()
    url = (settings.get("mcp_server_url") or "").strip()
    if not url:
        raise RuntimeError("MCP_SERVER_URL is not configured.")
    headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
    token = (settings.get("mcp_auth_token") or "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = json.dumps({
        "jsonrpc": "2.0",
        "id": int(time.time() * 1000),
        "method": "tools/call",
        "params": {"name": tool_name, "arguments": arguments},
    }).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if "error" in data:
        raise RuntimeError(str(data["error"]))
    result = data.get("result", {})
    content = result.get("content", [])
    if isinstance(content, list) and content:
        text = content[0].get("text", "")
        try:
            return json.loads(text)
        except Exception:
            return text
    return result


# ---------------------------------------------------------------------------
# Cash Screener Calculation Engine
# ---------------------------------------------------------------------------
ROLLING_WINDOWS = [
    ("One Days", 1), ("Three Days", 3), ("Five Days", 5),
    ("Ten Days", 10), ("Fifteen Days", 15), ("Twenty Days", 20), ("Fifty Days", 50),
]


def _mean(vals: List[float]) -> float:
    return sum(vals) / len(vals) if vals else 0.0


def compute_symbol_analysis(symbol: str, rows_desc: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not rows_desc:
        return {"symbol": symbol, "rows": [], "rolling": [], "baseline": {}, "hasDelivery": False}

    has_delivery = any((r.get("deliv_qty", 0) or 0) > 0 for r in rows_desc)
    avg_vol = _mean([float(r["volume"]) for r in rows_desc]) or 1.0
    avg_trades = _mean([float(r.get("no_of_trades", 0) or 0) for r in rows_desc])
    avg_turnover_cr = _mean([float(r.get("turnover_cr", 0) or 0) for r in rows_desc]) or 1.0

    enriched: List[Dict[str, Any]] = []
    for r in rows_desc:
        prev_c = float(r["prev_close"]) or float(r["close_price"])
        close_p = float(r["close_price"])
        vwap = float(r["vwap"]) or close_p
        vol = int(r["volume"])
        deliv_qty = int(r.get("deliv_qty", 0) or 0)
        deliv_pct = float(r.get("deliv_pct", 0.0) or 0.0)
        if has_delivery and deliv_pct <= 0 and vol > 0:
            deliv_pct = round((deliv_qty / vol) * 100.0, 2)
        vol_idx_pct = round((vol / avg_vol) * 100.0, 2)

        turnover_cr = float(r.get("turnover_cr", 0.0) or 0.0) or round((vol * vwap) / 1e7, 2)
        deliv_in_cr = round((deliv_qty * vwap) / 1e7, 2) if has_delivery else round(turnover_cr, 2)
        trades = int(r.get("no_of_trades", 0) or 0)
        action_score = int(round((trades / avg_trades) * 100.0)) if (avg_trades > 0 and trades > 0) else int(round((turnover_cr / avg_turnover_cr) * 100.0))
        price_cng = round(close_p - prev_c, 2)
        pct_price_cng = round(((close_p - prev_c) / prev_c) * 100.0, 2) if prev_c > 0 else 0.0

        enriched.append({
            "date": r["trade_date"], "symbol": symbol,
            "prevClose": round(prev_c, 2), "close": round(close_p, 2), "vwap": round(vwap, 2),
            "priceCng": price_cng, "pctPriceCng": pct_price_cng,
            "delivPct": round(deliv_pct if has_delivery else vol_idx_pct, 2),
            "action": action_score, "delivInCr": deliv_in_cr,
            "delivQty": deliv_qty, "volume": vol, "turnoverCr": round(turnover_cr, 2),
        })

    base_dp = round(_mean([x["delivPct"] for x in enriched]), 2)
    base_act = int(round(_mean([x["action"] for x in enriched])))
    base_dcr = round(_mean([x["delivInCr"] for x in enriched]), 2)
    base_dqty = int(round(_mean([x["delivQty"] for x in enriched])))
    base_vol = int(round(_mean([x["volume"] for x in enriched])))

    for i, row in enumerate(enriched):
        older = enriched[i + 1 : i + 11]
        older_avg = _mean([x["delivInCr"] for x in older]) if older else 0.0
        row["avgDelivChg"] = round(((row["delivInCr"] / older_avg) - 1.0) * 100.0, 2) if older_avg > 0 else 0.0
        is_jacpot = row["delivPct"] > base_dp and row["action"] > base_act and row["delivInCr"] > base_dcr and row["close"] >= row["vwap"]
        is_up = (row["delivPct"] > base_dp and row["action"] > base_act) or (row["avgDelivChg"] >= 35.0 and row["close"] >= row["vwap"])
        row["result"] = "JACPOT" if is_jacpot else ("^" if is_up else "---")

    n = len(enriched)
    rolling = []
    for label, w in ROLLING_WINDOWS:
        sl = enriched[: min(w, n)]
        if w == 1:
            pct_w = sl[0]["pctPriceCng"]
        else:
            old_p = sl[-1]["prevClose"] or sl[-1]["close"]
            pct_w = round(((sl[0]["close"] - old_p) / old_p) * 100.0, 2) if old_p > 0 else 0.0
        rolling.append({
            "label": label, "days": w, "pctPriceCng": pct_w,
            "delivPct": round(_mean([x["delivPct"] for x in sl]), 2),
            "action": int(round(_mean([x["action"] for x in sl]))),
            "delivInCr": round(_mean([x["delivInCr"] for x in sl]), 2),
            "delivQty": int(round(_mean([x["delivQty"] for x in sl]))),
            "volume": int(round(_mean([x["volume"] for x in sl]))),
        })

    latest, oldest = enriched[0], enriched[-1]
    period_ret = round(((latest["close"] - oldest["close"]) / oldest["close"]) * 100.0, 2) if oldest["close"] > 0 else 0.0
    return {
        "symbol": symbol, "hasDelivery": has_delivery, "tradingDays": n,
        "latestDate": latest["date"], "earliestDate": oldest["date"],
        "lastClose": latest["close"], "lastChange": latest["priceCng"],
        "lastChangePct": latest["pctPriceCng"], "periodReturnPct": period_ret,
        "baseline": {"delivPct": base_dp, "action": base_act, "delivInCr": base_dcr, "delivQty": base_dqty, "volume": base_vol},
        "rolling": rolling, "rows": enriched,
    }


def compute_market_jacpots(target_date: Optional[str] = None, days_filter: Optional[str] = None, search_q: Optional[str] = None, limit: int = 500) -> Dict[str, Any]:
    conn = get_db()
    try:
        available_dates = [r["trade_date"] for r in conn.execute("SELECT DISTINCT trade_date FROM eod_data ORDER BY trade_date DESC LIMIT 45").fetchall()]
        if not available_dates:
            return {"dates": [], "selectedDate": None, "rows": [], "totalScanned": 0, "totalMatches": 0}
        sel_date = target_date if (target_date and target_date in available_dates) else available_dates[0]
        all_rows = conn.execute(
            """
            SELECT symbol, trade_date, prev_close, close_price, vwap, volume,
                   turnover_cr, no_of_trades, deliv_qty, deliv_pct
            FROM eod_data WHERE trade_date <= ?
            ORDER BY symbol ASC, trade_date DESC
            """,
            (sel_date,),
        ).fetchall()
    finally:
        conn.close()

    grouped: Dict[str, List[sqlite3.Row]] = {}
    for r in all_rows:
        lst = grouped.setdefault(r["symbol"], [])
        if len(lst) < 60:
            lst.append(r)

    q_upper = (search_q or "").strip().upper()
    day_buckets = [("1 Day", 1), ("5 Day", 5), ("20 Day", 20), ("50 Day", 50)]
    if days_filter and days_filter != "ALL":
        day_buckets = [b for b in day_buckets if b[0] == days_filter]

    results: List[Dict[str, Any]] = []
    for sym, srows in grouped.items():
        if q_upper and q_upper not in sym:
            continue
        if len(srows) < 5 or srows[0]["trade_date"] != sel_date:
            continue
        has_deliv = any((x["deliv_qty"] or 0) > 0 for x in srows)
        avg_vol = _mean([float(x["volume"]) for x in srows]) or 1.0
        deliv_crs = [((x["deliv_qty"] * (x["vwap"] or x["close_price"])) / 1e7) if has_deliv else float(x["turnover_cr"]) for x in srows]
        deliv_pcts = [float(x["deliv_pct"]) if has_deliv else (float(x["volume"]) / avg_vol) * 100.0 for x in srows]
        trades_list = [float(x["no_of_trades"] or 0) for x in srows]
        avg_trades = _mean(trades_list)
        avg_turn = _mean([float(x["turnover_cr"]) for x in srows]) or 1.0
        actions = [(t / avg_trades) * 100.0 if (avg_trades > 0 and t > 0) else (float(x["turnover_cr"]) / avg_turn) * 100.0 for x, t in zip(srows, trades_list)]

        base_dp, base_act, base_dcr = _mean(deliv_pcts), _mean(actions), _mean(deliv_crs)
        if base_dcr < 0.25:
            continue
        latest_close = float(srows[0]["close_price"])
        latest_vwap = float(srows[0]["vwap"] or latest_close)
        if latest_close < latest_vwap:
            continue

        for label, w in day_buckets:
            if len(srows) < min(w, 5):
                continue
            w_dp, w_act, w_dcr = _mean(deliv_pcts[:w]), _mean(actions[:w]), _mean(deliv_crs[:w])
            if w_dp > base_dp and w_act > base_act and w_dcr > base_dcr:
                results.append({
                    "date": sel_date, "days": label, "symbol": sym, "result": "JACKPOT",
                    "close": round(latest_close, 2), "delivPct": round(w_dp, 2),
                    "action": int(round(w_act)), "delivInCr": round(w_dcr, 2),
                })

    results.sort(key=lambda x: (x["delivInCr"], x["action"]), reverse=True)
    return {
        "dates": available_dates, "selectedDate": sel_date,
        "totalScanned": len(grouped), "totalMatches": len(results),
        "rows": results[:limit],
    }


# ---------------------------------------------------------------------------
# Pure-Python HTTP Request Handler
# ---------------------------------------------------------------------------
def _resolve_asset(name: str) -> Path:
    clean = Path(name).name
    for candidate in (STATIC_DIR / clean, BASE_DIR / clean):
        if candidate.exists() and candidate.is_file():
            return candidate
    return STATIC_DIR / clean


class ScreenerHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:
        return  # Keep console clean on Android Termux & Windows

    def _send_json(self, obj: Any, status: int = 200) -> None:
        raw = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(raw)

    def _send_file(self, path: Path) -> None:
        if not path.exists() or not path.is_file():
            self.send_error(HTTPStatus.NOT_FOUND, "Not found")
            return
        ctype, _ = mimetypes.guess_type(str(path))
        if path.suffix == ".json":
            ctype = "application/manifest+json"
        elif path.suffix == ".js":
            ctype = "application/javascript"
        raw = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", ctype or "application/octet-stream")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(raw)

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/healthz":
            self._send_json({"status": "ok"})
            return

        if path == "/":
            self._send_file(_resolve_asset("index.html"))
            return
        if path == "/manifest.json":
            self._send_file(_resolve_asset("manifest.json"))
            return
        if path == "/sw.js":
            self._send_file(_resolve_asset("sw.js"))
            return
        if path.startswith("/static/"):
            rel = path[len("/static/"):].lstrip("/")
            self._send_file(_resolve_asset(rel))
            return

        if path == "/api/status":
            conn = get_db()
            try:
                sym_count = conn.execute("SELECT COUNT(*) FROM symbols").fetchone()[0]
                eod_syms = conn.execute("SELECT COUNT(DISTINCT symbol) FROM eod_data").fetchone()[0]
                ds = conn.execute("SELECT MIN(trade_date) AS min_d, MAX(trade_date) AS max_d, COUNT(DISTINCT trade_date) AS days FROM eod_data").fetchone()
            finally:
                conn.close()
            lan_ip = get_lan_ip()
            self._send_json({
                "symbolsMasterCount": sym_count,
                "symbolsWithDataCount": eod_syms,
                "earliestDate": ds["min_d"],
                "latestDate": ds["max_d"],
                "tradingDays": ds["days"],
                "lanUrl": f"http://{lan_ip}:{PORT}",
                "sync": dict(SYNC_STATE),
                "settings": get_settings(),
            })
            return

        if path == "/api/sync/status":
            self._send_json(dict(SYNC_STATE))
            return

        if path == "/api/settings":
            self._send_json(get_settings())
            return

        if path == "/api/symbols":
            q = (qs.get("q", [""])[0]).strip().upper()
            limit = min(200, max(1, int(qs.get("limit", ["40"])[0])))
            conn = get_db()
            try:
                if not q:
                    rows = conn.execute(
                        """
                        SELECT s.symbol, s.name, s.is_etf,
                               EXISTS(SELECT 1 FROM eod_data e WHERE e.symbol = s.symbol) AS has_data
                        FROM symbols s ORDER BY has_data DESC, s.is_etf DESC, s.symbol ASC LIMIT ?
                        """,
                        (limit,),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT s.symbol, s.name, s.is_etf,
                               EXISTS(SELECT 1 FROM eod_data e WHERE e.symbol = s.symbol) AS has_data
                        FROM symbols s
                        WHERE UPPER(s.symbol) LIKE ? OR UPPER(s.name) LIKE ?
                        ORDER BY CASE WHEN UPPER(s.symbol) = ? THEN 0 WHEN UPPER(s.symbol) LIKE ? THEN 1 ELSE 2 END,
                                 has_data DESC, s.symbol ASC
                        LIMIT ?
                        """,
                        (f"%{q}%", f"%{q}%", q, f"{q}%", limit),
                    ).fetchall()
            finally:
                conn.close()
            self._send_json({
                "source": "nse_direct",
                "items": [{"symbol": r["symbol"], "name": r["name"], "isEtf": bool(r["is_etf"]), "hasData": bool(r["has_data"])} for r in rows],
            })
            return

        if path.startswith("/api/analysis/"):
            sym = urllib.parse.unquote(path[len("/api/analysis/"):]).strip().upper()
            limit = min(250, max(5, int(qs.get("limit", ["65"])[0])))
            conn = get_db()
            try:
                rows = conn.execute(
                    """
                    SELECT trade_date, prev_close, open_price, high_price, low_price,
                           close_price, vwap, volume, turnover_cr, no_of_trades, deliv_qty, deliv_pct
                    FROM eod_data WHERE symbol = ? ORDER BY trade_date DESC LIMIT ?
                    """,
                    (sym, limit),
                ).fetchall()
                meta = conn.execute("SELECT name FROM symbols WHERE symbol = ?", (sym,)).fetchone()
            finally:
                conn.close()
            if not rows:
                self._send_json({"detail": f"Symbol '{sym}' ka data nahi mila. Pehle Sync tap karein."}, status=404)
                return
            out = compute_symbol_analysis(sym, [dict(r) for r in rows])
            out["companyName"] = meta["name"] if meta else sym
            out["source"] = "nse_direct"
            self._send_json(out)
            return

        if path == "/api/jacpots":
            d_str = qs.get("date", [None])[0]
            days = qs.get("days", ["ALL"])[0]
            q = qs.get("q", [""])[0]
            limit = min(2000, max(10, int(qs.get("limit", ["500"])[0])))
            self._send_json(compute_market_jacpots(target_date=d_str, days_filter=days, search_q=q, limit=limit))
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Endpoint not found")

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw_body = self.rfile.read(length) if length > 0 else b""

        if path == "/api/sync":
            days = min(180, max(5, int(qs.get("lookback_days", [str(DEFAULT_LOOKBACK_DAYS)])[0])))
            if SYNC_STATE["running"]:
                self._send_json({"started": False, "message": "Sync already in progress.", "sync": dict(SYNC_STATE)})
                return
            threading.Thread(target=run_background_sync, args=(days,), daemon=True).start()
            self._send_json({"started": True, "message": "NSE Bhavcopy + Delivery sync started.", "sync": dict(SYNC_STATE)})
            return

        if path == "/api/settings":
            try:
                payload = json.loads(raw_body.decode("utf-8") or "{}")
            except Exception:
                payload = {}
            self._send_json(save_settings(payload))
            return

        if path == "/api/upload-csv":
            text = raw_body.decode("utf-8-sig", errors="replace")
            parsed_rows = parse_bhavcopy_full_csv(text)
            if not parsed_rows:
                self._send_json({"detail": "CSV parse nahi ho paya. Please NSE sec_bhavdata_full CSV select karein."}, status=400)
                return
            count = upsert_eod_rows(parsed_rows)
            self._send_json({"uploadedRows": count})
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Endpoint not found")


def maybe_auto_sync_on_start() -> None:
    if os.environ.get("AUTO_SYNC_ON_START", "0") != "1":
        return
    conn = get_db()
    try:
        days = conn.execute("SELECT COUNT(DISTINCT trade_date) FROM eod_data").fetchone()[0]
    finally:
        conn.close()
    if days == 0:
        threading.Thread(target=run_background_sync, args=(DEFAULT_LOOKBACK_DAYS,), daemon=True).start()


def main() -> None:
    maybe_auto_sync_on_start()
    lan_ip = get_lan_ip()
    print("=" * 58)
    print("  NSE Cash Screener — Android Mobile & PC Live Server")
    print("=" * 58)
    print(f"  Local URL  : http://127.0.0.1:{PORT}")
    print(f"  Android URL: http://{lan_ip}:{PORT}  (Same Wi-Fi)")
    print("  Install App: Open in Chrome -> 3 dots -> 'Install app'")
    print("=" * 58)
    server = ThreadingHTTPServer((HOST, PORT), ScreenerHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nServer stopped.")
        server.server_close()


if __name__ == "__main__":
    main()
