#!/usr/bin/env python3
# ==========================================================================
#  ANGEL ONE 1-MIN RECORDER  ->  HUGGING FACE DATASET   (GitHub Actions)
#  - Auto login: client code + PIN + TOTP secret (no Supabase, no manual token)
#  - 3 SmartWebSocketV2 connections (max 1000 tokens each, never exceeded)
#  - Same root/expiry bucket always lives on ONE websocket (fixed layout)
#  - Option strikes are re-centred when ATM moves > REBAL_THRESHOLD strikes
#  - Uploads exact SQL (history_buckets_fyers INSERTs), per websocket, per batch
#  - Two sessions: morning (09:14-12:34) and afternoon (12:35-15:46), hand-off
#    through a tiny marker file in the HF dataset.  Read CONTEXT.txt first.
#  SESSION env: morning | afternoon | check (login + universe + 30s of ticks,
#  nothing uploaded)
# ==========================================================================
import os, sys, io, re, json, time, gzip, signal, queue, bisect, threading
from datetime import datetime, timedelta, timezone

import requests
import pandas as pd
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

IST = timezone(timedelta(hours=5, minutes=30))
STOP_EVENT = threading.Event()


def now_ist():
    return datetime.now(IST)


def log(msg):
    print(f"[{now_ist():%H:%M:%S}] {msg}", flush=True)


def env(name, default=""):
    return (os.getenv(name) or default).strip()


# ==========================================================================
# 1. CONFIG (all secrets come from GitHub Actions secrets / variables)
# ==========================================================================
SESSION = env("SESSION", "morning").lower()          # morning | afternoon | check
API_KEY = env("ANGEL_API_KEY")
CLIENT_CODE = env("ANGEL_CLIENT_CODE")
PIN = env("ANGEL_PIN")
TOTP_SECRET = env("ANGEL_TOTP_SECRET").replace(" ", "")
HF_TOKEN = env("HF_TOKEN")
HF_REPO_ID = env("HF_REPO_ID")                       # e.g. "yourname/angel-1min"

BATCH_MIN = max(1, int(env("BATCH_MINUTES", "5")))   # minutes per uploaded file
GZIP_UPLOAD = env("GZIP_UPLOAD", "0") == "1"
HOLIDAYS = {x.strip() for x in env("HOLIDAYS").split(",") if x.strip()}   # YYYY-MM-DD,...
REBAL_THRESHOLD = int(env("REBAL_THRESHOLD", "2"))   # re-centre when ATM moved MORE than this many strikes
STK_ATM_N = int(env("STK_ATM_N", "10"))              # stock options: ATM +/- N strikes
IDX_ATM_N = int(env("IDX_ATM_N", "40"))              # index options: ATM +/- N strikes
TOP_N = {"NIFTY50": 10, "BANKNIFTY": 7, "SENSEX": 10}

# first recorded minute, last recorded minute (IST).  Last minute label 15:46 = 15:46:00-15:46:50
WINDOWS = {"morning": ((9, 14), (12, 34)), "afternoon": ((12, 35), (15, 46)), "check": ((0, 0), (23, 59))}
HANDOFF_DEADLINE = (12, 35, 20)                      # afternoon proceeds anyway after this

ANGEL_MASTER_URL = "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"
ANGEL_QUOTE_URL = "https://apiconnect.angelone.in/rest/secure/angelbroking/market/v1/quote/"
ANGEL_MAX_CONN = 3
ANGEL_PER_CONN = 1000
HDR = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
TABLE_MAIN = "history_buckets_fyers"
OUT_DIR = "out"                                      # local copy of every file (uploaded as workflow artifact)


def at(h, m, s=0):
    return now_ist().replace(hour=h, minute=m, second=s, microsecond=0)


def wait_until(dt):
    while not STOP_EVENT.is_set():
        rem = (dt - now_ist()).total_seconds()
        if rem <= 0:
            return True
        STOP_EVENT.wait(min(rem, 1.0))
    return False


def market_close_hm():
    return (15, 45)


def market_open():
    n = now_ist()
    return at(9, 15) <= n <= at(*market_close_hm())


# ==========================================================================
# 2. SHARED STATE
# ==========================================================================
CREDS = {}
BUCKET_SPECS = []        # [{root, exchange, expiry, instruments{key:sym}, prio, ws, opt{...}}]
ALL_KEYS = {}            # key "exchType|token" -> subscription mode
STATE_MEMORY = {}        # key -> {ltp, vol, oi, tbq, tsq, src, t}
STATE_LOCK = threading.Lock()
FEEDS = []
TICKS = {"n": 0}
RECORDING = threading.Event()
TV_RAW = {}              # sym -> TradingView values, for the date-wise constituents file


# ==========================================================================
# 3. HUGGING FACE HELPERS
# ==========================================================================
_HF = {"api": None}


def hf_api():
    if _HF["api"] is None:
        from huggingface_hub import HfApi
        _HF["api"] = HfApi(token=HF_TOKEN)
    return _HF["api"]


def hf_enabled():
    return SESSION != "check" and bool(HF_TOKEN and HF_REPO_ID)


def hf_exists(path):
    try:
        return bool(hf_api().file_exists(repo_id=HF_REPO_ID, filename=path, repo_type="dataset"))
    except Exception:
        return False


def hf_put_bytes(path, data, msg):
    hf_api().upload_file(path_or_fileobj=data, path_in_repo=path, repo_id=HF_REPO_ID,
                         repo_type="dataset", commit_message=msg)


def hf_get_json(path):
    try:
        from huggingface_hub import hf_hub_download
        p = hf_hub_download(repo_id=HF_REPO_ID, filename=path, repo_type="dataset",
                            token=HF_TOKEN, force_download=True)
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


UPLOAD_Q = queue.Queue()


def uploader():
    """Single background thread: one HF commit per batch (all websockets' files together)."""
    from huggingface_hub import CommitOperationAdd
    pending = []
    while True:
        item = UPLOAD_Q.get()
        if item is None:
            UPLOAD_Q.task_done()
            break
        files, msg = item
        files = pending + files
        ok = False
        for attempt in range(1, 6):
            try:
                hf_api().create_commit(
                    repo_id=HF_REPO_ID, repo_type="dataset", commit_message=msg,
                    operations=[CommitOperationAdd(path_in_repo=p, path_or_fileobj=b) for p, b in files])
                ok = True
                log(f"HF commit OK: {len(files)} file(s) | {msg}")
                break
            except Exception as e:
                log(f"HF commit attempt {attempt}/5 failed: {str(e)[:160]}")
                time.sleep(min(60, 5 * 2 ** attempt))
        pending = [] if ok else files[-60:]      # retried together with the next batch
        if not ok:
            log("HF upload failed; files are still in out/ (workflow artifact) and will be retried with the next batch.")
        UPLOAD_Q.task_done()


# ==========================================================================
# 4. ANGEL ONE LOGIN (client code + PIN + TOTP) - no stored token needed
# ==========================================================================
def angel_login():
    from SmartApi import SmartConnect
    import pyotp
    sc = SmartConnect(api_key=API_KEY)
    last = ""
    for attempt in range(1, 4):
        code = pyotp.TOTP(TOTP_SECRET).now()
        d = None
        try:
            d = sc.generateSession(CLIENT_CODE, PIN, code)
        except Exception as e:
            last = str(e)[:150]
        if d and d.get("status"):
            data = d["data"]
            jwt = re.sub(r"^Bearer\s+", "", str(data.get("jwtToken", "")), flags=re.I)
            feed = data.get("feedToken") or sc.getfeedToken()
            if not (jwt and feed):
                raise RuntimeError("Login succeeded but jwt/feed token missing in response.")
            log("Angel login OK (TOTP).")
            return {"jwt": jwt, "feed_token": feed}
        if d:
            last = str(d.get("message") or d.get("errorcode") or d)[:150]
        log(f"Angel login attempt {attempt}/3 failed: {last}")
        # Retry only for a TOTP problem (next 30s window). Wrong PIN/API key => stop, avoid account lock.
        if "totp" not in last.lower():
            break
        time.sleep(30 - (time.time() % 30) + 1.5)
    raise RuntimeError(f"Angel login failed: {last}")


# ==========================================================================
# 5. UNIVERSE BUILDER (100% dynamic: constituents, strikes, expiries)
# ==========================================================================
def retry(fn, n=3, wait=3):
    for i in range(n):
        try:
            return fn()
        except Exception as e:
            if i == n - 1:
                raise
            log(f"retry {i + 1}/{n - 1} after error: {str(e)[:120]}")
            time.sleep(wait)


def load_nifty_csv(urls):
    for url in urls:
        try:
            r = requests.get(url, headers=HDR, timeout=15)
            if r.status_code == 200 and "Symbol" in r.text:
                df = pd.read_csv(io.StringIO(r.text))
                return [s for s in df["Symbol"].dropna().astype(str).str.strip().str.upper().tolist() if s and s != "NAN"]
        except Exception:
            pass
    raise RuntimeError(f"Failed to load CSV from {urls}")


def fetch_tv_data(symbols):
    tv_to_nse = {}
    for s in symbols:
        tv_to_nse[f"NSE:{s}"] = s
        tv_to_nse[f"NSE:{s.replace('-', '_').replace('&', '_')}"] = s
    idx_tickers = {"NSE:NIFTY": "NIFTY", "NSE:BANKNIFTY": "BANKNIFTY", "BSE:SENSEX": "SENSEX"}
    all_tickers = list(dict.fromkeys(list(tv_to_nse.keys()) + list(idx_tickers.keys())))
    resp = requests.post(
        "https://scanner.tradingview.com/india/scan",
        json={"symbols": {"tickers": all_tickers}, "columns": ["close", "float_shares_outstanding", "market_cap_basic"]},
        headers={"User-Agent": HDR["User-Agent"], "Content-Type": "application/json"}, timeout=25)
    resp.raise_for_status()
    spots, ffmc, idx_spots = {}, {}, {}
    for item in resp.json().get("data", []):
        tkr = item.get("s")
        close, fl, mcap = item.get("d", [None, None, None])
        if tkr in idx_tickers:
            idx_spots[idx_tickers[tkr]] = float(close) if close else 0.0
            continue
        sym = tv_to_nse.get(tkr)
        if not sym:
            continue
        val = float(close) * float(fl) if close and fl else float(mcap or 0)
        if val >= TV_RAW.get(sym, {}).get("ffmc", 0.0):
            TV_RAW[sym] = {"close": close, "float_shares": fl, "market_cap": mcap, "ffmc": val,
                           "basis": "float" if close and fl else ("mcap" if mcap else "none")}
        if close:
            spots[sym] = float(close)
        if close and fl:
            ffmc[sym] = max(ffmc.get(sym, 0.0), float(close) * float(fl))
        elif mcap:
            ffmc[sym] = max(ffmc.get(sym, 0.0), float(mcap))
        else:
            ffmc.setdefault(sym, 0.0)
    return spots, ffmc, idx_spots


def live_constituents(nse_isin_to_sym, bse_code_to_isin, bse_sym_to_isin):
    n50 = load_nifty_csv(["https://www.niftyindices.com/IndexConstituent/ind_nifty50list.csv",
                          "https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv"])
    bnk = load_nifty_csv(["https://www.niftyindices.com/IndexConstituent/ind_niftybanklist.csv",
                          "https://nsearchives.nseindia.com/content/indices/ind_niftybanklist.csv"])
    html = requests.get("https://en.wikipedia.org/wiki/List_of_BSE_SENSEX_companies", headers=HDR, timeout=20).text
    tbl = next(t for t in pd.read_html(io.StringIO(html)) if "Symbol" in t.columns and "Ticker" in t.columns)
    sx = []
    for _, row in tbl.dropna(subset=["Symbol", "Ticker"]).iterrows():
        raw_sym = str(row["Symbol"]).strip().upper()
        if raw_sym in ("", "NAN"):
            continue
        code = str(row["Ticker"]).split(".")[0].strip()
        bo_sym = raw_sym.replace(".BO", "").strip()
        isin = bse_code_to_isin.get(code) or bse_sym_to_isin.get(bo_sym, "")
        nsym = nse_isin_to_sym.get(isin, bo_sym)
        if nsym and nsym != "NAN" and nsym not in sx:
            sx.append(nsym)
    if len(n50) < 45 or len(bnk) < 10 or len(sx) < 25:
        raise RuntimeError(f"Constituent lists look incomplete ({len(n50)}/{len(bnk)}/{len(sx)})")
    return {"NIFTY50": n50, "BANKNIFTY": bnk, "SENSEX": sx}


def nearest_idx(ks, spot):
    i = bisect.bisect_left(ks, spot)
    if i <= 0:
        return 0
    if i >= len(ks):
        return len(ks) - 1
    return i if (ks[i] - spot) < (spot - ks[i - 1]) else i - 1


def save_dated_constituents(groups, source, index_weights):
    """constituents/YYYY-MM-DD.json: every index stock with weightage + TradingView values.
    Morning writes it; afternoon writes it only if the day's file is missing. Never stops the recorder."""
    if not hf_enabled():
        return
    try:
        day = now_ist().strftime("%Y-%m-%d")
        path = f"constituents/{day}.json"
        if SESSION != "morning" and hf_exists(path):
            return
        for idx_name in ("NIFTY50", "BANKNIFTY", "SENSEX"):
            if not any(TV_RAW.get(s, {}).get("ffmc") for s in groups[idx_name]):
                log(f"No TradingView data for {idx_name}; {path} not written (avoids fake equal weights).")
                return
        snap = {"date": day, "source": source}
        for idx_name in ("NIFTY50", "BANKNIFTY", "SENSEX"):
            snap[idx_name] = [{"symbol": s, "weight_pct": round(w, 4), **TV_RAW.get(s, {})}
                              for s, w in index_weights(groups[idx_name]).items()]
        data = json.dumps(snap, indent=1).encode()
        retry(lambda: hf_put_bytes(path, data, f"{day} constituents"))
        log(f"Saved {path}")
    except Exception as e:
        log(f"Date-wise constituents save failed: {str(e)[:120]}")


def hf_get_json_retry(path, n=3):
    for i in range(n):
        data = hf_get_json(path)
        if data:
            return data
        if i < n - 1:
            time.sleep(3)
    return None


def load_tv(symbols):
    """TradingView with self-heal: live values first, last good values (_cache/tv_data.json) for anything missing.
    Never raises, so a TradingView problem cannot stop the recorder."""
    def fetch():
        res = fetch_tv_data(symbols)
        if not any(res[1].values()):
            raise RuntimeError("TradingView returned no stock data")
        return res

    try:
        spots, ffmc, idx_spots = retry(fetch)
    except Exception as e:
        log(f"TradingView failed ({str(e)[:100]}); using last good data.")
        spots, ffmc, idx_spots = {}, {}, {}
        TV_RAW.clear()
    today = now_ist().strftime("%Y-%m-%d")
    for row in TV_RAW.values():
        row["tv_date"] = today

    old = (hf_get_json_retry("_cache/tv_data.json") if hf_enabled() else None) or {}
    filled = 0
    for s in symbols:
        if ffmc.get(s, 0.0) > 0 and spots.get(s, 0.0) > 0:
            continue
        row = old.get("raw", {}).get(s)
        if row and old.get("spots", {}).get(s):
            TV_RAW[s], ffmc[s], spots[s] = row, row["ffmc"], old["spots"][s]
            filled += 1
    for name, value in old.get("idx_spots", {}).items():
        if not idx_spots.get(name):
            idx_spots[name] = value
    if filled:
        log(f"Used last good TradingView data for {filled} stock(s).")
    missing = [s for s in symbols if not ffmc.get(s)]
    if missing:
        log(f"WARNING: no TradingView data (live or cached) for {len(missing)} stock(s): {', '.join(missing[:8])}")

    if hf_enabled() and TV_RAW:
        try:
            cache = {"spots": {**old.get("spots", {}), **spots}, "idx_spots": idx_spots,
                     "raw": {**old.get("raw", {}), **TV_RAW}}
            hf_put_bytes("_cache/tv_data.json", json.dumps(cache).encode(), "cache tradingview data")
        except Exception as e:
            log(f"TradingView cache save failed: {str(e)[:100]}")
    return spots, ffmc, idx_spots


def build_universe():
    log("Loading Upstox instrument files (ISIN mapping)...")
    u_nse = retry(lambda: pd.read_json("https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz", compression="gzip"))
    u_bse = retry(lambda: pd.read_json("https://assets.upstox.com/market-quote/instruments/exchange/BSE.json.gz", compression="gzip"))
    u_nse_eq = u_nse[(u_nse["segment"] == "NSE_EQ") & (u_nse["instrument_type"] == "EQ")].copy()
    u_nse_eq["sym"] = u_nse_eq["trading_symbol"].astype(str).str.strip().str.upper()
    nse_isin_to_sym = dict(zip(u_nse_eq["isin"].astype(str).str.strip(), u_nse_eq["sym"]))
    nse_sym_to_isin = dict(zip(u_nse_eq["sym"], u_nse_eq["isin"].astype(str).str.strip()))
    u_bse_eq = u_bse[u_bse["segment"] == "BSE_EQ"].copy()
    rank = {"A": 0, "B": 1, "T": 2, "X": 3, "XT": 4}
    u_bse_eq["rk"] = u_bse_eq["instrument_type"].map(rank).fillna(9)
    u_bse_eq = u_bse_eq.sort_values("rk")
    codes = u_bse_eq["exchange_token"].astype(str).str.split(".").str[0]
    bse_isin_to_code = dict(zip(u_bse_eq["isin"].dropna().astype(str).str.strip(), codes))
    bse_code_to_isin = dict(zip(codes, u_bse_eq["isin"].astype(str).str.strip()))
    bse_sym_to_isin = dict(zip(u_bse_eq["trading_symbol"].astype(str).str.strip().str.upper(), u_bse_eq["isin"].astype(str).str.strip()))
    del u_nse, u_bse, u_nse_eq, u_bse_eq

    groups_source = "live"
    try:
        groups = retry(lambda: live_constituents(nse_isin_to_sym, bse_code_to_isin, bse_sym_to_isin), n=3)
        if hf_enabled() and SESSION == "morning":
            try:
                hf_put_bytes("_cache/constituents.json", json.dumps(groups).encode(), "cache constituents")
            except Exception:
                pass
    except Exception as e:
        log(f"Live constituents failed ({str(e)[:100]}); trying HF cache...")
        groups = hf_get_json_retry("_cache/constituents.json") if hf_enabled() else None
        groups_source = "cache"
        if not groups:
            raise
    n50, bnk, sx = groups["NIFTY50"], groups["BANKNIFTY"], groups["SENSEX"]
    all_syms = sorted(set(n50) | set(bnk) | set(sx))
    log(f"Constituents: NIFTY50={len(n50)} BANKNIFTY={len(bnk)} SENSEX={len(sx)} unique={len(all_syms)}")

    spots_map, ffmc_map, idx_spots = load_tv(all_syms)

    def index_weights(syms):
        tot = sum(ffmc_map.get(s, 0.0) for s in syms)
        w = {s: (ffmc_map.get(s, 0.0) / tot * 100.0) if tot > 0 else (100.0 / len(syms)) for s in syms}
        return dict(sorted(w.items(), key=lambda x: x[1], reverse=True))

    top_union = (set(list(index_weights(n50))[:TOP_N["NIFTY50"]])
                 | set(list(index_weights(bnk))[:TOP_N["BANKNIFTY"]])
                 | set(list(index_weights(sx))[:TOP_N["SENSEX"]]))

    save_dated_constituents(groups, groups_source, index_weights)

    log("Downloading Angel One scrip master...")
    rows = retry(lambda: requests.get(ANGEL_MASTER_URL, timeout=240).json())

    def fmt_strike(v):
        return str(int(v)) if float(v).is_integer() else ("%g" % v)

    v100 = v1 = 0
    for r in rows:
        if v100 + v1 >= 400:
            break
        seg = str(r.get("exch_seg", "")).upper()
        itype = str(r.get("instrumenttype", "")).upper()
        sym = str(r.get("symbol", ""))
        if seg in ("NFO", "BFO") and itype.startswith("OPT") and sym[-2:] in ("CE", "PE"):
            try:
                s = float(r.get("strike", 0) or 0)
                if s > 0:
                    if sym[:-2].endswith(fmt_strike(s / 100.0)): v100 += 1
                    if sym[:-2].endswith(fmt_strike(s)): v1 += 1
            except Exception:
                pass
    strike_div = 100.0 if v100 >= v1 else 1.0
    today_ms = int(now_ist().replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)

    nse_eq, bse_tok, bse_name, idx_spot_tok = {}, {}, {}, {}
    futs, opts = {}, {}
    for r in rows:
        seg = str(r.get("exch_seg", "") or "").upper()
        itype = str(r.get("instrumenttype", "") or "").upper()
        tok = str(r.get("token", "") or "").strip()
        sym = str(r.get("symbol", "") or "").strip()
        nm = str(r.get("name", "") or "").strip().upper()
        if not tok:
            continue
        if seg == "NSE":
            if itype == "AMXIDX":
                if nm in ("NIFTY", "NIFTY 50") or sym.upper() in ("NIFTY", "NIFTY 50"):
                    idx_spot_tok.setdefault("NIFTY", (f"1|{tok}", "NIFTY"))
                elif nm in ("BANKNIFTY", "NIFTY BANK") or sym.upper() in ("BANKNIFTY", "NIFTY BANK"):
                    idx_spot_tok.setdefault("BANKNIFTY", (f"1|{tok}", "BANKNIFTY"))
            elif sym.upper().endswith("-EQ"):
                nse_eq[sym[:-3].strip().upper()] = (f"1|{tok}", sym)
                if nm:
                    nse_eq.setdefault(nm, (f"1|{tok}", sym))
        elif seg == "BSE":
            if itype == "AMXIDX" and (nm == "SENSEX" or sym.upper() == "SENSEX"):
                idx_spot_tok.setdefault("SENSEX", (f"3|{tok}", "SENSEX"))
            else:
                bse_tok[tok] = (f"3|{tok}", sym)
                if nm:
                    bse_name.setdefault(nm, (f"3|{tok}", sym))
        elif seg in ("NFO", "BFO"):
            try:
                exp_dt = datetime.strptime(str(r.get("expiry", "") or "").strip(), "%d%b%Y").replace(hour=12, tzinfo=IST)
            except Exception:
                continue
            exp_ms = int(exp_dt.timestamp() * 1000)
            if exp_ms < today_ms:
                continue
            exp_str = exp_dt.strftime("%Y-%m-%d")
            et = 2 if seg == "NFO" else 4
            if itype.startswith("FUT"):
                futs.setdefault((seg, nm), []).append((exp_ms, exp_str, f"{et}|{tok}", sym))
            elif itype.startswith("OPT") and sym[-2:] in ("CE", "PE"):
                try:
                    k = float(r.get("strike", 0) or 0) / strike_div
                except Exception:
                    continue
                if k > 0:
                    ed = opts.setdefault((seg, nm), {}).setdefault(exp_ms, {"exp_str": exp_str, "strikes": {}})
                    ed["strikes"].setdefault(k, []).append((f"{et}|{tok}", sym))
    idx_spot_tok.setdefault("NIFTY", ("1|99926000", "NIFTY"))
    idx_spot_tok.setdefault("BANKNIFTY", ("1|99926009", "BANKNIFTY"))
    idx_spot_tok.setdefault("SENSEX", ("3|99919000", "SENSEX"))
    del rows

    specs, keys_mode = [], {}

    def add_spec(root, exch, expiry, insts, modes, prio, opt=None):
        if not insts:
            return
        for k in insts:
            keys_mode[k] = modes
        specs.append({"root": root, "exchange": exch, "expiry": expiry, "instruments": insts,
                      "prio": prio, "ws": 0, "opt": opt})

    def window(ks, centre, half):
        return ks[max(0, centre - half): min(len(ks), centre + half + 1)]

    # A. INDICES: spot, 2 futures, option chains
    for idx_name, exch, seg, n_exp in [("NIFTY", "NSE", "NFO", 8), ("BANKNIFTY", "NSE", "NFO", 1), ("SENSEX", "BSE", "BFO", 1)]:
        spot_key, spot_lbl = idx_spot_tok[idx_name]
        add_spec(idx_name, exch, "Index Spot", {spot_key: spot_lbl}, 1, 0)
        for _, f_exp, fk, fsym in sorted(futs.get((seg, idx_name), []), key=lambda x: x[0])[:2]:
            add_spec(idx_name, exch, f"Index Fut {f_exp}", {fk: fsym}, 3, 0)
        ref = idx_spots.get(idx_name, 0.0)
        for rank_i, exp_ms in enumerate(sorted(opts.get((seg, idx_name), {}).keys())[:n_exp]):
            ed = opts[(seg, idx_name)][exp_ms]
            ks = sorted(ed["strikes"].keys())
            if not ks:
                continue
            centre = nearest_idx(ks, ref if ref > 0 else ks[len(ks) // 2])
            insts = {ok: osym for k in window(ks, centre, IDX_ATM_N) for ok, osym in ed["strikes"][k]}
            om = {"spot_key": spot_key, "ks": ks, "strikes": ed["strikes"], "half": IDX_ATM_N, "centre": centre}
            add_spec(idx_name, exch, f"Option {ed['exp_str']}", insts, 3, 1 if rank_i == 0 else 2 + rank_i, om)

    # B. STOCKS: NSE cash, BSE cash, 2 futures, options for top-weight stocks
    for s in all_syms:
        nse_key = None
        if s in nse_eq:
            nse_key, nsym = nse_eq[s]
            add_spec(s, "NSE", "Stock Cash", {nse_key: nsym}, 2, 0)
        isin = nse_sym_to_isin.get(s, "")
        bcode = bse_isin_to_code.get(isin, "")
        bk = bsym = None
        if bcode and bcode in bse_tok:
            bk, bsym = bse_tok[bcode]
        elif s in bse_name:
            bk, bsym = bse_name[s]
        if bk:
            lbl = f"{s}-BSE" if (not bsym or bsym.endswith(("CE", "PE"))) else f"{bsym}-BSE"
            add_spec(s, "BSE", "Stock Cash", {bk: lbl}, 2, 0)
        fut_key = None
        for i, (_, f_exp, fk, fsym) in enumerate(sorted(futs.get(("NFO", s), []), key=lambda x: x[0])[:2]):
            add_spec(s, "NSE", f"Stock Fut {f_exp}", {fk: fsym}, 3, 0)
            if i == 0:
                fut_key = fk
        if s in top_union:
            exps = sorted(opts.get(("NFO", s), {}).keys())
            sp = spots_map.get(s, 0.0)
            if exps and sp > 0:
                ed = opts[("NFO", s)][exps[0]]
                ks = sorted(ed["strikes"].keys())
                if ks:
                    centre = nearest_idx(ks, sp)
                    insts = {ok: osym for k in window(ks, centre, STK_ATM_N) for ok, osym in ed["strikes"][k]}
                    om = {"spot_key": nse_key or fut_key, "ks": ks, "strikes": ed["strikes"], "half": STK_ATM_N, "centre": centre}
                    add_spec(s, "NSE", f"Option {ed['exp_str']}", insts, 3, 2, om)

    BUCKET_SPECS[:] = specs
    ALL_KEYS.clear()
    ALL_KEYS.update(keys_mode)
    log(f"Universe: {len(specs)} buckets/min, {sum(len(x['instruments']) for x in specs)} tokens wanted.")


# ==========================================================================
# 6. FIXED WEBSOCKET LAYOUT  (same root + expiry bucket always on ONE websocket)
# ==========================================================================
def assign_ws():
    cap_total = ANGEL_MAX_CONN * ANGEL_PER_CONN
    size = lambda sp: len(sp["instruments"])
    order = sorted(range(len(BUCKET_SPECS)), key=lambda i: (BUCKET_SPECS[i]["prio"], i))
    kept, used, dropped = [], 0, []
    for i in order:
        n = size(BUCKET_SPECS[i])
        if used + n <= cap_total:
            kept.append(i)
            used += n
        else:
            dropped.append(i)
    groups = {}
    for i in kept:
        groups.setdefault(BUCKET_SPECS[i]["root"], []).append(i)

    load = [0] * ANGEL_MAX_CONN
    place = {}

    def best_fit(n):
        fits = [w for w in range(ANGEL_MAX_CONN) if load[w] + n <= ANGEL_PER_CONN]
        return min(fits, key=lambda w: ANGEL_PER_CONN - load[w] - n) if fits else None

    for root, idxs in sorted(groups.items(), key=lambda kv: (-sum(size(BUCKET_SPECS[i]) for i in kv[1]), kv[0])):
        tot = sum(size(BUCKET_SPECS[i]) for i in idxs)
        w = best_fit(tot)
        if w is not None:                                     # whole root on one websocket
            for i in idxs:
                place[i] = w
            load[w] += tot
        else:                                                 # root too big (NIFTY): split by bucket
            for i in sorted(idxs, key=lambda i: (BUCKET_SPECS[i]["prio"], i)):
                w = best_fit(size(BUCKET_SPECS[i]))
                if w is None:
                    dropped.append(i)
                    continue
                place[i] = w
                load[w] += size(BUCKET_SPECS[i])

    keep_specs = []
    for i, sp in enumerate(BUCKET_SPECS):
        if i in place:
            sp["ws"] = place[i] + 1
            keep_specs.append(sp)
    if dropped:
        log(f"WARNING: {len(dropped)} low-priority bucket(s) dropped (3x1000 token cap): "
            + ", ".join(f"{BUCKET_SPECS[i]['root']} {BUCKET_SPECS[i]['expiry']}" for i in dropped[:8]))
    BUCKET_SPECS[:] = keep_specs
    wanted = {k for sp in BUCKET_SPECS for k in sp["instruments"]}
    for k in list(ALL_KEYS):
        if k not in wanted:
            del ALL_KEYS[k]
    for w in range(ANGEL_MAX_CONN):
        roots = sorted({sp["root"] for sp in BUCKET_SPECS if sp["ws"] == w + 1})
        log(f"Layout WS{w + 1}: {load[w]}/{ANGEL_PER_CONN} tokens | {len(roots)} roots | {', '.join(roots[:6])}{' ...' if len(roots) > 6 else ''}")


# ==========================================================================
# 7. LIVE FEED: websockets (subscribe / unsubscribe on the fly) + REST backfill
# ==========================================================================
class QuietSmartWS(SmartWebSocketV2):
    closing = False

    def _on_close(self, wsapp, *args):
        try:
            self.on_close(wsapp)
        except Exception:
            pass

    def _on_error(self, wsapp, error=None):
        if self.closing or STOP_EVENT.is_set():
            return
        try:
            self.on_error(error)
        except Exception:
            pass


def close_sws(sws):
    for attr, val in (("closing", True), ("RESUBSCRIBE_FLAG", False), ("MAX_RETRY_ATTEMPT", 0)):
        try:
            setattr(sws, attr, val)
        except Exception:
            pass
    try:
        sws.close_connection()
    except Exception:
        pass


def angel_on_data(*args):
    try:
        data = args[-1]
        if not isinstance(data, dict) or not data.get("token"):
            return
        key = f"{data.get('exchange_type')}|{data.get('token')}"
        now = time.time()
        with STATE_LOCK:
            cur = dict(STATE_MEMORY.get(key) or {"ltp": 0.0, "vol": 0.0, "oi": 0.0, "tbq": 0.0, "tsq": 0.0})
            cur["ltp"] = float(data.get("last_traded_price", 0) or 0) / 100.0
            m = data.get("subscription_mode")
            if m in (2, 3):
                cur["vol"] = float(data.get("volume_trade_for_the_day", 0) or 0)
                cur["tbq"] = float(data.get("total_buy_quantity", 0) or 0)
                cur["tsq"] = float(data.get("total_sell_quantity", 0) or 0)
            if m == 3:
                cur["oi"] = float(data.get("open_interest", 0) or 0)
            cur["src"] = "ws"
            cur["t"] = now
            STATE_MEMORY[key] = cur
            TICKS["n"] += 1
    except Exception:
        pass


def send_sub(sws, keys, action, idx):
    """action 1 = subscribe, action 0 = unsubscribe (Angel WebSocket 2.0). Chunks of 50 tokens."""
    by_mode = {}
    for k in keys:
        et, tok = str(k).split("|", 1)
        by_mode.setdefault(ALL_KEYS.get(k, 3), {}).setdefault(int(et), []).append(tok)
    for mode, by_et in by_mode.items():
        for et, toks in by_et.items():
            for i in range(0, len(toks), 50):
                sws.wsapp.send(json.dumps({
                    "correlationID": f"rec{idx:03d}", "action": action,
                    "params": {"mode": mode, "tokenList": [{"exchangeType": et, "tokens": toks[i:i + 50]}]}}))
                time.sleep(0.08)


class Feed:
    def __init__(self, idx):
        self.idx = idx
        self.keys = set()
        self.sws = None
        self.alive = False
        self.closing = False
        self.last_tick = 0.0
        self.last_try = 0.0

    def connect(self):
        if STOP_EVENT.is_set():
            return
        self.last_try = time.time()
        self.closing = False
        self.alive = False
        try:
            sws = QuietSmartWS(CREDS["jwt"], API_KEY, CLIENT_CODE, CREDS["feed_token"], max_retry_attempt=0)
        except TypeError:
            sws = QuietSmartWS(CREDS["jwt"], API_KEY, CLIENT_CODE, CREDS["feed_token"])
        sws.closing = False
        opened = threading.Event()

        def on_open(*a):
            self.alive = True
            opened.set()
            log(f"WS{self.idx} connected -> subscribing {len(self.keys)} tokens")
            try:
                send_sub(sws, list(self.keys), 1, self.idx)
            except Exception as e:
                if not (self.closing or STOP_EVENT.is_set()):
                    log(f"WS{self.idx} subscribe error: {e}")

        def on_error(*a):
            opened.set()
            self.alive = False
            if self.closing or STOP_EVENT.is_set():
                return
            msg = " ".join(str(x) for x in a)[:160]
            log(f"WS{self.idx} error: {msg}" + ("  (429 = all 3 Angel slots busy)" if "429" in msg else ""))

        def on_close(*a):
            self.alive = False
            if not (self.closing or STOP_EVENT.is_set()):
                log(f"WS{self.idx} closed by server/network; supervisor will reconnect.")

        def on_data(*a):
            self.last_tick = time.time()
            angel_on_data(*a)

        sws.on_open, sws.on_data, sws.on_close, sws.on_error = on_open, on_data, on_close, on_error
        sws.on_message = lambda *a: None
        self.sws = sws

        def run():
            try:
                sws.connect()
            except Exception as e:
                if not (self.closing or STOP_EVENT.is_set()):
                    on_error(e)

        threading.Thread(target=run, daemon=True, name=f"ws-{self.idx}").start()
        opened.wait(15)

    def close(self):
        self.closing = True
        self.alive = False
        if self.sws is not None:
            close_sws(self.sws)

    def reconnect(self):
        log(f"WS{self.idx} reconnecting...")
        self.close()
        time.sleep(2)
        self.connect()

    def add(self, keys):
        room = ANGEL_PER_CONN - len(self.keys)
        keys = list(keys)[:max(0, room)]                   # never exceed 1000 per websocket
        self.keys |= set(keys)
        if self.alive and keys:
            send_sub(self.sws, keys, 1, self.idx)

    def drop(self, keys):
        keys = list(keys)
        if self.alive and keys:
            send_sub(self.sws, keys, 0, self.idx)
        self.keys -= set(keys)


def supervisor():
    while not STOP_EVENT.wait(5):
        if not RECORDING.is_set():
            continue
        for f in FEEDS:
            stale = bool(f.last_tick) and market_open() and time.time() - f.last_tick > 120
            if (not f.alive or stale) and not f.closing and time.time() - f.last_try > 20:
                try:
                    f.reconnect()
                except Exception as e:
                    log(f"WS{f.idx} reconnect failed: {e}")


_NET = {}


def angel_net_headers():
    if not _NET:
        import socket, uuid
        local = "127.0.0.1"
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            local = s.getsockname()[0]
            s.close()
        except Exception:
            pass
        pub = local
        try:
            pub = requests.get("https://api.ipify.org", timeout=5).text.strip() or local
        except Exception:
            pass
        mac = ":".join(f"{(uuid.getnode() >> i) & 0xff:02x}" for i in range(40, -1, -8))
        _NET.update(local=local, pub=pub, mac=mac)
    return _NET


EXCH_NAME = {1: "NSE", 2: "NFO", 3: "BSE", 4: "BFO"}
EXCH_ET = {v: k for k, v in EXCH_NAME.items()}


def rest_fill(keys, only_missing=True):
    """REST FULL quotes (50 per call, ~1/sec) for tokens that have no tick yet (illiquid strikes etc.)."""
    n = angel_net_headers()
    hdr = {"X-PrivateKey": API_KEY, "Accept": "application/json", "X-SourceID": "WEB",
           "X-ClientLocalIP": n["local"], "X-ClientPublicIP": n["pub"], "X-MACAddress": n["mac"],
           "X-UserType": "USER", "Authorization": f"Bearer {CREDS['jwt']}", "Content-Type": "application/json"}
    with STATE_LOCK:
        targets = [k for k in keys if not only_missing or k not in STATE_MEMORY]
    for i in range(0, len(targets), 50):
        if STOP_EVENT.is_set():
            return
        by = {}
        for k in targets[i:i + 50]:
            et, tok = k.split("|", 1)
            by.setdefault(EXCH_NAME[int(et)], []).append(tok)
        try:
            r = requests.post(ANGEL_QUOTE_URL, headers=hdr, json={"mode": "FULL", "exchangeTokens": by}, timeout=15)
            if r.status_code != 200:
                STOP_EVENT.wait(2.0 if r.status_code == 429 else 1.2)
                continue
            j = r.json()
            if j.get("status") is False:
                STOP_EVENT.wait(1.5)
                continue
            now = time.time()
            with STATE_LOCK:
                for v in (j.get("data") or {}).get("fetched") or []:
                    et = EXCH_ET.get(str(v.get("exchange", "")).upper())
                    tk = str(v.get("symbolToken", "") or "")
                    if et and tk:
                        key = f"{et}|{tk}"
                        prev = STATE_MEMORY.get(key)
                        if prev and prev.get("src") == "ws":
                            continue
                        STATE_MEMORY[key] = {"ltp": float(v.get("ltp") or 0), "vol": float(v.get("tradeVolume") or 0),
                                             "oi": float(v.get("opnInterest") or 0), "tbq": float(v.get("totBuyQuan") or 0),
                                             "tsq": float(v.get("totSellQuan") or 0), "src": "rest", "t": now}
        except Exception:
            pass
        STOP_EVENT.wait(1.15)


# ==========================================================================
# 8. ATM RE-CENTRING  (every 5 min, moves only when ATM drifted > threshold)
# ==========================================================================
def rebalance():
    adds, drops, projected = {}, {}, {f.idx: len(f.keys) for f in FEEDS}
    for sp in BUCKET_SPECS:
        om = sp.get("opt")
        if not om or not om.get("spot_key"):
            continue
        with STATE_LOCK:
            spot = float((STATE_MEMORY.get(om["spot_key"]) or {}).get("ltp", 0.0))
        if spot <= 0:
            continue
        ks = om["ks"]
        new_c = nearest_idx(ks, spot)
        if abs(new_c - om["centre"]) <= REBAL_THRESHOLD:
            continue
        lo, hi = max(0, new_c - om["half"]), min(len(ks), new_c + om["half"] + 1)
        new_insts = {ok: osym for k in ks[lo:hi] for ok, osym in om["strikes"][k]}
        old = sp["instruments"]
        add = [k for k in new_insts if k not in old]
        drop = [k for k in old if k not in new_insts]
        ws = sp["ws"]
        if projected[ws] - len(drop) + len(add) > ANGEL_PER_CONN:
            log(f"Rebalance skipped for {sp['root']} {sp['expiry']}: would exceed {ANGEL_PER_CONN} tokens on WS{ws}")
            continue
        projected[ws] += len(add) - len(drop)
        log(f"Re-centre {sp['root']} {sp['expiry']}: ATM strike {ks[om['centre']]:g} -> {ks[new_c]:g} "
            f"(spot {spot:g}) | +{len(add)}/-{len(drop)} tokens on WS{ws}")
        sp["instruments"] = new_insts
        om["centre"] = new_c
        adds.setdefault(ws, []).extend(add)
        drops.setdefault(ws, []).extend(drop)
    if not adds and not drops:
        return
    by_idx = {f.idx: f for f in FEEDS}
    for ws, dk in drops.items():                           # unsubscribe first -> count never exceeds the cap
        by_idx[ws].drop(dk)
        for k in dk:
            ALL_KEYS.pop(k, None)
    time.sleep(0.3)
    new_keys = []
    for ws, ak in adds.items():
        for k in ak:
            ALL_KEYS[k] = 3
        by_idx[ws].add(ak)
        new_keys += ak
    if new_keys:
        threading.Thread(target=rest_fill, args=(new_keys,), daemon=True).start()


# ==========================================================================
# 9. RECORDING: 6 samples per minute (every 10 s) -> exact SQL per websocket
# ==========================================================================
def sample(slot_storage, slot):
    with STATE_LOCK:
        for f in FEEDS:
            for k in f.keys:
                st = STATE_MEMORY.get(k)
                if st:
                    d = slot_storage.get(k)
                    if d is None:
                        d = slot_storage[k] = {"p": [None] * 6, "v": [None] * 6, "o": [None] * 6, "b": [None] * 6, "s": [None] * 6}
                    d["p"][slot], d["v"][slot], d["o"][slot], d["b"][slot], d["s"][slot] = st["ltp"], st["vol"], st["oi"], st["tbq"], st["tsq"]


def sql_line(root, exch, expiry, minute, data_json):
    esc = lambda s: str(s).replace("'", "''")
    return (f"INSERT INTO public.{TABLE_MAIN} (root, exchange, expiry, minute, data) "
            f"VALUES ('{esc(root)}', '{esc(exch)}', '{esc(expiry)}', '{minute}', '{esc(data_json)}'::jsonb) "
            f"ON CONFLICT (root, exchange, expiry, minute) DO UPDATE SET data = EXCLUDED.data;")


def build_sql(minute_label, slot_storage):
    out, n = {}, 0
    for sp in BUCKET_SPECS:
        subset, has = {}, False
        for key, sym in sp["instruments"].items():
            st = slot_storage.get(key)
            if st:
                subset[sym] = st
                if any(x is not None for x in st["p"]):
                    has = True
        if has:
            out.setdefault(sp["ws"], []).append(
                sql_line(sp["root"], sp["exchange"], sp["expiry"], minute_label, json.dumps(subset, separators=(",", ":"))))
            n += 1
    return out, n


BUF = {}                  # ws -> [sql lines]
BUF_RANGE = {"start": None, "end": None}


def flush_batch(date_str):
    if not BUF_RANGE["start"]:
        return
    s, e = BUF_RANGE["start"], BUF_RANGE["end"]
    files = []
    for ws in sorted(BUF):
        lines = BUF[ws]
        if not lines:
            continue
        text = f"-- ws={ws} date={date_str} minutes={s}..{e} rows={len(lines)}\n" + "\n".join(lines) + "\n"
        data = text.encode("utf-8")
        path = f"data/{date_str}/ws{ws}/{s}-{e}.sql"
        if GZIP_UPLOAD:
            data, path = gzip.compress(data), path + ".gz"
        local = os.path.join(OUT_DIR, path)
        os.makedirs(os.path.dirname(local), exist_ok=True)
        with open(local, "wb") as f:
            f.write(data)
        files.append((path, data))
    BUF.clear()
    BUF_RANGE["start"] = BUF_RANGE["end"] = None
    if files and hf_enabled():
        UPLOAD_Q.put((files, f"{date_str} {s}-{e} ({len(files)} ws files)"))


def record_minute(m):
    slot_storage = {}
    for slot in range(6):
        t = m + timedelta(seconds=10 * slot)
        if not wait_until(t):
            return None
        if (now_ist() - t).total_seconds() > 6:            # started late: leave this slot empty
            continue
        sample(slot_storage, slot)
    return slot_storage


def record_loop():
    (fh, fm), (lh, lm) = WINDOWS[SESSION]
    first_dt, last_dt = at(fh, fm), at(lh, lm)
    m = max(first_dt, now_ist().replace(second=0, microsecond=0))
    if m > last_dt:
        log("Recording window already over; nothing to do.")
        return
    date_str = m.strftime("%Y-%m-%d")
    log(f"Recording {m:%H:%M} -> {last_dt:%H:%M} ({SESSION}).")
    RECORDING.set()
    base_ticks = TICKS["n"]          # subscribe snapshots arrive even on holidays; only NEW ticks prove a live market
    first = True
    while m <= last_dt and not STOP_EVENT.is_set():
        slot_storage = record_minute(m)
        if slot_storage is None:
            break
        label = m.strftime("%Y-%m-%d %H:%M:00")
        by_ws, n = build_sql(label, slot_storage)
        for ws, lines in by_ws.items():
            BUF.setdefault(ws, []).extend(lines)
        if BUF_RANGE["start"] is None:
            BUF_RANGE["start"] = m.strftime("%H%M")
        BUF_RANGE["end"] = m.strftime("%H%M")
        log(f"minute {m:%H:%M} saved: {n} bucket rows | ticks so far {TICKS['n']}")
        is_last = m == last_dt

        if (SESSION == "morning" and m.hour == 9 and m.minute == 19 and TICKS["n"] == base_ticks
                and FEEDS and all(f.alive for f in FEEDS)):
            log("No new ticks between 09:14 and 09:19 -> market holiday. Writing holiday marker and exiting.")
            BUF.clear()
            if hf_enabled():
                try:
                    hf_put_bytes(f"_handoff/{date_str}.holiday", b"holiday", f"{date_str} holiday")
                except Exception:
                    pass
            return

        if is_last and SESSION == "morning":
            # hand-off: free the 3 Angel slots FIRST, then tell the afternoon runner
            for f in FEEDS:
                f.close()
            log("Morning window finished: websockets closed.")
            if hf_enabled():
                try:
                    hf_put_bytes(f"_handoff/{date_str}.released", b"released", f"{date_str} morning released")
                    log("Hand-off marker written.")
                except Exception as e:
                    log(f"Hand-off marker failed ({e}); afternoon runner will start at its deadline.")

        if (m.minute % BATCH_MIN) == (BATCH_MIN - 1) or is_last:
            flush_batch(date_str)

        if not is_last and (first or m.minute % 5 == 4):
            try:
                rebalance()
            except Exception as e:
                log(f"rebalance error: {e}")
        first = False
        m += timedelta(minutes=1)
    flush_batch(date_str)


# ==========================================================================
# 10. MAIN
# ==========================================================================
def wait_for_handoff(date_str):
    deadline = at(*HANDOFF_DEADLINE)
    log("Afternoon: waiting for the morning runner to release the websockets...")
    while not STOP_EVENT.is_set() and now_ist() < deadline:
        if hf_exists(f"_handoff/{date_str}.released"):
            log("Hand-off marker found.")
            return
        STOP_EVENT.wait(2)
    log("Hand-off deadline reached; continuing anyway.")


def shutdown():
    STOP_EVENT.set()
    for f in FEEDS:
        f.close()
    if hf_enabled():
        UPLOAD_Q.put(None)
        t = threading.current_thread()
        deadline = time.time() + 240
        while UPLOAD_Q.unfinished_tasks and time.time() < deadline:
            time.sleep(1)
    log("Stopped cleanly.")


def main():
    signal.signal(signal.SIGTERM, lambda *a: STOP_EVENT.set())
    signal.signal(signal.SIGINT, lambda *a: STOP_EVENT.set())
    if SESSION not in WINDOWS:
        sys.exit(f"SESSION must be one of {list(WINDOWS)}")
    missing = [n for n, v in (("ANGEL_API_KEY", API_KEY), ("ANGEL_CLIENT_CODE", CLIENT_CODE), ("ANGEL_PIN", PIN),
                              ("ANGEL_TOTP_SECRET", TOTP_SECRET)) if not v]
    if SESSION != "check":
        missing += [n for n, v in (("HF_TOKEN", HF_TOKEN), ("HF_REPO_ID", HF_REPO_ID)) if not v]
    if missing:
        sys.exit(f"Missing secrets/variables: {', '.join(missing)}")

    today = now_ist().strftime("%Y-%m-%d")
    if SESSION != "check" and (now_ist().weekday() >= 5 or today in HOLIDAYS):
        log(f"{today} is a weekend/holiday. Nothing to record.")
        return
    if hf_enabled():
        hf_api().create_repo(repo_id=HF_REPO_ID, repo_type="dataset", private=False, exist_ok=True)
        threading.Thread(target=uploader, daemon=True, name="uploader").start()
        if SESSION == "afternoon" and hf_exists(f"_handoff/{today}.holiday"):
            log("Morning runner flagged a holiday. Exiting.")
            UPLOAD_Q.put(None)
            return

    try:
        build_universe()
        assign_ws()
        if SESSION == "afternoon":
            wait_for_handoff(today)
        CREDS.update(angel_login())
        for w in range(1, ANGEL_MAX_CONN + 1):
            keys = {k for sp in BUCKET_SPECS if sp["ws"] == w for k in sp["instruments"]}
            if keys:
                f = Feed(w)
                f.keys = keys
                FEEDS.append(f)
        for f in FEEDS:
            if STOP_EVENT.is_set():
                break
            f.connect()
        threading.Thread(target=supervisor, daemon=True, name="supervisor").start()
        threading.Thread(target=rest_fill, args=(sorted(ALL_KEYS),), daemon=True, name="rest").start()

        if SESSION == "check":
            time.sleep(30)
            with STATE_LOCK:
                n_ws = sum(1 for v in STATE_MEMORY.values() if v.get("src") == "ws")
            log(f"CHECK DONE: feeds={len(FEEDS)} alive={[f.alive for f in FEEDS]} ws-ticking tokens={n_ws} total ticks={TICKS['n']}")
            return
        wait_until(at(*WINDOWS[SESSION][0]) - timedelta(seconds=1))
        record_loop()
    finally:
        shutdown()


if __name__ == "__main__":
    main()
