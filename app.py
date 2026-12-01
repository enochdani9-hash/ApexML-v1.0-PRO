import os
import time
import uuid
import math
import json
import hmac
import base64
import hashlib
import threading
from decimal import Decimal, ROUND_DOWN
from datetime import datetime
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from flask import Flask, request, jsonify, Response, render_template_string

app = Flask(__name__)

STATE_FILE = "indexvault_500_v3_6_state.json"

KUCOIN_HOST = "https://api.kucoin.com"
GATE_HOST = "https://api.gateio.ws"
GATE_PREFIX = "/api/v4"

STABLECOINS = {
    "USDT", "USDC", "FDUSD", "DAI", "TUSD", "USDD", "BUSD", "PYUSD",
    "USDE", "EUR", "EURT", "USTC", "USDP", "GUSD", "FRAX", "USD1", "RLUSD", "USDG"
}
LEVERAGED_SUFFIXES = ("3L", "3S", "5L", "5S", "2L", "2S", "UP", "DOWN", "BULL", "BEAR")

HTTP_SESSION = requests.Session()
adapter = HTTPAdapter(
    pool_connections=32,
    pool_maxsize=32,
    max_retries=Retry(total=2, backoff_factor=0.2, status_forcelist=[502, 503, 504])
)
HTTP_SESSION.mount("https://", adapter)

META_CACHE = {"KUCOIN": {"data": {}, "ts": 0.0}, "GATEIO": {"data": {}, "ts": 0.0}}

JOB_STATUS = {
    "running": False,
    "title": "",
    "done": 0,
    "total": 0,
    "error": "",
    "last_msg": ""
}

DEFAULT_STATE = {
    "exchange": "KUCOIN",
    "mode": "PAPER",
    "auto_rebalance": True,
    "target_coin_count": 500,
    "rebalance_trigger_pct": 25.0,
    "loser_cutoff_pct": -10.0,
    "blacklisted_pairs": [],
    "blacklist_meta": {},
    "kucoin_api_key": os.environ.get("KUCOIN_API_KEY", "").strip(),
    "kucoin_api_secret": os.environ.get("KUCOIN_API_SECRET", "").strip(),
    "kucoin_passphrase": os.environ.get("KUCOIN_API_PASSPHRASE", "").strip(),
    "gate_api_key": os.environ.get("GATE_API_KEY", "").strip(),
    "gate_api_secret": os.environ.get("GATE_API_SECRET", "").strip(),
    "api_connected": False,
    "api_status_msg": "KuCoin Live-Parity Paper Mode — One-Click Compound & Clean $0.00 Reset",
    "live_spot_usdt": 0.0,
    "paper_cash_usdt": 100.0,
    "harvested_usdt_vault": 0.0,
    "total_deposited_usdt": 100.0,
    "active_principal_usdt": 100.0,
    "chart_baseline_usdt": 100.0,
    "compound_pool_usdt": 0.0,
    "all_time_high": 100.0,
    "all_time_low": 100.0,
    "holdings": {},
    "equity_history": [],
    "daily_open_equity": 100.0,
    "daily_open_date": "",
    "rebalance_ledger": [],
    "stats": {
        "total_rebalances": 0,
        "compounded_profit_usdt": 0.0,
        "total_harvests": 0,
        "total_compounds": 0,
        "total_fees_paid_usdt": 0.0
    },
    "logs": [],
    "cycle_count": 0,
    "last_update": "--:--:--",
    "last_worker_heartbeat": 0.0
}

state_lock = threading.Lock()
cycle_lock = threading.Lock()
worker_started = False
STATE = json.loads(json.dumps(DEFAULT_STATE))


def floor_to_step(qty, step_str):
    try:
        d_qty = Decimal(str(qty))
        d_step = Decimal(str(step_str))
        if d_step <= 0:
            return float(d_qty), str(d_qty)
        floored = (d_qty / d_step).to_integral_value(rounding=ROUND_DOWN) * d_step
        normalized = floored.normalize()
        s_out = format(normalized, "f")
        if "." in s_out:
            s_out = s_out.rstrip("0").rstrip(".")
        return float(floored), (s_out if s_out else "0")
    except Exception:
        f_val = math.floor(float(qty) * 10000) / 10000.0
        return f_val, f"{f_val:.4f}"


def add_log(msg):
    ts = datetime.utcnow().strftime("%H:%M:%S")
    STATE["logs"].insert(0, f"[{ts}] {msg}")
    STATE["logs"] = STATE["logs"][:120]


def load_state():
    global STATE
    for fn in [STATE_FILE, "indexvault_500_v3_5_state.json", "indexvault_500_v3_4_state.json"]:
        if os.path.exists(fn):
            try:
                with open(fn, "r") as f:
                    STATE.update(json.load(f))
                break
            except Exception as e:
                add_log(f"State load notice: {e}")

    STATE.setdefault("exchange", "KUCOIN")
    STATE.setdefault("harvested_usdt_vault", 0.0)
    STATE.setdefault("blacklisted_pairs", [])
    STATE.setdefault("blacklist_meta", {})
    STATE.setdefault("loser_cutoff_pct", -10.0)
    STATE.setdefault("active_principal_usdt", float(STATE.get("total_deposited_usdt", 100.0)))
    STATE.setdefault("chart_baseline_usdt", float(STATE.get("total_deposited_usdt", 100.0)))
    STATE.setdefault("all_time_high", 100.0)
    STATE.setdefault("all_time_low", 100.0)
    STATE.setdefault("stats", {}).setdefault("total_fees_paid_usdt", 0.0)
    STATE["stats"].setdefault("total_harvests", 0)
    STATE["stats"].setdefault("total_compounds", 0)

    for env_k, st_k in [
        ("KUCOIN_API_KEY", "kucoin_api_key"),
        ("KUCOIN_API_SECRET", "kucoin_api_secret"),
        ("KUCOIN_API_PASSPHRASE", "kucoin_passphrase"),
        ("GATE_API_KEY", "gate_api_key"),
        ("GATE_API_SECRET", "gate_api_secret"),
    ]:
        val = os.environ.get(env_k, "").strip()
        if val:
            STATE[st_k] = val


def save_state():
    try:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(STATE, f, indent=2)
        os.replace(tmp, STATE_FILE)
    except Exception:
        pass


# =============================================================================
# EXCHANGE AUTHENTICATION (KUCOIN API v2 + GATE.IO API v4)
# =============================================================================
def kucoin_headers(method, endpoint, body_str="", key=None, secret=None, passphrase=None):
    k = (key if key is not None else STATE.get("kucoin_api_key", "")).strip()
    sec = (secret if secret is not None else STATE.get("kucoin_api_secret", "")).strip()
    pw = (passphrase if passphrase is not None else STATE.get("kucoin_passphrase", "")).strip()

    ts = str(int(time.time() * 1000))
    prehash = ts + method.upper() + endpoint + body_str
    sig = base64.b64encode(
        hmac.new(sec.encode("utf-8"), prehash.encode("utf-8"), hashlib.sha256).digest()
    ).decode("utf-8")
    enc_pw = base64.b64encode(
        hmac.new(sec.encode("utf-8"), pw.encode("utf-8"), hashlib.sha256).digest()
    ).decode("utf-8")

    return {
        "Content-Type": "application/json",
        "KC-API-KEY": k,
        "KC-API-SIGN": sig,
        "KC-API-TIMESTAMP": ts,
        "KC-API-PASSPHRASE": enc_pw,
        "KC-API-KEY-VERSION": "2"
    }


def gate_headers(method, url, query_string="", body_str="", key=None, secret=None):
    k = (key if key is not None else STATE.get("gate_api_key", "")).strip()
    sec = (secret if secret is not None else STATE.get("gate_api_secret", "")).strip()
    t = str(int(time.time()))
    hashed_payload = hashlib.sha512(body_str.encode("utf-8")).hexdigest()
    s = f"{method}\n{url}\n{query_string}\n{hashed_payload}\n{t}"
    sign = hmac.new(sec.encode("utf-8"), s.encode("utf-8"), hashlib.sha512).hexdigest()
    return {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "KEY": k,
        "Timestamp": t,
        "SIGN": sign
    }


def has_active_keys(exch):
    if exch == "KUCOIN":
        return bool(STATE.get("kucoin_api_key") and STATE.get("kucoin_api_secret") and STATE.get("kucoin_passphrase"))
    return bool(STATE.get("gate_api_key") and STATE.get("gate_api_secret"))


# =============================================================================
# UNIFIED EXCHANGE MARKET DATA + 3% SPREAD TRAP GUARD
# =============================================================================
def refresh_exchange_meta(exch):
    now = time.time()
    cached = META_CACHE[exch]
    if cached["data"] and (now - cached["ts"] < 3600):
        return cached["data"]

    meta = {}
    if exch == "KUCOIN":
        r = HTTP_SESSION.get(f"{KUCOIN_HOST}/api/v2/symbols", timeout=12)
        r.raise_for_status()
        for item in r.json().get("data", []):
            if item.get("quoteCurrency") != "USDT":
                continue
            if not item.get("enableTrading") or item.get("st"):
                continue
            base = (item.get("baseCurrency") or "").upper()
            if not base or base in STABLECOINS or base.endswith(LEVERAGED_SUFFIXES):
                continue
            sym = item.get("symbol", "")
            fee_cat = int(item.get("feeCategory") or 1)
            fee_pct = 0.10 if fee_cat == 1 else (0.20 if fee_cat == 2 else 0.30)
            fee_label = "A 0.1%" if fee_cat == 1 else ("B 0.2%" if fee_cat == 2 else "C 0.3%")
            meta[sym] = {
                "pair": sym,
                "base": base,
                "min_funds": max(0.10, float(item.get("minFunds") or 0.1)),
                "base_min_size": float(item.get("baseMinSize") or 0.0),
                "step_str": str(item.get("baseIncrement") or "0.0001"),
                "fee_pct": fee_pct,
                "fee_label": fee_label
            }
    else:
        r = HTTP_SESSION.get(f"{GATE_HOST}{GATE_PREFIX}/spot/currency_pairs", timeout=12)
        r.raise_for_status()
        for item in r.json():
            pid = item.get("id", "")
            if not pid.endswith("_USDT") or item.get("trade_status") != "tradable" or item.get("st_tag"):
                continue
            base = (item.get("base") or "").upper()
            if not base or base in STABLECOINS or base.endswith(LEVERAGED_SUFFIXES):
                continue
            prec = int(item.get("amount_precision") or 2)
            step_str = "1" if prec <= 0 else ("0." + "0" * (prec - 1) + "1")
            meta[pid] = {
                "pair": pid,
                "base": base,
                "min_funds": max(10.0, float(item.get("min_quote_amount") or 10.0)),
                "base_min_size": float(item.get("min_base_amount") or 0.0),
                "step_str": step_str,
                "fee_pct": 0.20,
                "fee_label": "0.2%"
            }

    META_CACHE[exch] = {"data": meta, "ts": now}
    return meta


def fetch_exchange_tickers(exch):
    out = {}
    if exch == "KUCOIN":
        r = HTTP_SESSION.get(f"{KUCOIN_HOST}/api/v1/market/allTickers", timeout=10)
        r.raise_for_status()
        for t in r.json().get("data", {}).get("ticker", []):
            sym = t.get("symbol", "")
            if not sym.endswith("-USDT"):
                continue
            last = float(t.get("last") or 0.0)
            bid = float(t.get("buy") or last)
            ask = float(t.get("sell") or last)
            if last <= 0:
                continue
            out[sym] = {
                "last": last,
                "bid": bid if bid > 0 else last,
                "ask": ask if ask > 0 else last,
                "change_24h": float(t.get("changeRate") or 0.0) * 100.0,
                "quote_volume": float(t.get("volValue") or 0.0)
            }
    else:
        r = HTTP_SESSION.get(f"{GATE_HOST}{GATE_PREFIX}/spot/tickers", timeout=10)
        r.raise_for_status()
        for t in r.json():
            cp = t.get("currency_pair", "")
            if not cp.endswith("_USDT"):
                continue
            last = float(t.get("last") or 0.0)
            bid = float(t.get("highest_bid") or last)
            ask = float(t.get("lowest_ask") or last)
            if last <= 0:
                continue
            out[cp] = {
                "last": last,
                "bid": bid if bid > 0 else last,
                "ask": ask if ask > 0 else last,
                "change_24h": float(t.get("change_percentage") or 0.0),
                "quote_volume": float(t.get("quote_volume") or 0.0)
            }
    return out


def fetch_top_candidates(exch, limit=650, exclude_pairs=None):
    meta = refresh_exchange_meta(exch)
    tk_map = fetch_exchange_tickers(exch)
    excluded = set(exclude_pairs or [])
    ranked = []
    for pair, m in meta.items():
        if pair in excluded:
            continue
        tk = tk_map.get(pair)
        if not tk or tk["quote_volume"] < 25000:
            continue
        ask_px = tk["ask"]
        bid_px = tk["bid"]
        if ask_px <= 0 or bid_px <= 0:
            continue
        if ((ask_px - bid_px) / ask_px) * 100.0 > 3.0:
            continue

        real_min = max(m["min_funds"], m["base_min_size"] * ask_px * 1.03)
        real_min = max(real_min, 0.12 if exch == "KUCOIN" else 10.10)

        ranked.append({
            "pair": pair,
            "base": m["base"],
            "last": tk["last"],
            "bid": bid_px,
            "ask": ask_px,
            "change_24h": round(tk["change_24h"], 2),
            "quote_volume": tk["quote_volume"],
            "real_min_usdt": round(real_min, 4),
            "step_str": m["step_str"],
            "fee_pct": m["fee_pct"],
            "fee_label": m["fee_label"]
        })
    ranked.sort(key=lambda x: x["quote_volume"], reverse=True)
    for idx, item in enumerate(ranked[:limit], start=1):
        item["rank"] = idx
    return ranked[:limit]


def fetch_live_usdt_balance(exch, custom_creds=None):
    if exch == "KUCOIN":
        ep = "/api/v1/accounts?currency=USDT&type=trade"
        hdrs = kucoin_headers("GET", ep, "", *custom_creds) if custom_creds else kucoin_headers("GET", ep, "")
        r = HTTP_SESSION.get(f"{KUCOIN_HOST}{ep}", headers=hdrs, timeout=7)
        data = r.json()
        if r.status_code != 200 or str(data.get("code")) != "200000":
            raise ValueError(f"KuCoin Error: {data.get('msg') or r.text[:70]}")
        total = sum(float(a.get("available") or 0.0) for a in data.get("data", []) if a.get("type") == "trade" and a.get("currency") == "USDT")
        return round(total, 4)
    else:
        url = f"{GATE_PREFIX}/spot/accounts"
        hdrs = gate_headers("GET", url, "", "", *custom_creds) if custom_creds else gate_headers("GET", url, "", "")
        r = HTTP_SESSION.get(f"{GATE_HOST}{url}", headers=hdrs, timeout=7)
        if r.status_code != 200:
            raise ValueError(f"Gate.io HTTP {r.status_code}: {r.text[:70]}")
        for acc in r.json():
            if acc.get("currency", "").upper() == "USDT":
                return round(float(acc.get("available") or 0.0), 4)
        return 0.0


def place_live_market_buy(exch, pair, usdt_amount):
    if exch == "KUCOIN":
        ep = "/api/v1/orders"
        body = {"clientOid": uuid.uuid4().hex, "side": "buy", "symbol": pair, "type": "market", "funds": f"{round(float(usdt_amount), 2):.2f}"}
        body_str = json.dumps(body, separators=(",", ":"))
        r = HTTP_SESSION.post(f"{KUCOIN_HOST}{ep}", headers=kucoin_headers("POST", ep, body_str), data=body_str, timeout=8)
        d = r.json()
        return (r.status_code == 200 and str(d.get("code")) == "200000"), d
    else:
        url = f"{GATE_PREFIX}/spot/orders"
        body = {"currency_pair": pair, "account": "spot", "type": "market", "side": "buy", "amount": f"{round(float(usdt_amount), 2):.2f}", "time_in_force": "ioc"}
        body_str = json.dumps(body, separators=(",", ":"))
        r = HTTP_SESSION.post(f"{GATE_HOST}{url}", headers=gate_headers("POST", url, "", body_str), data=body_str, timeout=8)
        return r.status_code in (200, 201), r.json()


def place_live_market_sell(exch, pair, coin_qty, step_str):
    clean_f, clean_str = floor_to_step(coin_qty, step_str)
    if clean_f <= 0:
        return False, {"msg": "Quantity below step size"}
    if exch == "KUCOIN":
        ep = "/api/v1/orders"
        body = {"clientOid": uuid.uuid4().hex, "side": "sell", "symbol": pair, "type": "market", "size": clean_str}
        body_str = json.dumps(body, separators=(",", ":"))
        r = HTTP_SESSION.post(f"{KUCOIN_HOST}{ep}", headers=kucoin_headers("POST", ep, body_str), data=body_str, timeout=8)
        d = r.json()
        return (r.status_code == 200 and str(d.get("code")) == "200000"), d
    else:
        url = f"{GATE_PREFIX}/spot/orders"
        body = {"currency_pair": pair, "account": "spot", "type": "market", "side": "sell", "amount": clean_str, "time_in_force": "ioc"}
        body_str = json.dumps(body, separators=(",", ":"))
        r = HTTP_SESSION.post(f"{GATE_HOST}{url}", headers=gate_headers("POST", url, "", body_str), data=body_str, timeout=8)
        return r.status_code in (200, 201), r.json()


# =============================================================================
# LIVE-PARITY ALLOCATION (5% WHALE CAP), DEPLOY, HARVEST & ONE-CLICK COMPOUND
# =============================================================================
def plan_realistic_allocation(candidates, budget_usdt, target_count, exch="KUCOIN"):
    pool = candidates[:target_count]
    if not pool or budget_usdt <= 0:
        return []

    max_single_min = max(1.50, budget_usdt * 0.05) if exch == "KUCOIN" else budget_usdt

    affordable = []
    running_min = 0.0
    for c in pool:
        if c["real_min_usdt"] > max_single_min:
            continue
        if running_min + c["real_min_usdt"] <= budget_usdt:
            affordable.append(c)
            running_min += c["real_min_usdt"]
        elif (budget_usdt - running_min) < 0.15:
            break

    if not affordable:
        return []

    equal_share = budget_usdt / len(affordable)
    allocs = []
    remaining = budget_usdt
    for idx, c in enumerate(affordable):
        min_needed_after = sum(x["real_min_usdt"] for x in affordable[idx + 1:])
        max_for_this = max(0.0, remaining - min_needed_after)
        amt = round(max(c["real_min_usdt"], min(equal_share, max_for_this)), 2)
        if amt < c["real_min_usdt"] or amt > remaining + 0.01:
            continue
        allocs.append((c, amt))
        remaining = round(max(0.0, remaining - amt), 4)

    return allocs


def execute_buys_from_budget(budget_usdt, target_count, only_new_coins=True, deduct_from_cash=True):
    with state_lock:
        exch = STATE.get("exchange", "KUCOIN")
        mode = STATE.get("mode", "PAPER")
        blacklisted = set(STATE.get("blacklisted_pairs", []))
        if only_new_coins:
            blacklisted.update(STATE.get("holdings", {}).keys())

    candidates = fetch_top_candidates(exch, limit=max(650, target_count + 100), exclude_pairs=blacklisted)
    if not candidates and only_new_coins:
        with state_lock:
            bl_only = set(STATE.get("blacklisted_pairs", []))
        candidates = fetch_top_candidates(exch, limit=max(650, target_count + 60), exclude_pairs=bl_only)

    if not candidates:
        return 0, 0.0, 0.0, round(budget_usdt, 4)

    plan = plan_realistic_allocation(candidates, budget_usdt, target_count, exch=exch)
    if not plan:
        return 0, 0.0, 0.0, round(budget_usdt, 4)

    JOB_STATUS["total"] = len(plan)
    JOB_STATUS["done"] = 0

    bought_count = 0
    total_spent = 0.0
    total_fees = 0.0

    for idx, (c, alloc_usdt) in enumerate(plan, start=1):
        pair = c["pair"]
        ask_px = c["ask"]
        bid_px = c["bid"]
        fee_pct = c["fee_pct"]

        if mode == "PAPER":
            fee_usdt = round(alloc_usdt * (fee_pct / 100.0), 6)
            net_usdt = alloc_usdt - fee_usdt
            filled_qty, _ = floor_to_step(net_usdt / ask_px, c["step_str"])
            if filled_qty <= 0:
                continue
            actual_spent = round((filled_qty * ask_px) + fee_usdt, 6)
            fill_px = ask_px
        else:
            ok, _ = place_live_market_buy(exch, pair, alloc_usdt)
            if not ok:
                time.sleep(0.08)
                continue
            fee_usdt = round(alloc_usdt * (fee_pct / 100.0), 6)
            net_usdt = alloc_usdt - fee_usdt
            filled_qty, _ = floor_to_step(net_usdt / ask_px, c["step_str"])
            actual_spent = alloc_usdt
            fill_px = ask_px
            time.sleep(0.09)

        with state_lock:
            existing = STATE["holdings"].get(pair)
            if existing:
                new_qty = float(existing["qty"]) + filled_qty
                new_cost = float(existing["cost_usdt"]) + actual_spent
                existing["qty"] = new_qty
                existing["cost_usdt"] = round(new_cost, 6)
                existing["avg_price"] = new_cost / max(1e-12, new_qty)
                existing["last_price"] = bid_px
                existing["ask_price"] = ask_px
                existing["value_usdt"] = round(new_qty * bid_px, 6)
                existing["change_24h"] = c["change_24h"]
                existing["rank"] = c["rank"]
            else:
                val_now = filled_qty * bid_px
                STATE["holdings"][pair] = {
                    "pair": pair,
                    "base": c["base"],
                    "rank": c["rank"],
                    "qty": filled_qty,
                    "avg_price": fill_px,
                    "cost_usdt": round(actual_spent, 6),
                    "last_price": bid_px,
                    "ask_price": ask_px,
                    "value_usdt": round(val_now, 6),
                    "pnl_usdt": round(val_now - actual_spent, 6),
                    "pnl_pct": round(((val_now - actual_spent) / max(1e-9, actual_spent)) * 100.0, 2),
                    "change_24h": c["change_24h"],
                    "real_min_usdt": c["real_min_usdt"],
                    "step_str": c["step_str"],
                    "fee_pct": fee_pct,
                    "fee_label": c["fee_label"],
                    "rebalances": 0
                }

        bought_count += 1
        total_spent += actual_spent
        total_fees += fee_usdt
        JOB_STATUS["done"] = idx

    leftover = round(max(0.0, budget_usdt - total_spent), 4)
    with state_lock:
        if mode == "PAPER":
            if deduct_from_cash:
                STATE["paper_cash_usdt"] = round(max(0.0, STATE.get("paper_cash_usdt", 0.0) - total_spent), 4)
            else:
                STATE["paper_cash_usdt"] = round(STATE.get("paper_cash_usdt", 0.0) + leftover, 4)
        STATE["stats"]["total_fees_paid_usdt"] = round(STATE["stats"].get("total_fees_paid_usdt", 0.0) + total_fees, 4)
        save_state()

    return bought_count, round(total_spent, 4), round(total_fees, 4), leftover


def surgical_crop_losers(exch, mode, cutoff_pct):
    with state_lock:
        losers = [
            dict(h) for h in STATE.get("holdings", {}).values()
            if float(h.get("pnl_pct", 0.0)) <= cutoff_pct
        ]
    if not losers:
        return 0, 0.0, 0.0, []

    JOB_STATUS["title"] = f"Cropping {len(losers)} Heavy Loser(s) (≤{cutoff_pct}%)"
    JOB_STATUS["total"] = len(losers)
    JOB_STATUS["done"] = 0

    cropped = 0
    proceeds = 0.0
    fees = 0.0
    cropped_names = []

    for idx, h in enumerate(losers, start=1):
        pair = h["pair"]
        qty = float(h["qty"])
        bid_px = float(h["last_price"])
        step_str = h.get("step_str", "0.0001")
        fee_pct = float(h.get("fee_pct", 0.10))

        sell_qty, _ = floor_to_step(qty, step_str)
        if sell_qty <= 0:
            with state_lock:
                STATE["holdings"].pop(pair, None)
            continue

        if mode == "LIVE":
            ok, _ = place_live_market_sell(exch, pair, sell_qty, step_str)
            if not ok:
                time.sleep(0.08)
                continue
            time.sleep(0.08)

        gross = sell_qty * bid_px
        fee = round(gross * (fee_pct / 100.0), 6)
        net = round(max(0.0, gross - fee), 6)

        with state_lock:
            STATE["holdings"].pop(pair, None)
            bl = set(STATE.get("blacklisted_pairs", []))
            bl.add(pair)
            STATE["blacklisted_pairs"] = sorted(list(bl))
            STATE.setdefault("blacklist_meta", {})[pair] = {
                "exit_price": bid_px,
                "ts": time.time()
            }
            STATE["stats"]["total_fees_paid_usdt"] = round(STATE["stats"].get("total_fees_paid_usdt", 0.0) + fee, 4)

        cropped += 1
        proceeds += net
        fees += fee
        cropped_names.append(h["base"])
        JOB_STATUS["done"] = idx

    return cropped, round(proceeds, 4), round(fees, 4), cropped_names


def surgical_trim_winners(exch, mode, target_usdt, winners_only=False):
    with state_lock:
        all_h = [dict(h) for h in STATE.get("holdings", {}).values()]
        if winners_only:
            all_h = [h for h in all_h if float(h.get("pnl_pct", 0.0)) > 0.5 and float(h.get("pnl_usdt", 0.0)) > 0.05]
        ranked = sorted(all_h, key=lambda x: float(x.get("pnl_pct", 0.0)), reverse=True)

    if not ranked or target_usdt <= 0.05:
        return 0.0, 0.0, 0

    JOB_STATUS["title"] = f"Surgically Trimming Top Winners for ${target_usdt:.2f}"
    JOB_STATUS["total"] = max(1, min(len(ranked), 40))
    JOB_STATUS["done"] = 0

    raised = 0.0
    fees = 0.0
    trimmed_cnt = 0

    passes = (0.35,) if winners_only else (0.35, 0.85)
    for max_slice_ratio in passes:
        if raised >= target_usdt - 0.02:
            break
        for h in ranked:
            if raised >= target_usdt - 0.02:
                break
            pair = h["pair"]
            with state_lock:
                live_h = STATE["holdings"].get(pair)
                if not live_h:
                    continue
                cur_qty = float(live_h["qty"])
                bid_px = float(live_h["last_price"])
                cur_val = cur_qty * bid_px
                cost_u = float(live_h["cost_usdt"])
                min_u = float(live_h.get("real_min_usdt", 0.12))
                step_str = live_h.get("step_str", "0.0001")
                fee_pct = float(live_h.get("fee_pct", 0.10))

            needed = target_usdt - raised
            if winners_only:
                profit_slice = max(0.0, cur_val - cost_u)
                max_trim_val = min(profit_slice, max(0.0, cur_val - min_u))
            else:
                max_trim_val = min(cur_val * max_slice_ratio, max(0.0, cur_val - min_u))
                if max_trim_val < min_u and max_slice_ratio > 0.50 and cur_val >= min_u:
                    max_trim_val = cur_val

            if max_trim_val < min_u:
                continue

            desired_trim = max(min_u, min(needed * 1.01, max_trim_val))
            sell_qty, _ = floor_to_step(desired_trim / max(1e-12, bid_px), step_str)
            if sell_qty <= 0 or sell_qty > cur_qty:
                continue
            if (sell_qty * bid_px) < min_u * 0.95:
                continue

            if mode == "LIVE":
                ok, _ = place_live_market_sell(exch, pair, sell_qty, step_str)
                if not ok:
                    time.sleep(0.08)
                    continue
                time.sleep(0.08)

            gross = sell_qty * bid_px
            fee = round(gross * (fee_pct / 100.0), 6)
            net = round(max(0.0, gross - fee), 6)

            with state_lock:
                live_h = STATE["holdings"].get(pair)
                if live_h:
                    rem_qty = max(0.0, float(live_h["qty"]) - sell_qty)
                    if rem_qty * bid_px < 0.02:
                        STATE["holdings"].pop(pair, None)
                    else:
                        new_val = round(rem_qty * bid_px, 6)
                        live_h["qty"] = rem_qty
                        live_h["cost_usdt"] = new_val
                        live_h["value_usdt"] = new_val
                        live_h["pnl_usdt"] = 0.0
                        live_h["pnl_pct"] = 0.0
                        live_h["rebalances"] = int(live_h.get("rebalances", 0)) + 1
                STATE["stats"]["total_fees_paid_usdt"] = round(STATE["stats"].get("total_fees_paid_usdt", 0.0) + fee, 4)

            raised += net
            fees += fee
            trimmed_cnt += 1
            JOB_STATUS["done"] = min(JOB_STATUS["total"], trimmed_cnt)

    return round(raised, 4), round(fees, 4), trimmed_cnt


def reset_profit_baselines():
    """Resets ALL profit/growth displays cleanly to $0.00 after Harvest or Compound."""
    mode = STATE.get("mode", "PAPER")
    hold_val = sum(float(h.get("value_usdt", 0.0)) for h in STATE.get("holdings", {}).values())
    cash_val = float(STATE.get("live_spot_usdt", 0.0)) if mode == "LIVE" else float(STATE.get("paper_cash_usdt", 0.0))
    pool_val = float(STATE.get("compound_pool_usdt", 0.0))
    vault_val = float(STATE.get("harvested_usdt_vault", 0.0))
    active_eq = round(hold_val + cash_val + pool_val, 4)
    total_eq = round(active_eq + vault_val, 4)
    STATE["active_principal_usdt"] = active_eq
    STATE["daily_open_equity"] = total_eq
    STATE["chart_baseline_usdt"] = total_eq


def bg_deploy_task(amt, cnt, only_new=False):
    try:
        exch = STATE.get("exchange", "KUCOIN")
        mode = STATE.get("mode", "PAPER")
        lbl = f"{exch}: Deploying Leftover ${amt:.2f} into New Coins" if only_new else f"{exch}: Deploying ${amt:.2f} (Target {cnt} Coins)"
        JOB_STATUS.update({"running": True, "title": lbl, "done": 0, "total": cnt, "error": "", "last_msg": ""})

        if mode == "LIVE":
            if not has_active_keys(exch):
                raise ValueError(f"Connect your {exch} Spot API keys first for Live Mode.")
            avail = fetch_live_usdt_balance(exch)
            amt = min(amt, avail)

        bought, spent, fees, _ = execute_buys_from_budget(amt, cnt, only_new_coins=only_new, deduct_from_cash=True)
        if bought == 0:
            min_ex = "10.10" if exch == "GATEIO" else "0.20"
            raise ValueError(f"Amount ${amt:.2f} could not buy any new coins on {exch} (min ~${min_ex}/coin).")

        with state_lock:
            avg_per = spent / max(1, bought)
            msg = f"🚀 [{mode} • {exch}] Bought {bought} coins (${spent:.2f} | ~${avg_per:.2f}/coin | Fees: ${fees:.4f})"
            add_log(msg)
            JOB_STATUS["last_msg"] = msg
            save_state()
        run_index_cycle(force_manual=True)
    except Exception as e:
        JOB_STATUS["error"] = str(e)
        with state_lock:
            add_log(f"⚠️ Deploy error: {str(e)[:95]}")
    finally:
        JOB_STATUS["running"] = False


def bg_harvest_task(sell_pct, profit_only):
    try:
        JOB_STATUS.update({"running": True, "title": "Running Surgical Harvest...", "done": 0, "total": 100, "error": "", "last_msg": ""})
        with state_lock:
            exch = STATE.get("exchange", "KUCOIN")
            mode = STATE.get("mode", "PAPER")
            holdings = STATE.get("holdings", {})
            if not holdings:
                raise ValueError("No active coins in your Index Basket to harvest.")
            basket_val = sum(float(h.get("value_usdt", 0.0)) for h in holdings.values())
            cash_val = float(STATE.get("live_spot_usdt", 0.0)) if mode == "LIVE" else float(STATE.get("paper_cash_usdt", 0.0))
            pool_val = float(STATE.get("compound_pool_usdt", 0.0))
            active_equity = basket_val + cash_val + pool_val
            active_principal = float(STATE.get("active_principal_usdt", STATE.get("total_deposited_usdt", 100.0)))
            cutoff = float(STATE.get("loser_cutoff_pct", -10.0))

        if mode == "LIVE" and not has_active_keys(exch):
            raise ValueError(f"Connect {exch} Spot API keys first for Live Harvest.")

        if profit_only:
            avail_profit = round(active_equity - active_principal, 4)
            if avail_profit < 0.15:
                raise ValueError(f"No new profit available to harvest yet ($0.00). Wait for your basket to grow.")
            target_harvest = min(avail_profit, basket_val * 0.85)
            lbl_pct = "PROFIT"
        else:
            actual_pct = max(1.0, min(90.0, float(sell_pct or 10.0)))
            target_harvest = round(basket_val * (actual_pct / 100.0), 4)
            lbl_pct = f"{actual_pct:.0f}%"

        cropped_cnt, loser_cash, loser_fees, _ = surgical_crop_losers(exch, mode, cutoff)
        replaced_cnt = 0
        rep_fees = 0.0
        if cropped_cnt > 0 and loser_cash >= (10.10 if exch == "GATEIO" else 0.15):
            JOB_STATUS["title"] = f"Replacing {cropped_cnt} Cropped Loser(s) with Fresh Coins"
            replaced_cnt, _, rep_fees, _ = execute_buys_from_budget(
                loser_cash, target_count=max(cropped_cnt, 5), only_new_coins=True, deduct_from_cash=False
            )

        raised_usdt, trim_fees, trimmed_cnt = surgical_trim_winners(exch, mode, target_harvest, winners_only=profit_only)
        if raised_usdt <= 0.05 and cropped_cnt == 0:
            raise ValueError(f"Not enough profitable slice above {exch}'s minimum order size to harvest ${target_harvest:.2f}.")

        total_op_fees = round(loser_fees + rep_fees + trim_fees, 4)
        with state_lock:
            STATE["harvested_usdt_vault"] = round(STATE.get("harvested_usdt_vault", 0.0) + raised_usdt, 4)
            STATE["stats"]["total_harvests"] = int(STATE["stats"].get("total_harvests", 0)) + 1
            reset_profit_baselines()
            cut_str = f" • Swapped {cropped_cnt} losers → {replaced_cnt} new" if cropped_cnt else ""
            STATE["rebalance_ledger"].insert(0, {
                "time": datetime.utcnow().strftime("%H:%M:%S"),
                "winner": f"HARVEST ({lbl_pct})",
                "trimmed": f"+${raised_usdt:.2f} USDT",
                "action": f"Trimmed {trimmed_cnt} winners{cut_str}"
            })
            STATE["rebalance_ledger"] = STATE["rebalance_ledger"][:40]
            msg = f"💰🔒 [HARVESTED] Locked +${raised_usdt:.2f} USDT from {trimmed_cnt} winners (Fees: ${total_op_fees:.4f}){cut_str} • Profit reset to $0.00"
            add_log(msg)
            JOB_STATUS["last_msg"] = msg
            save_state()

        run_index_cycle(force_manual=True)
    except Exception as e:
        JOB_STATUS["error"] = str(e)
        with state_lock:
            add_log(f"⚠️ Harvest notice: {str(e)[:95]}")
    finally:
        JOB_STATUS["running"] = False


def bg_compound_task(include_cash=True):
    """One-Click Compound: automatically skims ALL winner profit + leftover cash (no % needed)."""
    try:
        JOB_STATUS.update({"running": True, "title": "Checking Winner Profit & Leftover Cash...", "done": 0, "total": 100, "error": "", "last_msg": ""})
        with state_lock:
            exch = STATE.get("exchange", "KUCOIN")
            mode = STATE.get("mode", "PAPER")
            holdings = STATE.get("holdings", {})
            if not holdings:
                raise ValueError("No active coins in your Index Basket to compound.")
            cash_val = float(STATE.get("live_spot_usdt", 0.0)) if mode == "LIVE" else float(STATE.get("paper_cash_usdt", 0.0))
            pool_val = float(STATE.get("compound_pool_usdt", 0.0))
            cutoff = float(STATE.get("loser_cutoff_pct", -10.0))
            target_cnt = int(STATE.get("target_coin_count", 500))
            trimmable_winner_profit = sum(
                max(0.0, float(h["value_usdt"]) - float(h["cost_usdt"]))
                for h in holdings.values()
                if float(h.get("pnl_pct", 0.0)) > 0.5 and (float(h["value_usdt"]) - float(h["cost_usdt"])) >= float(h.get("real_min_usdt", 0.12))
            )

        if mode == "LIVE" and not has_active_keys(exch):
            raise ValueError(f"Connect {exch} Spot API keys first for Live Compounding.")

        min_req = 10.10 if exch == "GATEIO" else 0.15
        cash_avail = cash_val if (include_cash and cash_val >= min_req) else 0.0
        target_skim = round(trimmable_winner_profit, 4)

        if target_skim < min_req and cash_avail < min_req and pool_val < min_req:
            raise ValueError(
                f"Nothing to compound right now! Winner profit is ${trimmable_winner_profit:.2f} & Cash is ${cash_val:.2f} "
                f"(needs ≥ ${min_req:.2f} on {exch}). Wait for new profits first."
            )

        cropped_cnt, loser_cash, loser_fees, _ = surgical_crop_losers(exch, mode, cutoff)
        skimmed_usdt, trim_fees, trimmed_cnt = surgical_trim_winners(exch, mode, target_skim, winners_only=True)

        total_compound_budget = round(loser_cash + skimmed_usdt + pool_val + cash_avail, 4)
        if total_compound_budget < min_req:
            raise ValueError(f"Compounding pool (${total_compound_budget:.2f}) is below {exch}'s ${min_req:.2f} minimum. Nothing bought.")

        with state_lock:
            if pool_val > 0:
                STATE["compound_pool_usdt"] = 0.0
            if cash_avail > 0 and mode == "PAPER":
                STATE["paper_cash_usdt"] = round(max(0.0, STATE.get("paper_cash_usdt", 0.0) - cash_avail), 4)
            save_state()

        JOB_STATUS["title"] = f"Compounding ${total_compound_budget:.2f} into New Coins..."
        new_bought, new_spent, buy_fees, _ = execute_buys_from_budget(
            total_compound_budget, target_count=target_cnt, only_new_coins=True, deduct_from_cash=False
        )

        if new_bought == 0:
            raise ValueError(f"Could not buy any new coins with ${total_compound_budget:.2f} on {exch}. Returned to Cash.")

        total_op_fees = round(loser_fees + trim_fees + buy_fees, 4)
        with state_lock:
            STATE["stats"]["total_compounds"] = int(STATE["stats"].get("total_compounds", 0)) + 1
            STATE["stats"]["compounded_profit_usdt"] = round(STATE["stats"].get("compounded_profit_usdt", 0.0) + new_spent, 4)
            reset_profit_baselines()
            cut_str = f" • Cut {cropped_cnt} losers" if cropped_cnt else ""
            STATE["rebalance_ledger"].insert(0, {
                "time": datetime.utcnow().strftime("%H:%M:%S"),
                "winner": "COMPOUND (ALL)",
                "trimmed": f"${new_spent:.2f}",
                "action": f"Bought +{new_bought} New Coins{cut_str}"
            })
            STATE["rebalance_ledger"] = STATE["rebalance_ledger"][:40]
            msg = (
                f"🚀♻️ [COMPOUNDED] Skimmed ${skimmed_usdt:.2f} profit + Cash{cut_str} → "
                f"Bought +{new_bought} NEW coins (${new_spent:.2f} | Fees: ${total_op_fees:.4f}) • Profit reset to $0.00"
            )
            add_log(msg)
            JOB_STATUS["last_msg"] = msg
            save_state()

        run_index_cycle(force_manual=True)
    except Exception as e:
        JOB_STATUS["error"] = str(e)
        with state_lock:
            add_log(f"⚠️ Compound notice: {str(e)[:95]}")
    finally:
        JOB_STATUS["running"] = False


# =============================================================================
# AUTO-REDEMPTION + PROFIT-ONLY AUTO-REBALANCE + LIVE 5s TICKER ENGINE
# =============================================================================
def check_blacklist_redemptions(tk_map):
    bl = STATE.get("blacklisted_pairs", [])
    if not bl:
        return
    meta_map = STATE.setdefault("blacklist_meta", {})
    now_ts = time.time()
    redeemed = []

    for pair in list(bl):
        tk = tk_map.get(pair)
        if not tk:
            continue
        info = meta_map.get(pair, {})
        if now_ts - float(info.get("ts", 0.0)) < 300:
            continue
        exit_px = float(info.get("exit_price", 0.0))
        cur_bid = float(tk.get("bid", 0.0))
        chg_24h = float(tk.get("change_24h", 0.0))

        if (exit_px > 0 and cur_bid >= exit_px * 1.10) or (chg_24h >= 5.0):
            bl.remove(pair)
            meta_map.pop(pair, None)
            redeemed.append((pair, chg_24h))

    if redeemed:
        STATE["blacklisted_pairs"] = bl
        for pair, chg in redeemed:
            add_log(f"🌟 [REDEEMED] {pair} recovered (24h: {chg:+.2f}%) — removed from blacklist & ready for rebuy!")


def run_index_cycle(force_manual=False):
    if JOB_STATUS.get("running"):
        return
    if not cycle_lock.acquire(blocking=force_manual):
        return

    try:
        with state_lock:
            exch = STATE.get("exchange", "KUCOIN")
            mode = STATE.get("mode", "PAPER")
            auto_reb = bool(STATE.get("auto_rebalance", True))
            reb_trigger = float(STATE.get("rebalance_trigger_pct", 25.0))
            keys_ok = has_active_keys(exch)

        if keys_ok:
            try:
                spot_usdt = fetch_live_usdt_balance(exch)
                with state_lock:
                    STATE["api_connected"] = True
                    STATE["live_spot_usdt"] = spot_usdt
                    STATE["api_status_msg"] = f"{exch} Connected (Trading Account: ${spot_usdt:.2f} USDT)"
            except Exception as e:
                with state_lock:
                    STATE["api_connected"] = False
                    STATE["api_status_msg"] = f"{exch} API Notice: {str(e)[:60]}"
        else:
            with state_lock:
                STATE["api_connected"] = False
                min_txt = "~$0.10–$1/coin, 5% Whale Cap" if exch == "KUCOIN" else "$10/coin min, 0.2% fee"
                STATE["api_status_msg"] = f"{exch} Live-Parity Paper Mode ({min_txt})"

        try:
            tk_map = fetch_exchange_tickers(exch)
        except Exception:
            return

        total_holdings_val = 0.0
        with state_lock:
            holdings = STATE.get("holdings", {})
            check_blacklist_redemptions(tk_map)

            for pair, h in holdings.items():
                tk = tk_map.get(pair)
                if tk:
                    bid_px = tk["bid"]
                    h["last_price"] = bid_px
                    h["ask_price"] = tk["ask"]
                    h["change_24h"] = round(tk["change_24h"], 2)
                val = float(h["qty"]) * float(h["last_price"])
                cost = max(0.000001, float(h["cost_usdt"]))
                pnl_u = val - cost
                pnl_p = (pnl_u / cost) * 100.0
                h["value_usdt"] = round(val, 6)
                h["pnl_usdt"] = round(pnl_u, 6)
                h["pnl_pct"] = round(pnl_p, 2)
                total_holdings_val += val

            # PROFIT-ONLY AUTO-REBALANCE (eliminates ping-pong loop!)
            if auto_reb and len(holdings) >= 2 and total_holdings_val > 0:
                winners = [
                    h for h in holdings.values()
                    if float(h.get("pnl_pct", 0.0)) >= reb_trigger
                    and float(h.get("pnl_usdt", 0.0)) >= float(h.get("real_min_usdt", 0.15))
                ]
                laggards = sorted(holdings.values(), key=lambda x: x["pnl_pct"])

                for w in winners[:3]:
                    trim_usdt = round(float(w["value_usdt"]) - float(w["cost_usdt"]), 6)
                    if trim_usdt < float(w.get("real_min_usdt", 0.15)):
                        continue
                    trim_qty, _ = floor_to_step(trim_usdt / max(1e-12, float(w["last_price"])), w.get("step_str", "0.0001"))
                    if trim_qty <= 0 or trim_qty >= float(w["qty"]):
                        continue
                    if mode == "LIVE" and keys_ok:
                        ok_s, _ = place_live_market_sell(exch, w["pair"], trim_qty, w.get("step_str", "0.0001"))
                        if not ok_s:
                            continue

                    actual_trim_gross = trim_qty * float(w["last_price"])
                    sell_fee = round(actual_trim_gross * (float(w.get("fee_pct", 0.10)) / 100.0), 6)
                    net_trimmed = round(actual_trim_gross - sell_fee, 6)

                    rem_qty = max(0.0, float(w["qty"]) - trim_qty)
                    new_val = round(rem_qty * float(w["last_price"]), 6)
                    w["qty"] = rem_qty
                    w["cost_usdt"] = new_val
                    w["value_usdt"] = new_val
                    w["pnl_usdt"] = 0.0
                    w["pnl_pct"] = 0.0
                    w["rebalances"] = int(w.get("rebalances", 0)) + 1
                    STATE["stats"]["total_fees_paid_usdt"] = round(STATE["stats"].get("total_fees_paid_usdt", 0.0) + sell_fee, 4)

                    target_lag = laggards[0] if laggards and laggards[0]["pair"] != w["pair"] else None
                    reinvest_note = "Swept to Compound Pool"
                    if target_lag and net_trimmed >= float(target_lag.get("real_min_usdt", 0.15)):
                        ok_buy = True
                        if mode == "LIVE" and keys_ok:
                            ok_buy, _ = place_live_market_buy(exch, target_lag["pair"], net_trimmed)
                        if ok_buy:
                            buy_fee = round(net_trimmed * (float(target_lag.get("fee_pct", 0.10)) / 100.0), 6)
                            buy_net = net_trimmed - buy_fee
                            ask_lag = float(target_lag.get("ask_price") or target_lag["last_price"])
                            add_qty, _ = floor_to_step(buy_net / max(1e-12, ask_lag), target_lag.get("step_str", "0.0001"))
                            target_lag["qty"] = float(target_lag["qty"]) + add_qty
                            target_lag["cost_usdt"] = round(float(target_lag["cost_usdt"]) + net_trimmed, 6)
                            target_lag["value_usdt"] = round(target_lag["qty"] * float(target_lag["last_price"]), 6)
                            STATE["stats"]["total_fees_paid_usdt"] = round(STATE["stats"].get("total_fees_paid_usdt", 0.0) + buy_fee, 4)
                            reinvest_note = f"Bought Dip -> {target_lag['base']}"
                        else:
                            STATE["compound_pool_usdt"] = round(STATE.get("compound_pool_usdt", 0.0) + net_trimmed, 4)
                    else:
                        STATE["compound_pool_usdt"] = round(STATE.get("compound_pool_usdt", 0.0) + net_trimmed, 4)

                    STATE["stats"]["total_rebalances"] += 1
                    STATE["stats"]["compounded_profit_usdt"] = round(STATE["stats"]["compounded_profit_usdt"] + net_trimmed, 4)
                    STATE["rebalance_ledger"].insert(0, {
                        "time": datetime.utcnow().strftime("%H:%M:%S"),
                        "winner": w["pair"],
                        "trimmed": f"${net_trimmed:.2f}",
                        "action": reinvest_note
                    })
                    STATE["rebalance_ledger"] = STATE["rebalance_ledger"][:40]
                    add_log(f"♻️ [AUTO-TRIM] Trimmed +${net_trimmed:.2f} profit from {w['pair']} → {reinvest_note}")

            cash_val = float(STATE.get("live_spot_usdt", 0.0)) if mode == "LIVE" else float(STATE.get("paper_cash_usdt", 0.0))
            pool_val = float(STATE.get("compound_pool_usdt", 0.0))
            vault_val = float(STATE.get("harvested_usdt_vault", 0.0))
            total_equity = round(total_holdings_val + cash_val + pool_val + vault_val, 4)
            deposited = max(0.01, float(STATE.get("total_deposited_usdt", 100.0)))
            total_pnl = round(total_equity - deposited, 4)
            total_pnl_pct = round((total_pnl / deposited) * 100.0, 2)

            if total_equity > 0:
                if STATE.get("all_time_high", 0.0) <= 0.0 or total_equity > float(STATE["all_time_high"]):
                    STATE["all_time_high"] = total_equity
                if STATE.get("all_time_low", 0.0) <= 0.0 or total_equity < float(STATE["all_time_low"]):
                    STATE["all_time_low"] = total_equity

            today_str = datetime.utcnow().strftime("%Y-%m-%d")
            if STATE.get("daily_open_date") != today_str:
                STATE["daily_open_date"] = today_str
                STATE["daily_open_equity"] = total_equity

            now_ts = time.time()
            hist = STATE.get("equity_history", [])
            last_eq = float(hist[-1]["equity"]) if hist else -1.0
            if not hist or abs(total_equity - last_eq) >= 0.0005 or (now_ts - float(hist[-1].get("ts", 0.0)) >= 10.0):
                hist.append({
                    "ts": now_ts,
                    "date": datetime.utcnow().strftime("%b %d, %Y"),
                    "time": datetime.utcnow().strftime("%H:%M:%S"),
                    "equity": total_equity,
                    "deposited": deposited,
                    "pnl_usdt": total_pnl,
                    "pnl_pct": total_pnl_pct
                })
                STATE["equity_history"] = hist[-600:]

            STATE["cycle_count"] = STATE.get("cycle_count", 0) + 1
            STATE["last_update"] = datetime.utcnow().strftime("%H:%M:%S")
            STATE["last_worker_heartbeat"] = now_ts
            save_state()
    finally:
        cycle_lock.release()


def background_worker():
    load_state()
    add_log("🏛️ IndexVault 500 v3.6 Online — One-Click Compound, Profit-Only Auto-Trim & Clean $0.00 Reset.")
    while True:
        run_index_cycle(force_manual=False)
        time.sleep(5.0)


def ensure_worker_alive():
    global worker_started
    now = time.time()
    if not worker_started or (now - STATE.get("last_worker_heartbeat", 0) > 40):
        worker_started = True
        STATE["last_worker_heartbeat"] = now
        threading.Thread(target=background_worker, daemon=True).start()


@app.before_request
def check_worker():
    ensure_worker_alive()


# =============================================================================
# PWA MOBILE INSTALLER ENDPOINTS
# =============================================================================
@app.route("/manifest.json")
def pwa_manifest():
    return jsonify({
        "name": "IndexVault 500 PRO",
        "short_name": "IndexVault",
        "start_url": "/",
        "display": "standalone",
        "background_color": "#04060a",
        "theme_color": "#00d09c",
        "icons": [{"src": "/icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any maskable"}]
    })


@app.route("/icon.svg")
def pwa_icon():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">
      <rect width="512" height="512" rx="115" fill="#071014"/>
      <circle cx="256" cy="256" r="205" fill="none" stroke="#00d09c" stroke-width="18"/>
      <path d="M135 335 L210 265 L275 295 L375 170" fill="none" stroke="#f59e0b" stroke-width="34" stroke-linecap="round" stroke-linejoin="round"/>
      <circle cx="375" cy="170" r="22" fill="#00d09c"/>
    </svg>"""
    return Response(svg, mimetype="image/svg+xml")


@app.route("/sw.js")
def pwa_sw():
    return Response("self.addEventListener('fetch', e => {});", mimetype="application/javascript")


# =============================================================================
# API ENDPOINTS
# =============================================================================
@app.route("/api/state")
def api_state():
    with state_lock:
        safe = STATE.copy()
        for sec_k in ("kucoin_api_key", "kucoin_api_secret", "kucoin_passphrase", "gate_api_key", "gate_api_secret"):
            safe[sec_k] = ""
        safe["job"] = JOB_STATUS.copy()
        return jsonify(safe)


@app.route("/api/clear_job_notice", methods=["POST"])
def api_clear_job_notice():
    JOB_STATUS["error"] = ""
    JOB_STATUS["last_msg"] = ""
    return jsonify({"ok": True})


@app.route("/api/preview_capacity", methods=["POST"])
def api_preview_capacity():
    d = request.json or {}
    amt = max(1.0, float(d.get("amount_usdt") or 100.0))
    cnt = max(5, min(600, int(float(d.get("coin_count") or 500))))
    exch = STATE.get("exchange", "KUCOIN")
    bl = STATE.get("blacklisted_pairs", [])
    try:
        cands = fetch_top_candidates(exch, limit=max(650, cnt + 40), exclude_pairs=bl)
        plan = plan_realistic_allocation(cands, amt, cnt, exch=exch)
        est_fees = sum(a * (c["fee_pct"] / 100.0) for c, a in plan)
        avg_cost = (sum(a for _, a in plan) / len(plan)) if plan else 0.0
        return jsonify({
            "ok": True,
            "exchange": exch,
            "buyable_coins": len(plan),
            "eligible_catalog": len(cands),
            "avg_per_coin": round(avg_cost, 2),
            "est_fees_usdt": round(est_fees, 4)
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:80]}), 400


@app.route("/api/deploy_leftover_cash", methods=["POST"])
def api_deploy_leftover_cash():
    if JOB_STATUS.get("running"):
        return jsonify({"ok": False, "error": "A background job is already running."}), 400
    with state_lock:
        mode = STATE.get("mode", "PAPER")
        cash = float(STATE.get("live_spot_usdt", 0.0)) if mode == "LIVE" else float(STATE.get("paper_cash_usdt", 0.0))
        cnt = int(STATE.get("target_coin_count", 500))
    if cash < 0.25:
        return jsonify({"ok": False, "error": f"No spendable leftover cash (${cash:.2f})."}), 400
    threading.Thread(target=bg_deploy_task, args=(cash, cnt, True), daemon=True).start()
    return jsonify({"ok": True, "started": True})


@app.route("/api/clear_blacklist", methods=["POST"])
def api_clear_blacklist():
    with state_lock:
        STATE["blacklisted_pairs"] = []
        STATE["blacklist_meta"] = {}
        add_log("🧹 Cleared loser blacklist — all coins eligible again.")
        save_state()
    return jsonify({"ok": True})


@app.route("/api/switch_exchange", methods=["POST"])
def api_switch_exchange():
    if JOB_STATUS.get("running"):
        return jsonify({"ok": False, "error": "Wait for the current background job to finish."}), 400
    d = request.json or {}
    new_ex = (d.get("exchange") or "KUCOIN").upper()
    if new_ex not in ("KUCOIN", "GATEIO"):
        return jsonify({"ok": False, "error": "Invalid exchange"}), 400
    with state_lock:
        if STATE.get("exchange") != new_ex:
            STATE["exchange"] = new_ex
            STATE["mode"] = "PAPER"
            STATE["holdings"] = {}
            STATE["blacklisted_pairs"] = []
            STATE["blacklist_meta"] = {}
            STATE["paper_cash_usdt"] = 100.0
            STATE["harvested_usdt_vault"] = 0.0
            STATE["total_deposited_usdt"] = 100.0
            STATE["active_principal_usdt"] = 100.0
            STATE["chart_baseline_usdt"] = 100.0
            STATE["compound_pool_usdt"] = 0.0
            STATE["all_time_high"] = 100.0
            STATE["all_time_low"] = 100.0
            STATE["daily_open_equity"] = 100.0
            STATE["equity_history"] = []
            STATE["rebalance_ledger"] = []
            STATE["stats"] = {"total_rebalances": 0, "compounded_profit_usdt": 0.0, "total_harvests": 0, "total_compounds": 0, "total_fees_paid_usdt": 0.0}
            add_log(f"🔀 Switched Exchange to {new_ex} (Reset to $100.00 Live-Parity Paper Mode).")
            save_state()
    run_index_cycle(force_manual=True)
    return jsonify({"ok": True})


@app.route("/api/deploy_index", methods=["POST"])
def api_deploy_index():
    if JOB_STATUS.get("running"):
        return jsonify({"ok": False, "error": "A background job is already running."}), 400
    d = request.json or {}
    amt = max(1.0, float(d.get("amount_usdt") or 100.0))
    cnt = max(5, min(600, int(float(d.get("coin_count") or 500))))
    with state_lock:
        if STATE.get("mode") == "PAPER":
            if len(STATE.get("holdings", {})) == 0:
                STATE["paper_cash_usdt"] = amt
                STATE["total_deposited_usdt"] = amt
                STATE["active_principal_usdt"] = amt
                STATE["chart_baseline_usdt"] = amt
                STATE["daily_open_equity"] = amt
                STATE["all_time_high"] = amt
                STATE["all_time_low"] = amt
                STATE["equity_history"] = []
            else:
                STATE["paper_cash_usdt"] = round(STATE.get("paper_cash_usdt", 0.0) + amt, 4)
                STATE["total_deposited_usdt"] = round(STATE.get("total_deposited_usdt", 0.0) + amt, 4)
                STATE["active_principal_usdt"] = round(STATE.get("active_principal_usdt", 0.0) + amt, 4)
                STATE["chart_baseline_usdt"] = round(STATE.get("chart_baseline_usdt", 0.0) + amt, 4)
        else:
            STATE["total_deposited_usdt"] = round(STATE.get("total_deposited_usdt", 0.0) + amt, 4)
            STATE["active_principal_usdt"] = round(STATE.get("active_principal_usdt", 0.0) + amt, 4)
            STATE["chart_baseline_usdt"] = round(STATE.get("chart_baseline_usdt", 0.0) + amt, 4)
        STATE["target_coin_count"] = cnt
        save_state()

    threading.Thread(target=bg_deploy_task, args=(amt, cnt, False), daemon=True).start()
    return jsonify({"ok": True, "started": True})


@app.route("/api/harvest_and_rebuy", methods=["POST"])
def api_harvest_and_rebuy():
    if JOB_STATUS.get("running"):
        return jsonify({"ok": False, "error": "A background job is already running."}), 400
    d = request.json or {}
    profit_only = bool(d.get("profit_only", False))
    sell_pct = d.get("sell_pct", 10.0)
    threading.Thread(target=bg_harvest_task, args=(sell_pct, profit_only), daemon=True).start()
    return jsonify({"ok": True, "started": True})


@app.route("/api/compound_basket", methods=["POST"])
def api_compound_basket():
    if JOB_STATUS.get("running"):
        return jsonify({"ok": False, "error": "A background job is already running."}), 400
    d = request.json or {}
    include_cash = bool(d.get("include_cash", True))
    threading.Thread(target=bg_compound_task, args=(include_cash,), daemon=True).start()
    return jsonify({"ok": True, "started": True})


@app.route("/api/toggle_mode", methods=["POST"])
def api_toggle_mode():
    with state_lock:
        exch = STATE.get("exchange", "KUCOIN")
        if STATE.get("mode") == "PAPER" and not has_active_keys(exch):
            return jsonify({"ok": False, "error": f"Connect your {exch} Spot API keys before switching to LIVE mode."}), 400
        STATE["mode"] = "LIVE" if STATE.get("mode") == "PAPER" else "PAPER"
        add_log(f"🔀 Switched {exch} Mode to: {STATE['mode']}")
        save_state()
    run_index_cycle(force_manual=True)
    return jsonify({"ok": True})


@app.route("/api/toggle_rebalance", methods=["POST"])
def api_toggle_rebalance():
    with state_lock:
        STATE["auto_rebalance"] = not bool(STATE.get("auto_rebalance", True))
        add_log(f"♻️ Auto-Rebalance switched {'ON' if STATE['auto_rebalance'] else 'OFF'}.")
        save_state()
    return jsonify({"ok": True})


@app.route("/api/update_config", methods=["POST"])
def api_update_config():
    d = request.json or {}
    with state_lock:
        if d.get("rebalance_trigger_pct"):
            STATE["rebalance_trigger_pct"] = max(5.0, min(100.0, float(d["rebalance_trigger_pct"])))
        add_log(f"⚙️ Saved Rebalance Trigger: +{STATE['rebalance_trigger_pct']}%")
        save_state()
    return jsonify({"ok": True})


@app.route("/api/reset_paper", methods=["POST"])
def api_reset_paper():
    d = request.json or {}
    amt = max(1.0, float(d.get("amount_usdt") or 100.0))
    with state_lock:
        STATE["holdings"] = {}
        STATE["blacklisted_pairs"] = []
        STATE["blacklist_meta"] = {}
        STATE["paper_cash_usdt"] = amt
        STATE["harvested_usdt_vault"] = 0.0
        STATE["total_deposited_usdt"] = amt
        STATE["active_principal_usdt"] = amt
        STATE["chart_baseline_usdt"] = amt
        STATE["compound_pool_usdt"] = 0.0
        STATE["all_time_high"] = amt
        STATE["all_time_low"] = amt
        STATE["daily_open_equity"] = amt
        STATE["equity_history"] = []
        STATE["rebalance_ledger"] = []
        STATE["stats"] = {"total_rebalances": 0, "compounded_profit_usdt": 0.0, "total_harvests": 0, "total_compounds": 0, "total_fees_paid_usdt": 0.0}
        add_log(f"🧹 Paper Portfolio reset to ${amt:.2f} USDT.")
        save_state()
    return jsonify({"ok": True})


@app.route("/api/sweep", methods=["POST"])
def api_sweep():
    run_index_cycle(force_manual=True)
    return jsonify({"ok": True})


@app.route("/api/sync_keys", methods=["POST"])
def api_sync_keys():
    d = request.json or {}
    exch = STATE.get("exchange", "KUCOIN")
    rk = (d.get("api_key") or "").strip().replace(" ", "").replace("\n", "")
    rs = (d.get("api_secret") or "").strip().replace(" ", "").replace("\n", "")
    rp = (d.get("api_passphrase") or "").strip().replace("\n", "")

    if exch == "KUCOIN":
        if not rk or not rs or not rp:
            return jsonify({"ok": False, "error": "Enter KuCoin API Key, Secret, and Passphrase"}), 400
        try:
            u = fetch_live_usdt_balance("KUCOIN", (rk, rs, rp))
            with state_lock:
                STATE["kucoin_api_key"] = rk
                STATE["kucoin_api_secret"] = rs
                STATE["kucoin_passphrase"] = rp
                STATE["api_connected"] = True
                STATE["live_spot_usdt"] = u
                STATE["api_status_msg"] = f"KuCoin Connected (Trading Account: ${u:.2f} USDT)"
                add_log(f"🔗 KuCoin API Verified! Trading Account: ${u:.2f} USDT")
                save_state()
            return jsonify({"ok": True, "usdt_balance": u})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)[:85]}), 400
    else:
        if not rk or not rs:
            return jsonify({"ok": False, "error": "Enter Gate.io API Key and Secret"}), 400
        try:
            u = fetch_live_usdt_balance("GATEIO", (rk, rs))
            with state_lock:
                STATE["gate_api_key"] = rk
                STATE["gate_api_secret"] = rs
                STATE["api_connected"] = True
                STATE["live_spot_usdt"] = u
                STATE["api_status_msg"] = f"Gate.io Connected (Spot Available: ${u:.2f} USDT)"
                add_log(f"🔗 Gate.io API Verified! Spot Available: ${u:.2f} USDT")
                save_state()
            return jsonify({"ok": True, "usdt_balance": u})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)[:85]}), 400


# =============================================================================
# PEAK TRUST-WALLET STYLE OBSIDIAN-GLASS UI — INDEXVAULT 500 PRO v3.6
# =============================================================================
HTML_UI = """
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />
  <meta name="theme-color" content="#00d09c" />
  <link rel="manifest" href="/manifest.json" />
  <link rel="icon" type="image/svg+xml" href="/icon.svg" />
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&family=JetBrains+Mono:wght@500;700;800&display=swap" rel="stylesheet" />
  <title>IndexVault 500 PRO v3.6 | One-Click Compound</title>
  <style>
    :root {
      --bg: #04060a;
      --card: rgba(12, 17, 26, 0.88);
      --border: rgba(255, 255, 255, 0.08);
      --ku: #00d09c;
      --ku-soft: rgba(0, 208, 156, 0.14);
      --gold: #f59e0b;
      --purple: #a855f7;
      --green: #00f5a0;
      --cyan: #38bdf8;
      --red: #ff3b6b;
      --text: #f1f5f9;
      --muted: #8b95a9;
      --mono: 'JetBrains Mono', ui-monospace, monospace;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: 'Inter', -apple-system, sans-serif; }
    body {
      background-color: var(--bg);
      background-image:
        radial-gradient(ellipse 75% 45% at 15% -10%, rgba(0, 208, 156, 0.16), transparent 65%),
        radial-gradient(ellipse 65% 40% at 88% 0%, rgba(168, 85, 247, 0.12), transparent 60%),
        linear-gradient(rgba(255,255,255,0.015) 1px, transparent 1px),
        linear-gradient(90deg, rgba(255,255,255,0.015) 1px, transparent 1px);
      background-size: 100% 100%, 100% 100%, 36px 36px, 36px 36px;
      color: var(--text);
      padding: 18px 14px 44px;
      min-height: 100vh;
      -webkit-font-smoothing: antialiased;
    }
    ::-webkit-scrollbar { width: 6px; height: 6px; }
    ::-webkit-scrollbar-track { background: rgba(255,255,255,0.02); }
    ::-webkit-scrollbar-thumb { background: rgba(255,255,255,0.14); border-radius: 99px; }

    .wrap { max-width: 1280px; margin: 0 auto; }

    .topbar {
      background: linear-gradient(135deg, rgba(10, 26, 24, 0.92), rgba(10, 13, 22, 0.96));
      backdrop-filter: blur(22px);
      border: 1px solid rgba(0, 208, 156, 0.38);
      border-radius: 20px; padding: 18px 22px; margin-bottom: 14px;
      box-shadow: 0 20px 50px rgba(0, 0, 0, 0.65);
    }
    .topbar-row { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; }
    .brand { display: flex; align-items: center; gap: 10px; font-size: 1.48rem; font-weight: 900; letter-spacing: -0.5px; }
    .tag {
      background: linear-gradient(135deg, var(--ku), var(--cyan));
      color: #021c16; font-size: 0.65rem; font-weight: 900; padding: 4px 10px; border-radius: 99px;
      letter-spacing: 0.6px; text-transform: uppercase;
    }
    .subtitle { color: var(--muted); font-size: 0.77rem; margin-top: 5px; display: flex; align-items: center; gap: 6px; }
    .pulse-dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: var(--green); box-shadow: 0 0 10px var(--green); animation: pulse 1.6s infinite; }
    @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.35; } }

    .exch-switch { display: inline-flex; background: rgba(4, 7, 12, 0.85); border: 1px solid rgba(255,255,255,0.12); border-radius: 11px; padding: 3px; gap: 3px; }
    .exch-btn { border: none; background: transparent; color: var(--muted); font-weight: 800; font-size: 0.72rem; padding: 6px 12px; border-radius: 8px; cursor: pointer; }
    .exch-btn.active-ku { background: linear-gradient(135deg, var(--ku), #00a87e); color: #021c16; }
    .exch-btn.active-gate { background: linear-gradient(135deg, var(--gold), #fbbf24); color: #1a1000; }

    .job-banner, .notice-banner { display: none; border-radius: 14px; padding: 12px 16px; margin-bottom: 14px; font-size: 0.79rem; font-weight: 700; }
    .job-banner.active { display: block; background: linear-gradient(135deg, rgba(0, 208, 156, 0.14), rgba(168, 85, 247, 0.12)); border: 1px solid rgba(0, 208, 156, 0.45); }
    .job-track { height: 8px; background: rgba(255,255,255,0.08); border-radius: 99px; overflow: hidden; margin-top: 8px; }
    .job-fill { height: 100%; width: 0%; background: linear-gradient(90deg, var(--ku), var(--purple)); transition: width 0.3s ease; }

    .notice-banner.err { display: flex; justify-content: space-between; align-items: center; gap: 10px; background: rgba(255, 59, 107, 0.14); border: 1px solid rgba(255, 59, 107, 0.45); color: #fecdd3; }
    .notice-banner.ok { display: flex; justify-content: space-between; align-items: center; gap: 10px; background: rgba(0, 245, 160, 0.12); border: 1px solid rgba(0, 245, 160, 0.40); color: #d1fae5; }

    .actions { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
    .btn { cursor: pointer; border: none; border-radius: 11px; padding: 9px 14px; font-weight: 800; font-size: 0.74rem; transition: all 0.15s ease; display: inline-flex; align-items: center; gap: 6px; }
    .btn:hover { filter: brightness(1.08); transform: translateY(-1px); }
    .btn:disabled { opacity: 0.45; cursor: not-allowed; transform: none; }
    .btn-ku { background: linear-gradient(135deg, var(--ku), var(--cyan)); color: #021c16; }
    .btn-purple { background: linear-gradient(135deg, var(--purple), #6366f1); color: #ffffff; box-shadow: 0 4px 16px rgba(168, 85, 247, 0.30); }
    .btn-gold { background: linear-gradient(135deg, var(--gold), #fbbf24); color: #1a1000; }
    .btn-ghost { background: rgba(255,255,255,0.05); border: 1px solid rgba(255,255,255,0.12); color: var(--text); }
    .btn-ghost:hover { border-color: var(--ku); background: var(--ku-soft); }

    .kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(225px, 1fr)); gap: 14px; margin-bottom: 18px; }
    .card { background: var(--card); backdrop-filter: blur(18px); border: 1px solid var(--border); border-radius: 16px; padding: 18px 20px; box-shadow: 0 10px 30px rgba(0, 0, 0, 0.35); }
    .kpi-card { position: relative; overflow: hidden; }
    .kpi-card::before { content: ""; position: absolute; top: 0; left: 0; right: 0; height: 2px; background: linear-gradient(90deg, transparent, rgba(255,255,255,0.2), transparent); }
    .kpi-card.glow-ku::before { background: linear-gradient(90deg, transparent, var(--ku), transparent); }
    .kpi-card.glow-gold::before { background: linear-gradient(90deg, transparent, var(--gold), transparent); }
    .kpi-card.glow-cyan::before { background: linear-gradient(90deg, transparent, var(--cyan), transparent); }
    .kpi-lbl { font-size: 0.67rem; font-weight: 800; text-transform: uppercase; letter-spacing: 0.8px; color: var(--muted); display: flex; justify-content: space-between; align-items: center; }
    .kpi-val { font-family: var(--mono); font-size: 1.6rem; font-weight: 800; margin: 8px 0 4px; letter-spacing: -0.5px; }
    .kpi-sub { font-size: 0.74rem; color: var(--muted); line-height: 1.5; }

    .split { display: grid; grid-template-columns: 1.3fr 1fr; gap: 16px; margin-bottom: 18px; }
    @media (max-width: 960px) { .split { grid-template-columns: 1fr; } }

    .sec-head { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; margin-bottom: 10px; font-size: 0.75rem; font-weight: 800; text-transform: uppercase; letter-spacing: 0.8px; color: #cbd5e1; }

    .tw-header { display: flex; justify-content: space-between; align-items: flex-end; flex-wrap: wrap; gap: 8px; margin-bottom: 10px; }
    .tw-price { font-family: var(--mono); font-size: 1.75rem; font-weight: 900; letter-spacing: -0.6px; }
    .tw-delta { font-family: var(--mono); font-size: 0.78rem; font-weight: 700; margin-top: 2px; }
    .tw-ath-bar { display: flex; gap: 12px; font-family: var(--mono); font-size: 0.72rem; color: var(--muted); background: rgba(255,255,255,0.03); border: 1px solid var(--border); padding: 6px 12px; border-radius: 10px; }
    .chart-wrap {
      background: #07090f; border: 1px solid rgba(255,255,255,0.07); border-radius: 14px;
      padding: 12px 6px 6px 6px; height: 270px; position: relative; touch-action: none; user-select: none; cursor: crosshair;
    }
    canvas#twCanvas { width: 100%; height: 100%; display: block; }
    .tf-bar { display: flex; justify-content: space-between; gap: 6px; margin-top: 10px; background: rgba(255,255,255,0.03); padding: 4px; border-radius: 11px; }
    .tf-btn { flex: 1; border: none; background: transparent; color: var(--muted); font-family: var(--mono); font-size: 0.74rem; font-weight: 800; padding: 7px 0; border-radius: 8px; cursor: pointer; }
    .tf-btn.active { background: rgba(255,255,255,0.12); color: #fff; }

    .harvest-box { background: linear-gradient(135deg, rgba(0, 208, 156, 0.08), rgba(56, 189, 248, 0.04)); border: 1px solid rgba(0, 208, 156, 0.30); border-radius: 14px; padding: 13px; margin-bottom: 12px; }
    .compound-box { background: linear-gradient(135deg, rgba(168, 85, 247, 0.10), rgba(99, 102, 241, 0.05)); border: 1px solid rgba(168, 85, 247, 0.36); border-radius: 14px; padding: 13px; margin-bottom: 14px; }
    .cap-banner { background: rgba(245, 158, 11, 0.09); border: 1px solid rgba(245, 158, 11, 0.32); border-radius: 10px; padding: 9px 12px; font-family: var(--mono); font-size: 0.72rem; color: #fde68a; margin-bottom: 10px; line-height: 1.5; }
    .chip-row { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 9px; }
    .chip { background: rgba(255,255,255,0.05); border: 1px solid rgba(255,255,255,0.12); color: #cbd5e1; font-size: 0.69rem; font-weight: 800; padding: 5px 10px; border-radius: 99px; cursor: pointer; }
    .chip:hover { border-color: var(--ku); color: #fff; background: var(--ku-soft); }
    .preview-strip { font-family: var(--mono); font-size: 0.71rem; color: var(--muted); background: rgba(4, 6, 12, 0.65); border-radius: 9px; padding: 8px 10px; display: flex; justify-content: space-between; flex-wrap: wrap; gap: 6px; margin-bottom: 9px; }

    .movers-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; margin-top: 14px; }
    @media (max-width: 600px) { .movers-grid { grid-template-columns: 1fr; } }
    .mover-box { background: rgba(255,255,255,0.025); border: 1px solid var(--border); border-radius: 12px; padding: 12px; }
    .mover-row { display: flex; justify-content: space-between; font-family: var(--mono); font-size: 0.76rem; padding: 5px 0; border-bottom: 1px solid rgba(255,255,255,0.04); }
    .mover-row:last-child { border-bottom: none; }

    .form-grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-bottom: 10px; }
    .form-grid-3 { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 8px; margin-bottom: 10px; }
    @media (max-width: 560px) { .form-grid-3 { grid-template-columns: 1fr; } }
    label { display: block; font-size: 0.67rem; color: var(--muted); font-weight: 700; margin-bottom: 5px; }
    input[type="number"], input[type="text"], input[type="password"] {
      width: 100%; background: rgba(5, 7, 13, 0.85); border: 1px solid rgba(255,255,255,0.1);
      color: var(--text); padding: 9px 11px; border-radius: 9px; font-family: var(--mono); font-size: 0.81rem;
    }
    input:focus { outline: none; border-color: var(--ku); }

    table { width: 100%; border-collapse: collapse; font-size: 0.76rem; }
    th, td { padding: 9px 8px; text-align: left; border-bottom: 1px solid rgba(255,255,255,0.05); font-family: var(--mono); }
    th { font-family: 'Inter', sans-serif; color: var(--muted); font-size: 0.64rem; text-transform: uppercase; font-weight: 800; position: sticky; top: 0; background: #0c101b; }
    .fee-pill { font-size: 0.64rem; padding: 2px 7px; border-radius: 99px; background: rgba(255,255,255,0.06); color: #cbd5e1; }
    .pager { display: flex; justify-content: space-between; align-items: center; margin-top: 12px; padding-top: 10px; border-top: 1px solid rgba(255,255,255,0.06); font-size: 0.75rem; color: var(--muted); }
    .logs { background: rgba(4, 6, 11, 0.92); border: 1px solid var(--border); border-radius: 12px; padding: 12px 14px; height: 185px; overflow-y: auto; font-family: var(--mono); font-size: 0.72rem; color: #cbd5e1; line-height: 1.65; }
    .c-green { color: var(--green); }
    .c-red { color: var(--red); }
    .c-gold { color: var(--gold); }
    .c-cyan { color: var(--cyan); }
    .c-ku { color: var(--ku); }
    .c-purple { color: #c084fc; }
  </style>
</head>
<body>
<div class="wrap">

  <!-- TOPBAR -->
  <div class="topbar">
    <div class="topbar-row">
      <div>
        <div class="brand">🏛️ INDEXVAULT 500 <span class="tag">v3.6 • ONE-CLICK COMPOUND</span></div>
        <div class="subtitle"><span class="pulse-dot"></span><span id="statusLine">KuCoin Live-Parity Engine • Clean $0.00 Reset & Profit-Only Auto-Trim</span></div>
      </div>
      <div class="actions">
        <div class="exch-switch">
          <button class="exch-btn active-ku" id="exKuBtn" onclick="switchExchange('KUCOIN')">KuCoin</button>
          <button class="exch-btn" id="exGateBtn" onclick="switchExchange('GATEIO')">Gate.io</button>
        </div>
        <button class="btn btn-ku" onclick="installApp()">📲 Install</button>
        <button class="btn btn-gold" onclick="toggleMode()" id="modeBtn">Mode: PAPER</button>
        <button class="btn btn-ghost" onclick="toggleRebalance()" id="rebBtn">♻️ Auto-Rebalance: ON</button>
        <button class="btn btn-ghost" onclick="sweepNow()">⚡ Refresh</button>
      </div>
    </div>
  </div>

  <!-- LIVE BACKGROUND JOB PROGRESS BAR -->
  <div class="job-banner" id="jobBanner">
    <div style="display:flex;justify-content:space-between;align-items:center;font-size:0.8rem;font-weight:800;">
      <span class="c-ku" id="jobTitle">⏳ Running Background Task...</span>
      <span style="font-family:var(--mono);" id="jobPct">0 / 100 (0%)</span>
    </div>
    <div class="job-track"><div class="job-fill" id="jobFill"></div></div>
  </div>

  <!-- LIVE NOTICE / ERROR BANNER -->
  <div class="notice-banner" id="noticeBanner">
    <span id="noticeText"></span>
    <button class="btn btn-ghost" style="padding:3px 9px;font-size:0.68rem;" onclick="dismissNotice()">✕</button>
  </div>

  <!-- 4 KPI CARDS -->
  <div class="kpi-grid">
    <div class="card kpi-card glow-ku">
      <div class="kpi-lbl">
        <span>Total Index Net Worth</span>
        <button class="btn btn-ku" style="padding:3px 9px;font-size:0.65rem;" id="deployCashBtn" onclick="deployLeftoverCash()">💸 Deploy Cash</button>
      </div>
      <div class="kpi-val c-ku" id="netWorthVal">$100.00</div>
      <div class="kpi-sub">
        Basket: <strong id="basketVal" style="color:#fff;">$0.00</strong> • Cash: <strong class="c-gold" id="cashVal">$100.00</strong> • Coins: <strong id="coinCnt" style="color:#fff;">0</strong>
      </div>
    </div>
    <div class="card kpi-card glow-gold">
      <div class="kpi-lbl">Active New Profit</div>
      <div class="kpi-val c-green" id="allPnlVal">+$0.00</div>
      <div class="kpi-sub" id="allPnlPct">+0.00% (Resets to $0.00 on Harvest/Compound)</div>
    </div>
    <div class="card kpi-card glow-cyan">
      <div class="kpi-lbl">Cycle Growth</div>
      <div class="kpi-val c-cyan" id="dailyVal">+$0.00</div>
      <div class="kpi-sub" id="dailyPct">+0.00% Since Last Reset</div>
    </div>
    <div class="card kpi-card glow-ku">
      <div class="kpi-lbl">🔒 Vault & Real Fees Paid</div>
      <div class="kpi-val c-green" id="vaultVal">$0.00</div>
      <div class="kpi-sub">Fees: <strong class="c-red" id="feesVal">$0.0000</strong> • Blacklisted: <strong id="blCnt" style="color:#fff;">0</strong> <a href="#" onclick="clearBlacklist();return false;" style="color:var(--cyan);font-size:0.68rem;">(Clear)</a></div>
    </div>
  </div>

  <!-- TRUST WALLET CHART & SURGICAL HARVEST / ONE-CLICK COMPOUNDING DECK -->
  <div class="split">
    <div class="card">
      <div class="tw-header">
        <div>
          <div style="font-size:0.68rem;font-weight:800;color:var(--muted);text-transform:uppercase;letter-spacing:0.6px;">Index Net Worth (Touch / Drag Chart to Inspect)</div>
          <div class="tw-price" id="twPrice">$100.00</div>
          <div class="tw-delta c-green" id="twDelta">+$0.00 (+0.00%) • LIVE</div>
        </div>
        <div class="tw-ath-bar">
          <div>ATH: <strong class="c-green" id="athVal">$100.00</strong></div>
          <div>ATL: <strong class="c-red" id="atlVal">$100.00</strong></div>
        </div>
      </div>

      <div class="chart-wrap" id="chartWrap">
        <canvas id="twCanvas"></canvas>
      </div>

      <div class="tf-bar">
        <button class="tf-btn" onclick="setTF('1H', this)">1H</button>
        <button class="tf-btn" onclick="setTF('4H', this)">4H</button>
        <button class="tf-btn" onclick="setTF('1D', this)">1D</button>
        <button class="tf-btn" onclick="setTF('1W', this)">1W</button>
        <button class="tf-btn active" onclick="setTF('ALL', this)">ALL</button>
      </div>

      <div class="movers-grid">
        <div class="mover-box">
          <div class="sec-head" style="margin-bottom:8px;font-size:0.7rem;color:var(--green);">🚀 Top 5 Index Gainers</div>
          <div id="topGainers"><div style="color:var(--muted);font-size:0.75rem;">--</div></div>
        </div>
        <div class="mover-box">
          <div class="sec-head" style="margin-bottom:8px;font-size:0.7rem;color:var(--red);">🔻 Top 5 Dip Targets</div>
          <div id="topLaggards"><div style="color:var(--muted);font-size:0.75rem;">--</div></div>
        </div>
      </div>
    </div>

    <div class="card">
      <!-- 1. SURGICAL HARVEST TO USDT VAULT -->
      <div class="harvest-box">
        <div class="sec-head" style="margin-bottom:6px;color:var(--ku);"><span>💰 Surgical Harvest (Lock Profit to USDT Vault)</span></div>
        <div style="font-size:0.70rem;color:var(--muted);margin-bottom:8px;">Trims Top Winners for USDT & resets active profit cleanly to $0.00.</div>
        <div class="chip-row">
          <span class="chip" onclick="setHarvestPct(5)">5%</span>
          <span class="chip" onclick="setHarvestPct(10)">10%</span>
          <span class="chip" onclick="setHarvestPct(25)">25%</span>
          <span class="chip" style="border-color:var(--gold);color:var(--gold);" onclick="harvestProfitOnly()">✨ Profit Only</span>
        </div>
        <div style="display:grid;grid-template-columns:1fr auto;gap:8px;margin-bottom:8px;">
          <input type="number" id="harvPctInput" value="10" min="1" max="90" step="1" oninput="updatePreviews()" placeholder="Sell %" />
          <button class="btn btn-ku" onclick="runHarvest()" id="harvBtn">🔒 Trim & Lock USDT</button>
        </div>
        <div class="preview-strip" style="margin-bottom:0;">
          <span>Lock to Vault: <strong class="c-green" id="prevLock">$0.00</strong></span>
          <span>New Profit Avail: <strong class="c-gold" id="prevAvailProf">$0.00</strong></span>
        </div>
      </div>

      <!-- 2. ONE-CLICK COMPOUND (ALL PROFIT + LEFTOVER CASH, NO PERCENTAGE) -->
      <div class="compound-box">
        <div class="sec-head" style="margin-bottom:6px;color:#c084fc;"><span>🚀 One-Click Compound (All Profit + Leftover Cash)</span></div>
        <div style="font-size:0.70rem;color:var(--muted);margin-bottom:9px;">Automatically skims <strong>all available winner profit</strong> + leftover cash to buy new coins, crops losers (≤ -10%), and resets profit to $0.00.</div>
        <div class="preview-strip">
          <span>Winner Profit: <strong class="c-purple" id="prevCompSkim">$0.00</strong></span>
          <span>Leftover Cash: <strong class="c-gold" id="compCashLbl">$0.00</strong></span>
          <span>Total Buy: <strong class="c-green" id="prevCompTotal">$0.00</strong></span>
        </div>
        <button class="btn btn-purple" style="width:100%;justify-content:center;padding:11px;margin-bottom:8px;" onclick="compoundAll()" id="compBtn">♻️ Compound All Profit & Leftover Cash</button>
        <div style="display:flex;justify-content:space-between;align-items:center;font-size:0.70rem;color:var(--muted);">
          <label style="display:inline-flex;align-items:center;gap:6px;margin:0;cursor:pointer;">
            <input type="checkbox" id="compIncCash" checked style="width:auto;" onchange="updatePreviews()" />
            <span>Include leftover Cash</span>
          </label>
          <span style="font-family:var(--mono);">Compounds: <strong class="c-purple" id="compCnt">0</strong></span>
        </div>
      </div>

      <!-- 3. LAUNCH / ADD CASH -->
      <div class="sec-head"><span>🚀 Deploy Basket (5% Whale Cap + 3% Spread Guard)</span></div>
      <div class="form-grid-2">
        <div><label>Deposit Amount (USDT)</label><input type="number" id="depInput" value="100" step="10" oninput="scheduleCapPreview()" /></div>
        <div><label>Target Coins (Max 600)</label><input type="number" id="cntInput" value="500" min="5" max="600" oninput="scheduleCapPreview()" /></div>
      </div>
      <div class="cap-banner" id="capBanner">Checking real exchange capacity & exact fees...</div>
      <button class="btn btn-gold" style="width:100%;justify-content:center;padding:11px;margin-bottom:14px;" onclick="deployIndex()" id="deployBtn">🏛️ Buy Realistic Index Basket Now</button>

      <!-- 4. RULES & EXCHANGE API KEYS -->
      <div class="sec-head"><span>⚙️ Auto-Trim % & <span id="apiExLbl">KuCoin</span> API Keys</span></div>
      <div style="display:grid;grid-template-columns:1fr auto auto;gap:8px;margin-bottom:10px;">
        <input type="number" id="cfgTrig" value="25" step="5" title="Auto-Rebalance Trigger %" />
        <button class="btn btn-ghost" onclick="saveConfig()">💾 Save %</button>
        <button class="btn btn-ghost" onclick="resetPaper()">🧹 Reset</button>
      </div>
      <div id="apiFieldsWrap" class="form-grid-3">
        <input type="password" id="apiKey" placeholder="KuCoin API Key" autocomplete="off" />
        <input type="password" id="apiSec" placeholder="KuCoin Secret" autocomplete="off" />
        <input type="password" id="apiPass" placeholder="API Passphrase" autocomplete="off" />
      </div>
      <button class="btn btn-ghost" style="width:100%;justify-content:center;" onclick="syncKeys()" id="syncBtn">🔗 Connect KuCoin Spot Keys</button>
    </div>
  </div>

  <!-- PAGINATED HOLDINGS TABLE -->
  <div class="card" style="margin-bottom:18px;">
    <div class="sec-head">
      <span>💎 Live Index Basket Holdings (50 / Page)</span>
      <input type="text" id="searchBox" placeholder="Search coin (e.g. BTC, SOL, SUI)..." style="width:240px;padding:6px 10px;font-size:0.75rem;" oninput="currentPage=1; renderHoldings();" />
    </div>
    <div style="max-height:380px;overflow-y:auto;">
      <table>
        <thead>
          <tr><th>#</th><th>Token</th><th>Fee</th><th>Bid Price</th><th>24h %</th><th>Cost</th><th>Bid Value</th><th>Net PnL</th><th>Trims</th></tr>
        </thead>
        <tbody id="holdingsBody"></tbody>
      </table>
    </div>
    <div class="pager">
      <button class="btn btn-ghost" style="padding:6px 12px;" id="prevBtn" onclick="changePage(-1)">◀ Prev</button>
      <span id="pageInfo" style="font-family:var(--mono);">Page 1 of 1 (0 coins)</span>
      <button class="btn btn-ghost" style="padding:6px 12px;" id="nextBtn" onclick="changePage(1)">Next ▶</button>
    </div>
  </div>

  <!-- LEDGER & TELEMETRY -->
  <div class="split">
    <div class="card">
      <div class="sec-head"><span>♻️ Harvest, Compound & Auto-Trim Ledger</span></div>
      <div style="max-height:185px;overflow-y:auto;">
        <table>
          <thead><tr><th>Time</th><th>Event</th><th>Amount</th><th>Result</th></tr></thead>
          <tbody id="rebBody"></tbody>
        </table>
      </div>
    </div>
    <div class="card">
      <div class="sec-head"><span>🖥️ IndexVault v3.6 Telemetry</span></div>
      <div class="logs" id="logBox"></div>
    </div>
  </div>

</div>

<script>
  if ('serviceWorker' in navigator) {
    window.addEventListener('load', () => navigator.serviceWorker.register('/sw.js').catch(() => {}));
  }
  let deferredPrompt = null;
  window.addEventListener('beforeinstallprompt', (e) => { e.preventDefault(); deferredPrompt = e; });
  async function installApp() {
    if (deferredPrompt) { deferredPrompt.prompt(); deferredPrompt = null; }
    else alert("Tap your browser menu (⋮) and choose 'Add to Home screen' or 'Install app'.");
  }

  function fmtPx(v) {
    v = Number(v || 0);
    if (v === 0) return '$0.0000';
    if (v < 0.0001) return '$' + v.toFixed(8);
    if (v < 0.01) return '$' + v.toFixed(6);
    if (v < 1) return '$' + v.toFixed(4);
    return '$' + v.toFixed(2);
  }

  function showLocalNotice(msg, isErr) {
    const notice = document.getElementById('noticeBanner');
    notice.className = 'notice-banner ' + (isErr ? 'err' : 'ok');
    document.getElementById('noticeText').innerText = (isErr ? '⚠️ ' : '') + msg;
    window.scrollTo({ top: 0, behavior: 'smooth' });
  }

  function drawRoundedRect(ctx, x, y, w, h, r) {
    ctx.beginPath();
    ctx.moveTo(x + r, y); ctx.lineTo(x + w - r, y);
    ctx.quadraticCurveTo(x + w, y, x + w, y + r); ctx.lineTo(x + w, y + h - r);
    ctx.quadraticCurveTo(x + w, y + h, x + w - r, y + h); ctx.lineTo(x + r, y + h);
    ctx.quadraticCurveTo(x, y + h, x, y + h - r); ctx.lineTo(x, y + r);
    ctx.quadraticCurveTo(x, y, x + r, y); ctx.closePath(); ctx.fill();
  }

  let fullHist = [];
  let activeTF = 'ALL';
  let hoverIdx = -1;
  let chartBaseline = 100.0;

  function setTF(tf, btn) {
    activeTF = tf;
    document.querySelectorAll('.tf-btn').forEach(b => b.classList.remove('active'));
    if (btn) btn.classList.add('active');
    hoverIdx = -1;
    drawTWChart();
  }

  function getFilteredHist() {
    if (!fullHist || fullHist.length === 0) return [];
    if (activeTF === 'ALL') return fullHist;
    const nowSec = Date.now() / 1000;
    const winMap = { '1H': 3600, '4H': 14400, '1D': 86400, '1W': 604800 };
    const filtered = fullHist.filter(p => Number(p.ts || 0) >= nowSec - (winMap[activeTF] || 86400));
    return filtered.length >= 2 ? filtered : fullHist.slice(-2);
  }

  function drawTWChart() {
    const canvas = document.getElementById('twCanvas');
    const wrap = document.getElementById('chartWrap');
    if (!canvas || !wrap) return;

    const dpr = window.devicePixelRatio || 1;
    const rect = wrap.getBoundingClientRect();
    const W = Math.max(280, rect.width - 12);
    const H = Math.max(180, rect.height - 18);
    canvas.width = W * dpr;
    canvas.height = H * dpr;
    const ctx = canvas.getContext('2d');
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, W, H);

    const pts = getFilteredHist();
    if (pts.length === 0) {
      ctx.fillStyle = '#8b95a9';
      ctx.font = '12px Inter, sans-serif';
      ctx.textAlign = 'center';
      ctx.fillText('Deploy your basket to start the live Trust-style equity curve.', W / 2, H / 2);
      return;
    }

    const padL = 8, padR = 62, padT = 16, padB = 26;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;
    const vals = pts.map(p => Number(p.equity));
    const minVal = Math.min(...vals), maxVal = Math.max(...vals);
    const range = Math.max(0.04, maxVal - minVal);
    const yMin = minVal - range * 0.12, yMax = maxVal + range * 0.12;
    const ySpan = Math.max(0.01, yMax - yMin);
    const isUp = vals[vals.length - 1] >= vals[0];
    const lineCol = isUp ? '#00f5a0' : '#ff3b6b';

    const toX = (i) => padL + (pts.length === 1 ? plotW : (i / (pts.length - 1)) * plotW);
    const toY = (v) => padT + plotH - ((v - yMin) / ySpan) * plotH;

    ctx.strokeStyle = 'rgba(255,255,255,0.06)'; ctx.lineWidth = 1;
    ctx.fillStyle = '#64748b'; ctx.font = '10px JetBrains Mono, monospace'; ctx.textAlign = 'left';
    for (let g = 0; g <= 3; g++) {
      const gy = padT + (g / 3) * plotH;
      const gv = yMax - (g / 3) * ySpan;
      ctx.beginPath(); ctx.moveTo(padL, gy); ctx.lineTo(padL + plotW, gy); ctx.stroke();
      ctx.fillText('$' + gv.toFixed(2), padL + plotW + 6, gy + 3);
    }

    ctx.textAlign = 'center';
    [0, Math.floor((pts.length - 1) / 2), pts.length - 1].forEach(idx => {
      if (pts[idx]) ctx.fillText((pts[idx].time || '').slice(0, 5), Math.max(24, Math.min(padL + plotW - 20, toX(idx))), H - 6);
    });

    const grad = ctx.createLinearGradient(0, padT, 0, padT + plotH);
    grad.addColorStop(0, isUp ? 'rgba(0, 245, 160, 0.22)' : 'rgba(255, 59, 107, 0.22)');
    grad.addColorStop(1, 'rgba(0, 0, 0, 0)');
    ctx.beginPath();
    pts.forEach((p, i) => { const x = toX(i), y = toY(Number(p.equity)); if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y); });
    ctx.lineTo(toX(pts.length - 1), padT + plotH); ctx.lineTo(toX(0), padT + plotH); ctx.closePath();
    ctx.fillStyle = grad; ctx.fill();

    ctx.beginPath();
    pts.forEach((p, i) => { const x = toX(i), y = toY(Number(p.equity)); if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y); });
    ctx.strokeStyle = lineCol; ctx.lineWidth = 2.2; ctx.lineJoin = 'round'; ctx.stroke();

    const activeIdx = (hoverIdx >= 0 && hoverIdx < pts.length) ? hoverIdx : (pts.length - 1);
    const pt = pts[activeIdx];
    const cx = toX(activeIdx), cy = toY(Number(pt.equity));

    if (hoverIdx >= 0 && hoverIdx < pts.length) {
      ctx.save(); ctx.setLineDash([4, 4]); ctx.strokeStyle = 'rgba(255,255,255,0.45)'; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(cx, padT); ctx.lineTo(cx, padT + plotH); ctx.stroke();
      ctx.beginPath(); ctx.moveTo(padL, cy); ctx.lineTo(padL + plotW, cy); ctx.stroke();
      ctx.restore();

      ctx.fillStyle = '#f8fafc'; drawRoundedRect(ctx, padL + plotW + 2, cy - 9, 56, 18, 4);
      ctx.fillStyle = '#04060a'; ctx.font = 'bold 10px JetBrains Mono, monospace'; ctx.textAlign = 'center';
      ctx.fillText('$' + Number(pt.equity).toFixed(2), padL + plotW + 30, cy + 3);

      const tsLbl = `${pt.date ? pt.date.slice(0, 6) + ' ' : ''}${pt.time || ''}`;
      const pillW = 92, pxPos = Math.max(padL, Math.min(padL + plotW - pillW, cx - pillW / 2));
      ctx.fillStyle = '#f8fafc'; drawRoundedRect(ctx, pxPos, padT + plotH + 4, pillW, 18, 4);
      ctx.fillStyle = '#04060a'; ctx.fillText(tsLbl, pxPos + pillW / 2, padT + plotH + 16);
    }

    ctx.beginPath(); ctx.arc(cx, cy, 4.5, 0, Math.PI * 2);
    ctx.fillStyle = '#ffffff'; ctx.fill(); ctx.strokeStyle = lineCol; ctx.lineWidth = 2.5; ctx.stroke();

    const dispVal = Number(pt.equity);
    const diff = dispVal - chartBaseline;
    const diffPct = (diff / Math.max(0.01, chartBaseline)) * 100;
    document.getElementById('twPrice').innerText = '$' + dispVal.toFixed(2);
    const dEl = document.getElementById('twDelta');
    const timeTag = (hoverIdx >= 0) ? `${pt.date || ''} ${pt.time || ''}` : 'LIVE';
    dEl.innerText = `${diff >= 0 ? '+$' : '-$'}${Math.abs(diff).toFixed(2)} (${diffPct >= 0 ? '+' : ''}${diffPct.toFixed(2)}%) • ${timeTag}`;
    dEl.className = 'tw-delta ' + (diff >= 0 ? 'c-green' : 'c-red');
  }

  function handleChartPointer(clientX) {
    const wrap = document.getElementById('chartWrap');
    const pts = getFilteredHist();
    if (!wrap || pts.length < 2) return;
    const rect = wrap.getBoundingClientRect();
    const plotW = Math.max(10, rect.width - 12 - 8 - 62);
    hoverIdx = Math.round(Math.max(0, Math.min(1, (clientX - rect.left - 14) / plotW)) * (pts.length - 1));
    drawTWChart();
  }

  window.addEventListener('DOMContentLoaded', () => {
    const wrap = document.getElementById('chartWrap');
    wrap.addEventListener('mousemove', e => handleChartPointer(e.clientX));
    wrap.addEventListener('mouseleave', () => { hoverIdx = -1; drawTWChart(); });
    wrap.addEventListener('touchstart', e => { if (e.touches[0]) handleChartPointer(e.touches[0].clientX); }, { passive: true });
    wrap.addEventListener('touchmove', e => { if (e.touches[0]) handleChartPointer(e.touches[0].clientX); }, { passive: true });
    wrap.addEventListener('touchend', () => { hoverIdx = -1; drawTWChart(); });
    window.addEventListener('resize', drawTWChart);
  });

  let currentExch = 'KUCOIN';
  let currentBasketVal = 0;
  let currentAvailProfit = 0;
  let currentTrimmableProfit = 0;
  let currentCashVal = 0;
  let capTimer = null;

  function scheduleCapPreview() { clearTimeout(capTimer); capTimer = setTimeout(fetchCapPreview, 350); }

  async function fetchCapPreview() {
    const amt = Number(document.getElementById('depInput').value || 100);
    const cnt = Number(document.getElementById('cntInput').value || 500);
    try {
      const r = await fetch('/api/preview_capacity', {
        method: 'POST', headers: {'Content-Type':'application/json'},
        body: JSON.stringify({ amount_usdt: amt, coin_count: cnt })
      });
      const d = await r.json();
      if (d.ok) {
        const capNote = d.buyable_coins >= d.eligible_catalog ? ' (100% of eligible market)' : '';
        document.getElementById('capBanner').innerHTML =
          `📊 <strong>${d.exchange} Live-Parity Check:</strong> $${amt.toFixed(2)} buys <strong>${d.buyable_coins} / ${d.eligible_catalog} eligible coins</strong>${capNote} (~$${d.avg_per_coin.toFixed(2)}/coin) • Est. Fee: <strong>$${d.est_fees_usdt.toFixed(4)}</strong>`;
      }
    } catch (e) {}
  }

  async function dismissNotice() {
    await fetch('/api/clear_job_notice', { method: 'POST' });
    document.getElementById('noticeBanner').className = 'notice-banner';
  }

  async function deployLeftoverCash() {
    const r = await fetch('/api/deploy_leftover_cash', { method: 'POST' });
    const d = await r.json();
    if (!d.ok) showLocalNotice(d.error || 'No leftover cash to deploy', true);
    await refresh();
  }

  async function clearBlacklist() {
    await fetch('/api/clear_blacklist', { method: 'POST' });
    await refresh();
    fetchCapPreview();
  }

  async function switchExchange(ex) {
    if (ex === currentExch) return;
    if (latestHoldings.length > 0 && !confirm(`Switch to ${ex}? This resets your Paper basket to $100 on ${ex}.`)) return;
    await fetch('/api/switch_exchange', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ exchange: ex }) });
    currentPage = 1;
    await refresh();
    fetchCapPreview();
  }

  function setHarvestPct(p) { document.getElementById('harvPctInput').value = p; updatePreviews(); }

  function updatePreviews() {
    const hp = Math.max(0, Math.min(90, Number(document.getElementById('harvPctInput').value || 0)));
    document.getElementById('prevLock').innerText = '$' + (currentBasketVal * (hp / 100)).toFixed(2);
    document.getElementById('prevAvailProf').innerText = '$' + Math.max(0, currentAvailProfit).toFixed(2);

    const incCash = document.getElementById('compIncCash').checked;
    const totBuy = currentTrimmableProfit + (incCash ? currentCashVal : 0);
    document.getElementById('prevCompSkim').innerText = '$' + currentTrimmableProfit.toFixed(2);
    document.getElementById('prevCompTotal').innerText = '$' + totBuy.toFixed(2);
  }

  async function runHarvest() {
    const pct = Number(document.getElementById('harvPctInput').value || 10);
    const r = await fetch('/api/harvest_and_rebuy', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ sell_pct: pct, profit_only: false }) });
    const d = await r.json();
    if (!d.ok) showLocalNotice(d.error || 'Could not start harvest', true);
    await refresh();
  }

  async function harvestProfitOnly() {
    if (currentAvailProfit < 0.15) {
      showLocalNotice(`No new profit available to harvest yet ($${Math.max(0, currentAvailProfit).toFixed(2)}). Wait for your basket to grow.`, true);
      return;
    }
    const r = await fetch('/api/harvest_and_rebuy', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ profit_only: true }) });
    const d = await r.json();
    if (!d.ok) showLocalNotice(d.error || 'Could not start harvest', true);
    await refresh();
  }

  async function compoundAll() {
    const incCash = document.getElementById('compIncCash').checked;
    const minReq = currentExch === 'GATEIO' ? 10.10 : 0.15;
    const estTotal = currentTrimmableProfit + (incCash ? currentCashVal : 0);
    if (estTotal < minReq) {
      showLocalNotice(`Nothing to compound! Winner profit is $${currentTrimmableProfit.toFixed(2)} & Cash is $${currentCashVal.toFixed(2)} (needs ≥ $${minReq.toFixed(2)} on ${currentExch}).`, true);
      return;
    }
    const r = await fetch('/api/compound_basket', {
      method: 'POST', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({ include_cash: incCash })
    });
    const d = await r.json();
    if (!d.ok) showLocalNotice(d.error || 'Could not start compounding', true);
    await refresh();
  }

  async function deployIndex() {
    const amt = document.getElementById('depInput').value || 100;
    const cnt = document.getElementById('cntInput').value || 500;
    const r = await fetch('/api/deploy_index', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ amount_usdt: amt, coin_count: cnt }) });
    const d = await r.json();
    if (!d.ok) showLocalNotice(d.error || 'Failed to start deployment', true);
    await refresh();
  }

  async function toggleMode() {
    const r = await fetch('/api/toggle_mode', { method: 'POST' });
    const d = await r.json();
    if (!d.ok) showLocalNotice(d.error, true);
    await refresh();
  }
  async function toggleRebalance() { await fetch('/api/toggle_rebalance', { method: 'POST' }); await refresh(); }
  async function sweepNow() { await fetch('/api/sweep', { method: 'POST' }); await refresh(); }
  async function saveConfig() {
    await fetch('/api/update_config', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ rebalance_trigger_pct: document.getElementById('cfgTrig').value }) });
    await refresh();
  }
  async function resetPaper() {
    const amt = document.getElementById('depInput').value || 100;
    await fetch('/api/reset_paper', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ amount_usdt: amt }) });
    currentPage = 1;
    await refresh();
  }
  async function syncKeys() {
    const btn = document.getElementById('syncBtn');
    btn.innerText = 'Connecting...';
    const r = await fetch('/api/sync_keys', {
      method: 'POST', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({
        api_key: document.getElementById('apiKey').value,
        api_secret: document.getElementById('apiSec').value,
        api_passphrase: document.getElementById('apiPass') ? document.getElementById('apiPass').value : ''
      })
    });
    const d = await r.json();
    if (d.ok) {
      document.getElementById('apiKey').value = '';
      document.getElementById('apiSec').value = '';
      if (document.getElementById('apiPass')) document.getElementById('apiPass').value = '';
      btn.innerText = '✅ Connected';
    } else {
      showLocalNotice(d.error || 'Check API credentials', true);
      btn.innerText = '❌ Retry';
    }
    await refresh();
    setTimeout(() => { btn.innerText = `🔗 Connect ${currentExch === 'KUCOIN' ? 'KuCoin' : 'Gate.io'} Spot Keys`; }, 2500);
  }

  let latestHoldings = [];
  let currentPage = 1;
  const PAGE_SIZE = 50;
  function changePage(delta) { currentPage += delta; renderHoldings(); }

  function renderHoldings() {
    const q = (document.getElementById('searchBox').value || '').trim().toUpperCase();
    const list = q ? latestHoldings.filter(h => h.pair.includes(q)) : latestHoldings;
    const totalPages = Math.max(1, Math.ceil(list.length / PAGE_SIZE));
    if (currentPage > totalPages) currentPage = totalPages;
    if (currentPage < 1) currentPage = 1;

    const pageItems = list.slice((currentPage - 1) * PAGE_SIZE, currentPage * PAGE_SIZE);
    document.getElementById('pageInfo').innerText = `Page ${currentPage} of ${totalPages} (${list.length} coins)`;
    document.getElementById('prevBtn').disabled = currentPage <= 1;
    document.getElementById('nextBtn').disabled = currentPage >= totalPages;

    const body = document.getElementById('holdingsBody');
    if (pageItems.length === 0) {
      body.innerHTML = `<tr><td colspan="9" style="text-align:center;color:var(--muted);padding:24px;">No coins in basket yet.</td></tr>`;
      return;
    }
    body.innerHTML = pageItems.map(h => `
      <tr>
        <td style="color:var(--muted);">#${h.rank || '-'}</td>
        <td><strong>${h.pair}</strong></td>
        <td><span class="fee-pill">${h.fee_label || '0.1%'}</span></td>
        <td>${fmtPx(h.last_price)}</td>
        <td class="${h.change_24h >= 0 ? 'c-green' : 'c-red'}">${h.change_24h >= 0 ? '+' : ''}${Number(h.change_24h).toFixed(2)}%</td>
        <td>$${Number(h.cost_usdt).toFixed(3)}</td>
        <td><strong>$${Number(h.value_usdt).toFixed(3)}</strong></td>
        <td class="${h.pnl_usdt >= 0 ? 'c-green' : 'c-red'}"><strong>${h.pnl_usdt >= 0 ? '+' : ''}$${Number(h.pnl_usdt).toFixed(3)} (${h.pnl_pct >= 0 ? '+' : ''}${h.pnl_pct}%)</strong></td>
        <td class="c-gold">${h.rebalances || 0}</td>
      </tr>
    `).join('');
  }

  let cfgLoaded = false;
  let lastRenderedExch = '';
  async function refresh() {
    try {
      const r = await fetch('/api/state');
      const s = await r.json();

      currentExch = s.exchange || 'KUCOIN';
      if (lastRenderedExch !== currentExch) {
        lastRenderedExch = currentExch;
        const isKu = currentExch === 'KUCOIN';
        document.getElementById('exKuBtn').className = 'exch-btn ' + (isKu ? 'active-ku' : '');
        document.getElementById('exGateBtn').className = 'exch-btn ' + (!isKu ? 'active-gate' : '');
        document.getElementById('apiExLbl').innerText = isKu ? 'KuCoin' : 'Gate.io';
        document.getElementById('syncBtn').innerText = isKu ? '🔗 Connect KuCoin Spot Keys' : '🔗 Connect Gate.io Spot Keys';
        const wrap = document.getElementById('apiFieldsWrap');
        wrap.className = isKu ? 'form-grid-3' : 'form-grid-2';
        wrap.innerHTML = isKu
          ? `<input type="password" id="apiKey" placeholder="KuCoin API Key" autocomplete="off" /><input type="password" id="apiSec" placeholder="KuCoin Secret" autocomplete="off" /><input type="password" id="apiPass" placeholder="API Passphrase" autocomplete="off" />`
          : `<input type="password" id="apiKey" placeholder="Gate.io API Key" autocomplete="off" /><input type="password" id="apiSec" placeholder="Gate.io Secret" autocomplete="off" />`;
        fetchCapPreview();
      }

      if (!cfgLoaded) {
        document.getElementById('cfgTrig').value = s.rebalance_trigger_pct || 25;
        document.getElementById('cntInput').value = s.target_coin_count || 500;
        cfgLoaded = true;
      }

      const job = s.job || {};
      const banner = document.getElementById('jobBanner');
      const notice = document.getElementById('noticeBanner');
      if (job.running) {
        banner.classList.add('active');
        const tot = Math.max(1, Number(job.total || 1));
        const done = Number(job.done || 0);
        const pct = Math.min(100, Math.round((done / tot) * 100));
        document.getElementById('jobTitle').innerText = '⏳ ' + (job.title || 'Processing...');
        document.getElementById('jobPct').innerText = `${done} / ${tot} (${pct}%)`;
        document.getElementById('jobFill').style.width = pct + '%';
        document.getElementById('deployBtn').disabled = true;
        document.getElementById('harvBtn').disabled = true;
        document.getElementById('compBtn').disabled = true;
      } else {
        banner.classList.remove('active');
        document.getElementById('deployBtn').disabled = false;
        document.getElementById('harvBtn').disabled = false;
        document.getElementById('compBtn').disabled = false;
        if (job.error) {
          notice.className = 'notice-banner err';
          document.getElementById('noticeText').innerText = '⚠️ ' + job.error;
        } else if (job.last_msg) {
          notice.className = 'notice-banner ok';
          document.getElementById('noticeText').innerText = job.last_msg;
        }
      }

      document.getElementById('statusLine').innerText = s.api_status_msg;
      const isLive = s.mode === 'LIVE';
      const modeBtn = document.getElementById('modeBtn');
      modeBtn.innerText = isLive ? 'Mode: LIVE SPOT' : 'Mode: PAPER';
      modeBtn.className = isLive ? 'btn btn-ku' : 'btn btn-gold';
      document.getElementById('rebBtn').innerText = s.auto_rebalance ? '♻️ Auto-Rebalance: ON' : '⏸️ Pure Buy & Hold';

      latestHoldings = Object.values(s.holdings || {}).sort((a, b) => (a.rank || 999) - (b.rank || 999));
      const holdVal = latestHoldings.reduce((acc, h) => acc + Number(h.value_usdt || 0), 0);
      const cashVal = isLive ? Number(s.live_spot_usdt || 0) : Number(s.paper_cash_usdt || 0);
      const poolVal = Number(s.compound_pool_usdt || 0);
      const vaultVal = Number(s.harvested_usdt_vault || 0);
      const activeEquity = holdVal + cashVal + poolVal;
      const netWorth = activeEquity + vaultVal;
      const dep = Math.max(0.01, Number(s.total_deposited_usdt || 100));
      const activePrin = Math.max(0.01, Number(s.active_principal_usdt || dep));

      currentBasketVal = holdVal;
      currentCashVal = cashVal;
      currentAvailProfit = activeEquity - activePrin;
      currentTrimmableProfit = latestHoldings.reduce((acc, h) => {
        const prof = Number(h.value_usdt || 0) - Number(h.cost_usdt || 0);
        const minU = Number(h.real_min_usdt || 0.12);
        return (Number(h.pnl_pct || 0) > 0.5 && prof >= minU) ? acc + prof : acc;
      }, 0);
      chartBaseline = Math.max(0.01, Number(s.chart_baseline_usdt || dep));
      updatePreviews();

      const activePct = (currentAvailProfit / activePrin) * 100;
      const dailyOpen = Math.max(0.01, Number(s.daily_open_equity || netWorth));
      const dailyDiff = netWorth - dailyOpen;
      const dailyPct = (dailyDiff / dailyOpen) * 100;

      document.getElementById('netWorthVal').innerText = '$' + netWorth.toFixed(2);
      document.getElementById('basketVal').innerText = '$' + holdVal.toFixed(2);
      document.getElementById('cashVal').innerText = '$' + cashVal.toFixed(2);
      document.getElementById('compCashLbl').innerText = '$' + cashVal.toFixed(2);
      document.getElementById('coinCnt').innerText = latestHoldings.length;
      document.getElementById('deployCashBtn').style.display = cashVal >= 0.50 ? 'inline-flex' : 'none';

      const allEl = document.getElementById('allPnlVal');
      allEl.innerText = (currentAvailProfit >= 0 ? '+$' : '-$') + Math.abs(currentAvailProfit).toFixed(2);
      allEl.className = 'kpi-val ' + (currentAvailProfit >= 0 ? 'c-green' : 'c-red');
      document.getElementById('allPnlPct').innerText = `${activePct >= 0 ? '+' : ''}${activePct.toFixed(2)}% New Profit (Dep: $${dep.toFixed(0)})`;

      const dEl = document.getElementById('dailyVal');
      dEl.innerText = (dailyDiff >= 0 ? '+$' : '-$') + Math.abs(dailyDiff).toFixed(2);
      dEl.className = 'kpi-val ' + (dailyDiff >= 0 ? 'c-green' : 'c-red');
      document.getElementById('dailyPct').innerText = `${dailyPct >= 0 ? '+' : ''}${dailyPct.toFixed(2)}% Since Last Reset`;

      document.getElementById('vaultVal').innerText = '$' + vaultVal.toFixed(2);
      document.getElementById('feesVal').innerText = '$' + Number(s.stats.total_fees_paid_usdt || 0).toFixed(4);
      document.getElementById('blCnt').innerText = (s.blacklisted_pairs || []).length;
      document.getElementById('compCnt').innerText = s.stats.total_compounds || 0;

      document.getElementById('athVal').innerText = '$' + Number(s.all_time_high || netWorth).toFixed(2);
      document.getElementById('atlVal').innerText = '$' + Number(s.all_time_low || netWorth).toFixed(2);

      fullHist = s.equity_history || [];
      drawTWChart();
      renderHoldings();

      if (latestHoldings.length > 0) {
        const byPnl = [...latestHoldings].sort((a, b) => b.pnl_pct - a.pnl_pct);
        document.getElementById('topGainers').innerHTML = byPnl.slice(0, 5).map(h => `
          <div class="mover-row"><span>${h.base}</span><strong class="${h.pnl_pct >= 0 ? 'c-green' : 'c-red'}">${h.pnl_pct >= 0 ? '+' : ''}${h.pnl_pct}%</strong></div>
        `).join('');
        document.getElementById('topLaggards').innerHTML = byPnl.slice(-5).reverse().map(h => `
          <div class="mover-row"><span>${h.base}</span><strong class="${h.pnl_pct >= 0 ? 'c-green' : 'c-red'}">${h.pnl_pct >= 0 ? '+' : ''}${h.pnl_pct}%</strong></div>
        `).join('');
      }

      const rb = document.getElementById('rebBody');
      rb.innerHTML = (s.rebalance_ledger && s.rebalance_ledger.length > 0)
        ? s.rebalance_ledger.map(r => `<tr><td>${r.time}</td><td><strong>${r.winner}</strong></td><td class="c-gold">${r.trimmed}</td><td class="c-green">${r.action}</td></tr>`).join('')
        : `<tr><td colspan="4" style="text-align:center;color:var(--muted);padding:18px;">No harvests, compounds, or trims yet.</td></tr>`;

      document.getElementById('logBox').innerHTML = (s.logs || []).join('<br/>');
    } catch (e) {}
  }

  setInterval(refresh, 2500);
  refresh();
</script>
</body>
</html>
"""


@app.route("/")
def index():
    return render_template_string(HTML_UI)


if __name__ == "__main__":
    ensure_worker_alive()
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
