"""
Kalshi BTC 15-minute recorder, paper-trading bot and live dashboard.

Run:   python kalshi_dashboard.py      then open http://localhost:8787

What it does
- Every 5 s: reads BTC spot from Coinbase, Kraken and Bitstamp, and the open
  Kalshi KXBTC15M window (target, YES/NO bid/ask, time left).
- Logs ticks to data/ticks.csv and windows to data/windows.json.
- PAPER BOT: runs every strategy in STRATEGIES side by side on fake money,
  buying at the real ask and paying Kalshi's real taker fee, then settles each
  trade on the real result. Ledger: data/paper_trades.json.
- LIVE (off by default): places real orders for ONE strategy, with hard limits.
  Needs a Kalshi API key and the `cryptography` package (pip install cryptography).

Settings: edit the CONFIG block or set environment variables of the same name.
"""
import base64, csv, json, math, os, threading, time, uuid, webbrowser
from datetime import datetime, timezone, timedelta
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.request import Request, urlopen
from urllib.error import HTTPError

# ============================ CONFIG ============================
def env(name, default):
    v = os.environ.get(name)
    if v is None:
        return default
    return type(default)(v) if not isinstance(default, bool) else v.lower() in ("1", "true", "yes")

HOST            = env("HOST", "127.0.0.1")   # "0.0.0.0" = reachable from other devices (server / phone)
PORT            = env("PORT", 8787)
DASH_PASSWORD   = env("DASH_PASSWORD", "")   # set this whenever HOST is not 127.0.0.1
POLL_SECONDS    = env("POLL_SECONDS", 5)
PAPER_CONTRACTS = env("PAPER_CONTRACTS", 10)  # contracts per paper trade

LIVE            = env("LIVE", False)          # real money. Leave False until paper results justify it.
LIVE_STRATEGY   = env("LIVE_STRATEGY", "late_leader")
LIVE_CONTRACTS  = env("LIVE_CONTRACTS", 1)    # contracts per live trade
LIVE_MAX_TRADES_PER_DAY = env("LIVE_MAX_TRADES_PER_DAY", 20)
LIVE_MAX_DAILY_LOSS     = env("LIVE_MAX_DAILY_LOSS", 20.0)   # dollars; bot stops for the day past this
KALSHI_KEY_ID   = env("KALSHI_KEY_ID", "")
KALSHI_KEY_FILE = env("KALSHI_KEY_FILE", "kalshi_private_key.pem")
# ================================================================

SERIES = "KXBTC15M"
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")
os.makedirs(DATA, exist_ok=True)
WIN_FILE, TICK_FILE = os.path.join(DATA, "windows.json"), os.path.join(DATA, "ticks.csv")
PAPER_FILE, LIVE_FILE = os.path.join(DATA, "paper_trades.json"), os.path.join(DATA, "live_trades.json")

lock = threading.Lock()
state = {"price": None, "feeds": {}, "market": None, "ticks": [], "error": None, "live_status": "off"}
windows, paper, live_trades = {}, [], []


def fee_dollars(contracts, cents):
    """Kalshi taker fee: round up to the next cent of 0.07 * C * P * (1 - P)."""
    p = cents / 100
    return math.ceil(round(0.07 * contracts * p * (1 - p) * 100, 6)) / 100


# ============================ STRATEGIES ============================
# Each returns ("yes"|"no", price_cents) to buy, or None. Called every tick until it
# trades once in a window.  ctx: secs_left, dist (BTC vs target, %), yes_ask, no_ask, prev (last result)
def s_previous(c):
    """Bet the same side as the last window's result, only at 50¢ or less, in the first 2 min."""
    if c["secs_left"] < 780 or not c["prev"]:
        return None
    side = c["prev"]
    ask = c["yes_ask"] if side == "yes" else c["no_ask"]
    return (side, ask) if ask and ask <= 50 else None

def s_momentum(c):
    """About 1-3 min in: if BTC is already 0.03%+ away from target, buy that side at 70¢ or less."""
    if not 720 <= c["secs_left"] <= 840 or c["dist"] is None or abs(c["dist"]) < 0.03:
        return None
    side = "yes" if c["dist"] > 0 else "no"
    ask = c["yes_ask"] if side == "yes" else c["no_ask"]
    return (side, ask) if ask and ask <= 70 else None

def s_late_leader(c):
    """2-4 min left, BTC 0.10%+ from target: buy the leader if it costs 60-88¢."""
    if not 120 <= c["secs_left"] <= 240 or c["dist"] is None or abs(c["dist"]) < 0.10:
        return None
    side = "yes" if c["dist"] > 0 else "no"
    ask = c["yes_ask"] if side == "yes" else c["no_ask"]
    return (side, ask) if ask and 60 <= ask <= 88 else None

STRATEGIES = {"previous": s_previous, "momentum": s_momentum, "late_leader": s_late_leader}


# ============================ HTTP helpers ============================
def get_json(url, timeout=4):
    req = Request(url, headers={"User-Agent": "kalshi-15m-recorder/2.0", "Accept": "application/json"})
    with urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def coinbase():
    return float(get_json("https://api.exchange.coinbase.com/products/BTC-USD/ticker")["price"])
def kraken():
    d = get_json("https://api.kraken.com/0/public/Ticker?pair=XBTUSD")["result"]
    return float(next(iter(d.values()))["c"][0])
def bitstamp():
    return float(get_json("https://www.bitstamp.net/api/v2/ticker/btcusd/")["last"])
FEEDS = {"coinbase": coinbase, "kraken": kraken, "bitstamp": bitstamp}

def read_spot():
    out = {}
    def run(n, f):
        try:
            out[n] = f()
        except Exception:
            pass
    ts_ = [threading.Thread(target=run, args=(n, f)) for n, f in FEEDS.items()]
    [t.start() for t in ts_]
    [t.join(6) for t in ts_]
    return out

def cents(m, key):
    v = m.get(key)
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return round(float(m.get(key + "_dollars")) * 100, 1)
    except (TypeError, ValueError):
        return None

def ts(s):
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None

def target_of(m):
    for k in ("floor_strike", "cap_strike"):
        try:
            if m.get(k) is not None:
                return float(m[k])
        except (TypeError, ValueError):
            pass
    return None

def open_market():
    d = get_json(f"{KALSHI}/markets?series_ticker={SERIES}&status=open&limit=20")
    now = time.time()
    live = [m for m in d.get("markets", []) if (ts(m.get("close_time", "")) or 0) > now]
    live.sort(key=lambda m: ts(m["close_time"]))
    return live[0] if live else None


# ============================ live trading (Kalshi signed API) ============================
_key = None
def signed(method, path, body=None):
    """Kalshi API auth: RSA-PSS SHA256 signature of timestamp + METHOD + path."""
    global _key
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding
    if _key is None:
        kf = KALSHI_KEY_FILE if os.path.isabs(KALSHI_KEY_FILE) else os.path.join(HERE, KALSHI_KEY_FILE)
        with open(kf, "rb") as f:
            _key = serialization.load_pem_private_key(f.read(), password=None)
    t = str(int(time.time() * 1000))
    full = "/trade-api/v2" + path
    sig = _key.sign((t + method + full.split("?")[0]).encode(),
                    padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())
    req = Request(KALSHI + path, method=method, data=json.dumps(body).encode() if body else None,
                  headers={"KALSHI-ACCESS-KEY": KALSHI_KEY_ID, "KALSHI-ACCESS-TIMESTAMP": t,
                           "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
                           "Content-Type": "application/json", "Accept": "application/json"})
    try:
        with urlopen(req, timeout=8) as r:
            return json.loads(r.read().decode() or "{}")
    except HTTPError as e:
        raise RuntimeError(f"Kalshi {e.code}: {e.read().decode()[:300]}")

live_day = {"date": None, "start_balance": None, "trades": 0, "stopped": False}

def live_balance():
    return signed("GET", "/portfolio/balance").get("balance", 0) / 100

def live_can_trade():
    today = datetime.now(timezone.utc).date().isoformat()
    if live_day["date"] != today:
        live_day.update(date=today, start_balance=live_balance(), trades=0, stopped=False)
    if live_day["stopped"]:
        return False
    if live_day["trades"] >= LIVE_MAX_TRADES_PER_DAY:
        state["live_status"] = "daily trade cap reached"
        return False
    lost = live_day["start_balance"] - live_balance()
    if lost >= LIVE_MAX_DAILY_LOSS:
        live_day["stopped"] = True
        state["live_status"] = f"STOPPED: down ${lost:.2f} today"
        return False
    return True

def live_order(ticker, side, price):
    if not live_can_trade():
        return None
    body = {"ticker": ticker, "action": "buy", "side": side, "count": LIVE_CONTRACTS, "type": "limit",
            "client_order_id": str(uuid.uuid4()), "time_in_force": "immediate_or_cancel",
            ("yes_price" if side == "yes" else "no_price"): int(round(price))}
    resp = signed("POST", "/portfolio/orders", body)
    live_day["trades"] += 1
    state["live_status"] = f"on · {live_day['trades']} orders today"
    return resp


# ============================ persistence ============================
def load_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default

def save_all():
    with open(WIN_FILE, "w") as f:
        json.dump(sorted(windows.values(), key=lambda w: w["close"] or 0), f)
    with open(PAPER_FILE, "w") as f:
        json.dump(paper, f)
    with open(LIVE_FILE, "w") as f:
        json.dump(live_trades, f)

def merge_settled():
    try:
        ms = get_json(f"{KALSHI}/markets?series_ticker={SERIES}&status=settled&limit=200", timeout=8).get("markets", [])
    except Exception as e:
        state["error"] = f"settled fetch: {e}"
        return
    with lock:
        for m in ms:
            t, res = m.get("ticker"), (m.get("result") or "").lower()
            if not t or res not in ("yes", "no"):
                continue
            w = windows.setdefault(t, {"ticker": t, "open": ts(m.get("open_time", "")), "close": ts(m.get("close_time", "")),
                                       "target": target_of(m), "yes_open": None, "live": False})
            w["result"] = res
            try:
                w["final"] = float(m.get("expiration_value"))
            except (TypeError, ValueError):
                w.setdefault("final", None)
        for tr in paper + live_trades:          # settle open trades
            if tr.get("result") is None:
                w = windows.get(tr["ticker"])
                if w and w.get("result"):
                    win = w["result"] == tr["side"]
                    tr["result"] = "win" if win else "loss"
                    tr["pnl"] = round((tr["contracts"] if win else 0) - tr["cost"] - tr["fee"], 2)
        save_all()


# ============================ main loop ============================
def recorder():
    global windows, paper, live_trades
    windows = {w["ticker"]: w for w in load_json(WIN_FILE, [])}
    paper, live_trades = load_json(PAPER_FILE, []), load_json(LIVE_FILE, [])
    if LIVE:
        try:
            state["live_status"] = f"on · balance ${live_balance():.2f}"
        except Exception as e:
            state["live_status"] = f"LIVE ERROR: {e}"
    merge_settled()
    last_settle = time.time()
    new_file = not os.path.exists(TICK_FILE)
    tf = open(TICK_FILE, "a", newline="")
    tw = csv.writer(tf)
    if new_file:
        tw.writerow(["time_utc", "btc_avg", "feeds", "ticker", "target", "yes_bid", "yes_ask", "no_ask", "secs_left"])
    while True:
        t0 = time.time()
        feeds = read_spot()
        price = sum(feeds.values()) / len(feeds) if feeds else None
        m = None
        try:
            m = open_market()
            state["error"] = None
        except Exception as e:
            state["error"] = f"Kalshi fetch: {e}"
        with lock:
            state["price"], state["feeds"] = price, feeds
            if m:
                tk, close = m["ticker"], ts(m["close_time"])
                mk = {"ticker": tk, "close": close, "open": ts(m.get("open_time", "")), "target": target_of(m),
                      "yes_bid": cents(m, "yes_bid"), "yes_ask": cents(m, "yes_ask"),
                      "no_bid": cents(m, "no_bid"), "no_ask": cents(m, "no_ask")}
                if mk["no_ask"] is None and mk["yes_bid"] is not None:
                    mk["no_ask"] = round(100 - mk["yes_bid"], 1)
                if not state["market"] or state["market"]["ticker"] != tk:
                    state["ticks"] = []
                state["market"] = mk
                w = windows.setdefault(tk, {"ticker": tk, "open": mk["open"], "close": close, "target": mk["target"],
                                            "yes_open": None, "result": None, "final": None, "live": True})
                w["live"] = True
                if w.get("yes_open") is None and mk["yes_ask"] is not None:
                    w["yes_open"] = mk["yes_ask"]
                w["target"] = w.get("target") or mk["target"]
                secs_left = (close - t0) if close else None
                if price:
                    state["ticks"].append([t0, price, mk["yes_ask"]])
                    state["ticks"] = state["ticks"][-400:]
                tw.writerow([datetime.now(timezone.utc).isoformat(timespec="seconds"), round(price, 2) if price else "",
                             len(feeds), tk, mk["target"], mk["yes_bid"], mk["yes_ask"], mk["no_ask"], round(secs_left or 0)])
                tf.flush()
                # ---- strategies ----
                if price and mk["target"] and secs_left and secs_left > 15:
                    done_ws = sorted((x for x in windows.values() if x.get("result") and x["close"] and x["close"] < close),
                                     key=lambda x: x["close"])
                    ctx = {"secs_left": secs_left, "dist": (price - mk["target"]) / mk["target"] * 100,
                           "yes_ask": mk["yes_ask"], "no_ask": mk["no_ask"],
                           "prev": done_ws[-1]["result"] if done_ws and close - done_ws[-1]["close"] <= 1800 else None}
                    taken = {(p["strategy"], p["ticker"]) for p in paper}
                    for name, fn in STRATEGIES.items():
                        if (name, tk) in taken:
                            continue
                        sig = fn(ctx)
                        if not sig or sig[1] is None or not 1 <= sig[1] <= 99:
                            continue
                        side, px = sig
                        paper.append({"strategy": name, "ticker": tk, "time": t0, "side": side, "price": px,
                                      "contracts": PAPER_CONTRACTS, "cost": round(PAPER_CONTRACTS * px / 100, 2),
                                      "fee": fee_dollars(PAPER_CONTRACTS, px), "btc": round(price, 2),
                                      "dist": round(ctx["dist"], 4), "result": None, "pnl": None})
                        if LIVE and name == LIVE_STRATEGY:
                            try:
                                resp = live_order(tk, side, px)
                                if resp is not None:
                                    o = resp.get("order", {})
                                    filled = o.get("fill_count", LIVE_CONTRACTS - o.get("remaining_count", 0))
                                    if filled:
                                        live_trades.append({"strategy": name, "ticker": tk, "time": t0, "side": side,
                                                            "price": px, "contracts": filled, "cost": round(filled * px / 100, 2),
                                                            "fee": fee_dollars(filled, px), "result": None, "pnl": None,
                                                            "order_id": o.get("order_id")})
                            except Exception as e:
                                state["live_status"] = f"LIVE ERROR: {e}"
                    save_all()
        if time.time() - last_settle > 30:
            merge_settled()
            last_settle = time.time()
        time.sleep(max(0.5, POLL_SECONDS - (time.time() - t0)))


def ledger_stats(trades):
    out = {}
    for name in list(STRATEGIES) if trades is paper else sorted({t["strategy"] for t in trades}):
        ts_ = [t for t in trades if t["strategy"] == name]
        done = [t for t in ts_ if t["result"]]
        wins = sum(t["result"] == "win" for t in done)
        pnl = sum(t["pnl"] for t in done)
        contracts = sum(t["contracts"] for t in done)
        fees = sum(t["fee"] for t in done)
        out[name] = {"trades": len(ts_), "open": len(ts_) - len(done), "wins": wins, "losses": len(done) - wins,
                     "pnl": round(pnl, 2), "fees": round(fees, 2),
                     "per_contract": round(pnl / contracts * 100, 2) if contracts else None,
                     "avg_price": round(sum(t["price"] for t in done) / len(done), 1) if done else None}
    return out


def snapshot():
    with lock:
        ws = sorted(windows.values(), key=lambda w: w["close"] or 0)
        done = [w for w in ws if w.get("result") in ("yes", "no")]
        livew = [w for w in done if w.get("live")]
        rep = sum(1 for a, b in zip(done, done[1:]) if a["result"] == b["result"])
        fav_n = fav_w = 0
        for w in livew:
            if w.get("yes_open") is not None:
                fav_n += 1
                fav_w += (w["result"] == "yes") == (w["yes_open"] >= 50)
        days = (livew[-1]["close"] - livew[0]["open"]) / 86400 if livew and livew[0].get("open") else 0
        return {
            "now": time.time(), "price": state["price"], "feeds": state["feeds"], "market": state["market"],
            "ticks": state["ticks"], "error": state["error"],
            "stats": {"recorded": len(done), "live_recorded": len(livew), "ups": sum(w["result"] == "yes" for w in done),
                      "repeat": rep / (len(done) - 1) if len(done) > 1 else None, "fav_n": fav_n, "fav_w": fav_w, "days": days},
            "windows": [{k: w.get(k) for k in ("ticker", "open", "close", "target", "final", "result", "yes_open", "live")} for w in ws[-700:]],
            "paper": {"stats": ledger_stats(paper), "recent": paper[-12:][::-1], "contracts": PAPER_CONTRACTS},
            "live": {"on": LIVE, "strategy": LIVE_STRATEGY, "status": state["live_status"],
                     "stats": ledger_stats(live_trades), "recent": live_trades[-8:][::-1]},
        }


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def authed(self):
        if not DASH_PASSWORD:
            return True
        h = self.headers.get("Authorization", "")
        try:
            return h.startswith("Basic ") and base64.b64decode(h[6:]).decode().split(":", 1)[1] == DASH_PASSWORD
        except Exception:
            return False

    def do_GET(self):
        if not self.authed():
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="dashboard"')
            self.end_headers()
            return
        if self.path.startswith("/api/state"):
            body, ctype = json.dumps(snapshot()).encode(), "application/json"
        else:
            body, ctype = PAGE.encode(), "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


PAGE = r"""<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>BTC 15M Recorder</title>
<style>
:root{--bg:#07090d;--panel:#0d1117;--line:#1c2430;--ink:#d7e2ee;--mute:#6f7f93;--up:#22c55e;--dn:#ef4444;--acc:#5eead4;--warn:#facc15}
*{box-sizing:border-box;min-width:0}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 ui-monospace,Consolas,monospace}
header{display:flex;flex-wrap:wrap;gap:10px;padding:12px 16px;border-bottom:1px solid var(--line)}
.k{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:8px 12px;flex:1 1 150px}
.k small{display:block;color:var(--mute);font-size:11px}.k b{font-size:22px;white-space:nowrap}
.live{color:var(--up);font-size:12px}.live.off{color:var(--dn)}
main{display:grid;grid-template-columns:minmax(0,2fr) minmax(0,1fr);gap:12px;padding:12px 16px}
@media(max-width:900px){main{grid-template-columns:minmax(0,1fr)}}
.p{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:12px;margin-bottom:12px}
h3{margin:0 0 8px;font-size:12px;color:var(--acc);font-weight:600;letter-spacing:.04em}
canvas{width:100%;display:block}
.stats{display:grid;grid-template-columns:1fr 1fr;gap:8px}.stats div{background:#0a0e14;border-radius:6px;padding:8px}
.stats b{font-size:20px;display:block}.stats small{color:var(--mute);font-size:11px}
.bar{height:8px;background:#1c2430;border-radius:4px;overflow:hidden;margin-top:6px}.bar i{display:block;height:100%;background:var(--acc)}
.grid{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:4px}
.c{border-radius:5px;padding:4px 2px;text-align:center;font-size:12px;font-weight:700;color:#fff}
.c small{display:block;font-weight:400;font-size:10px;opacity:.85}.y{background:#166534;border:1px solid #22c55e}.n{background:#7f1d1d;border:1px solid #ef4444}
.tw{overflow-x:auto}table{width:100%;border-collapse:collapse;font-size:12px}td{padding:3px 4px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}td:first-child{text-align:left}
.up{color:var(--up)}.dn{color:var(--dn)}.mute{color:var(--mute)}.err{color:var(--warn);padding:0 16px}
.tag{font-size:11px;padding:2px 6px;border-radius:4px;background:#1c2430;color:var(--warn)}.tag.on{background:#7f1d1d;color:#fff}
</style></head><body>
<header>
<div class="k"><small>BTC (avg of feeds)</small><b id="px">–</b> <span id="fd" class="mute"></span></div>
<div class="k"><small>Target · price to beat</small><b id="tg">–</b> <span id="df"></span></div>
<div class="k"><small>Window closes in</small><b id="cd">–</b> <span id="tk" class="mute"></span></div>
<div class="k"><small>YES ask / NO ask</small><b id="ya">–</b></div>
<div class="k"><small>Eastern time</small><b id="et">–</b> <span id="lv" class="live">● recorder live</span></div>
</header>
<div class="err" id="er"></div>
<main>
<div>
<div class="p"><h3>THIS WINDOW · BTC vs TARGET</h3><canvas id="ch" height="260"></canvas></div>
<div class="p"><h3>PAPER BOT · <span id="pc"></span> CONTRACTS PER TRADE · REAL ASK + REAL FEES</h3><div class="tw"><table id="pt"></table></div>
<div class="mute" style="font-size:11px;margin-top:6px">¢/contract is profit per contract after fees. A strategy needs hundreds of trades with a positive number before it means anything.</div>
<h3 style="margin-top:12px">LATEST PAPER TRADES</h3><div class="tw"><table id="pr"></table></div></div>
<div class="p"><h3>LIVE TRADING <span class="tag" id="lt">OFF</span></h3><div id="ls" class="mute"></div><div class="tw"><table id="lr"></table></div></div>
<div class="p"><h3>ALL RECORDED WINDOWS · around the ring = time of day · outward = day</h3><canvas id="ring" height="420"></canvas>
<div class="mute" style="font-size:11px"><span class="up">●</span> up &nbsp; <span class="dn">●</span> down</div></div>
</div>
<div>
<div class="p"><h3>SCOREBOARD</h3><div class="stats" id="st"></div>
<div style="margin-top:10px" class="mute" id="prog"></div><div class="bar"><i id="pb" style="width:0"></i></div></div>
<div class="p"><h3>RESULTS · LATEST 36 · YES AT OPEN</h3><div class="grid" id="gr"></div></div>
<div class="p"><h3>SETTLEMENT LOG</h3><table id="lg"></table></div>
</div>
</main>
<script>
{
const $=id=>document.getElementById(id);
const usd=v=>v==null?'–':'$'+v.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
const sgn=v=>v==null?'–':(v>=0?'+':'-')+'$'+Math.abs(v).toFixed(2);
const cls=v=>v==null?'':v>=0?'up':'dn';
const hm=t=>new Date(t*1000).toLocaleTimeString('en-US',{timeZone:'America/New_York',hour:'2-digit',minute:'2-digit',hour12:false});
let S=null;
function fit(c){const r=devicePixelRatio||1,w=c.clientWidth,h=c.height/(c._r||1);c._r=r;c.width=w*r;c.height=h*r;const x=c.getContext('2d');x.setTransform(r,0,0,r,0,0);return[x,w,h]}
function chart(){const c=$('ch');const[x,W,H]=fit(c);x.clearRect(0,0,W,H);if(!S||!S.ticks.length)return;
 const m=S.market,tk=S.ticks,tg=m&&m.target;const ps=tk.map(t=>t[1]).concat(tg?[tg]:[]);let lo=Math.min(...ps),hi=Math.max(...ps);const pad=(hi-lo)*.15||20;lo-=pad;hi+=pad;
 const t0=m&&m.close?m.close-900:tk[0][0],t1=m&&m.close?m.close:tk[tk.length-1][0];
 const X=t=>50+(W-60)*(t-t0)/((t1-t0)||1),Y=v=>10+(H-30)*(1-(v-lo)/(hi-lo));
 x.strokeStyle='#1c2430';x.fillStyle='#6f7f93';x.font='11px ui-monospace';
 for(let i=0;i<=4;i++){const v=lo+(hi-lo)*i/4;x.beginPath();x.moveTo(50,Y(v));x.lineTo(W-10,Y(v));x.stroke();x.fillText(Math.round(v),2,Y(v)+4)}
 if(tg){x.setLineDash([5,4]);x.strokeStyle='#facc15';x.beginPath();x.moveTo(50,Y(tg));x.lineTo(W-10,Y(tg));x.stroke();x.setLineDash([]);x.fillStyle='#facc15';x.fillText('target',W-58,Y(tg)-4)}
 const last=tk[tk.length-1][1],up=tg?last>=tg:true;x.strokeStyle=up?'#22c55e':'#ef4444';x.lineWidth=2;x.beginPath();
 tk.forEach((t,i)=>{i?x.lineTo(X(t[0]),Y(t[1])):x.moveTo(X(t[0]),Y(t[1]))});x.stroke();x.lineWidth=1;
 const g=x.createLinearGradient(0,10,0,H);g.addColorStop(0,up?'rgba(34,197,94,.25)':'rgba(239,68,68,.25)');g.addColorStop(1,'rgba(0,0,0,0)');
 x.lineTo(X(tk[tk.length-1][0]),H-20);x.lineTo(X(tk[0][0]),H-20);x.fillStyle=g;x.fill()}
function ring(){const c=$('ring');const[x,W,H]=fit(c);x.clearRect(0,0,W,H);if(!S)return;
 const ws=S.windows.filter(w=>w.result&&w.close);if(!ws.length)return;const cx=W/2,cy=H/2,R=Math.min(W,H)/2-22,r0=R*.28;
 const d0=Math.floor(ws[0].close/86400),nd=Math.max(1,Math.floor(ws[ws.length-1].close/86400)-d0+1);
 x.strokeStyle='#1c2430';x.fillStyle='#6f7f93';x.font='11px ui-monospace';x.textAlign='center';
 for(let h=0;h<24;h+=3){const a=h/24*2*Math.PI-Math.PI/2;x.beginPath();x.moveTo(cx+r0*.8*Math.cos(a),cy+r0*.8*Math.sin(a));x.lineTo(cx+R*Math.cos(a),cy+R*Math.sin(a));x.stroke();x.fillText(String(h).padStart(2,'0'),cx+(R+12)*Math.cos(a),cy+(R+12)*Math.sin(a)+4)}
 for(const w of ws){const et=new Date(w.close*1000-900000);const mins=(+et.toLocaleString('en-US',{timeZone:'America/New_York',hour:'numeric',hour12:false})%24)*60+et.getUTCMinutes();
  const a=mins/1440*2*Math.PI-Math.PI/2,day=Math.floor(w.close/86400)-d0,r=r0+(R-r0)*(nd>1?day/(nd-1):.5);
  x.fillStyle=w.result==='yes'?'#22c55e':'#ef4444';x.globalAlpha=w.live?1:.55;x.beginPath();x.arc(cx+r*Math.cos(a),cy+r*Math.sin(a),2.6,0,7);x.fill()}
 x.globalAlpha=1;const u=ws.filter(w=>w.result==='yes').length;x.fillStyle='#d7e2ee';x.font='bold 22px ui-monospace';x.fillText((u/ws.length*100).toFixed(1)+'%',cx,cy+2);
 x.font='11px ui-monospace';x.fillStyle='#6f7f93';x.fillText('closed up',cx,cy+18)}
function stratTable(st){return '<tr class="mute"><td>strategy</td><td>trades</td><td>W–L</td><td>win %</td><td>avg price</td><td>fees</td><td>net P&amp;L</td><td>¢/contract</td></tr>'+
 Object.entries(st).map(([n,s])=>{const d=s.wins+s.losses;return `<tr><td>${n}</td><td>${s.trades}${s.open?` <span class="mute">(${s.open} open)</span>`:''}</td><td>${s.wins}–${s.losses}</td><td>${d?(s.wins/d*100).toFixed(1)+'%':'–'}</td><td>${s.avg_price!=null?s.avg_price+'¢':'–'}</td><td>${usd(s.fees)}</td><td class="${cls(d?s.pnl:null)}">${d?sgn(s.pnl):'–'}</td><td class="${cls(s.per_contract)}">${s.per_contract!=null?(s.per_contract>=0?'+':'')+s.per_contract+'¢':'–'}</td></tr>`}).join('')}
function tradeRows(tr,withStrat){return '<tr class="mute"><td>time</td>'+(withStrat?'<td>strategy</td>':'')+'<td>side</td><td>price</td><td>qty</td><td>result</td><td>P&amp;L</td></tr>'+
 tr.map(t=>`<tr><td>${hm(t.time)}</td>${withStrat?`<td>${t.strategy}</td>`:''}<td class="${t.side==='yes'?'up':'dn'}">${t.side==='yes'?'UP':'DOWN'}</td><td>${t.price}¢</td><td>${t.contracts}</td><td>${t.result||'<span class="mute">open</span>'}</td><td class="${cls(t.pnl)}">${t.pnl==null?'':sgn(t.pnl)}</td></tr>`).join('')}
function render(){if(!S)return;const m=S.market,st=S.stats;
 $('px').textContent=usd(S.price);$('fd').textContent=`(${Object.keys(S.feeds).length}/3 feeds)`;
 $('tg').textContent=usd(m&&m.target);
 if(m&&m.target&&S.price){const d=S.price-m.target;$('df').textContent=(d>=0?'▲ +':'▼ ')+d.toFixed(2);$('df').className=d>=0?'up':'dn'}
 $('tk').textContent=m?m.ticker:'';$('ya').textContent=m?`${m.yes_ask??'–'}¢ / ${m.no_ask??'–'}¢`:'–';
 $('er').textContent=S.error||'';$('lv').className='live'+(S.error?' off':'');
 const n=st.recorded,pct=n?st.ups/n*100:0,se=n?Math.sqrt(.25/n)*200:0;
 const box=[[n,'windows recorded'],[n?pct.toFixed(1)+'%':'–','closed up'],[st.repeat!=null?(st.repeat*100).toFixed(1)+'%':'–','next repeats last'],
  [st.fav_n?(st.fav_w/st.fav_n*100).toFixed(1)+'%':'–',`favorite at open won (${st.fav_n})`],[n?'±'+se.toFixed(1)+'%':'–','coin-flip noise band'],[st.live_recorded,'seen live (with prices)']];
 $('st').innerHTML=box.map(b=>`<div><b>${b[0]}</b><small>${b[1]}</small></div>`).join('');
 const dd=Math.min(7,st.days);$('prog').textContent=`Recording progress: day ${dd.toFixed(1)} of 7`;$('pb').style.width=(dd/7*100)+'%';
 const done=S.windows.filter(w=>w.result).slice(-36).reverse();
 $('gr').innerHTML=done.map(w=>`<div class="c ${w.result==='yes'?'y':'n'}">${hm(w.close-900)}<small>${w.yes_open!=null?Math.round(w.yes_open)+'¢':'—'}</small></div>`).join('');
 $('lg').innerHTML='<tr class="mute"><td>close</td><td>target</td><td>final</td><td>Δ</td><td></td></tr>'+S.windows.filter(w=>w.result).slice(-14).reverse().map(w=>{const d=w.final!=null&&w.target!=null?w.final-w.target:null;
  return `<tr><td>${hm(w.close)}</td><td>${usd(w.target)}</td><td>${usd(w.final)}</td><td class="${d==null?'':d>=0?'up':'dn'}">${d==null?'':(d>=0?'+':'')+d.toFixed(0)}</td><td class="${w.result==='yes'?'up':'dn'}">${w.result==='yes'?'UP':'DOWN'}</td></tr>`}).join('');
 $('pc').textContent=S.paper.contracts;$('pt').innerHTML=stratTable(S.paper.stats);$('pr').innerHTML=tradeRows(S.paper.recent,true);
 const L=S.live;$('lt').textContent=L.on?'ON · REAL MONEY':'OFF';$('lt').className='tag'+(L.on?' on':'');
 $('ls').textContent=L.on?`Strategy: ${L.strategy} · ${L.status}`:'Off. Paper results only. Turn on with LIVE=1 after a strategy shows a profit over hundreds of paper trades.';
 $('lr').innerHTML=L.on?stratTable(L.stats)+tradeRows(L.recent,false):'';
 chart();ring()}
function clock(){$('et').textContent=new Date().toLocaleTimeString('en-US',{timeZone:'America/New_York',hour12:false});
 if(S&&S.market&&S.market.close){const s=Math.max(0,Math.round(S.market.close-Date.now()/1000));$('cd').textContent=String(Math.floor(s/60)).padStart(2,'0')+':'+String(s%60).padStart(2,'0')}}
async function poll(){try{const r=await fetch('/api/state',{cache:'no-store'});S=await r.json();render()}catch(e){$('lv').className='live off';$('er').textContent='Recorder not reachable. Is the script still running?'}}
poll();setInterval(poll,3000);setInterval(clock,1000);addEventListener('resize',()=>{chart();ring()});
}
</script></body></html>"""


if __name__ == "__main__":
    if HOST != "127.0.0.1" and not DASH_PASSWORD:
        print("WARNING: dashboard is reachable from other devices without a password. Set DASH_PASSWORD.")
    if LIVE and not KALSHI_KEY_ID:
        raise SystemExit("LIVE=1 needs KALSHI_KEY_ID and a private key file (KALSHI_KEY_FILE).")
    threading.Thread(target=recorder, daemon=True).start()
    print(f"Recording {SERIES}  |  paper bot: {', '.join(STRATEGIES)}  |  live: {'ON (' + LIVE_STRATEGY + ')' if LIVE else 'off'}")
    print(f"Dashboard: http://localhost:{PORT}   (Ctrl+C to stop)   Data: {DATA}")
    if HOST == "127.0.0.1":
        try:
            webbrowser.open(f"http://localhost:{PORT}")
        except Exception:
            pass
    ThreadingHTTPServer((HOST, PORT), H).serve_forever()
