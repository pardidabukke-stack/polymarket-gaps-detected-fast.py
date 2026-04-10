"""
fast_score_feed.py v3 - Fase 1 OBSERVE MODE ($0 cost)
Polymarket Sports/Esports Bot oleh Zha

STRATEGI: PM Sports WS (Sportradar) = trigger, CLOB WS = price tracking
Ukur gap: SKOR BERUBAH -> HARGA BERGERAK = berapa detik?
Live dashboard: http://localhost:1234

JANGAN TRADE. INI OBSERVE ONLY.
"""

import asyncio
import aiohttp
import aiohttp.web
import websockets
import json
import csv
import sys
import time
import logging
from datetime import datetime, timezone
from collections import deque
from pathlib import Path

# ============================================================
# CONFIG
# ============================================================

TELEGRAM_BOT_TOKEN = "8691615549:AAGcKTzPOVHky1u2iYQNuOejhlxOR3ygF04"
TELEGRAM_CHAT_ID = "6368434729"

PM_SPORTS_WS = "wss://sports-api.polymarket.com/ws"
PM_CLOB_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
HEARTBEAT_TIMEOUT = 15

GAMMA_SPORTS_URL = "https://gamma-api.polymarket.com/sports"
MARKET_REFRESH_INTERVAL = 300

ESPN_LEAGUES = {
    "nba": "basketball/nba", "nhl": "hockey/nhl",
    "mlb": "baseball/mlb", "nfl": "football/nfl",
    "epl": "soccer/eng.1", "laliga": "soccer/esp.1",
}
ESPN_BASE = "https://site.api.espn.com/apis/site/v2/sports"
ESPN_POLL_INTERVAL = 30

OPENDOTA_LIVE_URL = "https://api.opendota.com/api/live"
OPENDOTA_POLL_INTERVAL = 15

MIN_GAP_ALERT = 3
WARMUP_SECONDS = 45
DASHBOARD_PORT = 1234
SUMMARY_INTERVAL = 1800

DATA_DIR = Path("data")
DATA_DIR.mkdir(exist_ok=True)
LOG_FILE = DATA_DIR / "v3_feed.log"
PRICE_GAP_CSV = DATA_DIR / "price_gaps.csv"
SCORE_GAP_CSV = DATA_DIR / "score_gaps.csv"

SKIP_STATUSES = {"final", "finished", "ended", "postponed", "canceled",
                 "cancelled", "suspended", "not_started", "ft"}

# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("v3")

# ============================================================
# TEAM MAP
# ============================================================

TEAM_MAP = {
    "gs": "golden-state", "gsw": "golden-state",
    "ny": "new-york-knicks", "nyk": "new-york-knicks",
    "sa": "san-antonio", "sas": "san-antonio",
    "wsh": "washington", "was": "washington",
    "mon": "montreal", "mtl": "montreal",
    "tb": "tampa-bay", "tbl": "tampa-bay",
    "nj": "new-jersey", "njd": "new-jersey",
    "cb": "columbus", "cbj": "columbus",
}

def canon(t):
    if not t: return ""
    return TEAM_MAP.get(t.lower().strip(), t.lower().strip())

def gkey(league, home, away):
    return f"{league}:{canon(home)}:{canon(away)}"

# ============================================================
# DATA STORE
# ============================================================

class Store:
    def __init__(self):
        self.start_time = time.time()
        self.pm_scores = {}
        self.pm_prices = {}
        self.price_changes = deque(maxlen=10000)
        self.espn_scores = {}
        self.score_price_gaps = deque(maxlen=5000)
        self.score_gaps = deque(maxlen=5000)
        self.active_markets = {}
        self.token_to_game = {}
        self.pending_score_changes = []
        self.recent_logs = deque(maxlen=200)
        self.clob_event_types = {}       # {"type_name": {"count": N, "samples": [...]}}
        self.slug_to_gk = {}              # {"nba-bos-nyk-2026-04-09": "nba:bos:nyk"}
        self.stats = {
            "pm_ws_msgs": 0, "pm_score_changes": 0, "pm_noise_filtered": 0,
            "clob_ws_msgs": 0, "clob_price_changes": 0,
            "espn_polls": 0, "espn_changes": 0,
            "score_price_gaps": 0, "score_gaps": 0,
            "reconnects": 0, "telegram": 0,
            "markets_tracked": 0, "tokens_subscribed": 0,
        }

    def warmed_up(self):
        return (time.time() - self.start_time) > WARMUP_SECONDS

    def add_log(self, msg):
        self.recent_logs.append({"t": datetime.now().strftime("%H:%M:%S"), "msg": msg})

S = Store()

# ============================================================
# TELEGRAM
# ============================================================

async def tg(session, msg):
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        async with session.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": msg, "parse_mode": "HTML"},
                                timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200: S.stats["telegram"] += 1
    except: pass

# ============================================================
# 1. MARKET DISCOVERER
# ============================================================

GAMMA_TAGS = ["nba", "nhl", "mlb", "nfl", "epl", "soccer", "ufc", "mma",
              "la-liga", "serie-a", "bundesliga", "ligue-1", "mls", "ucl"]

async def market_discoverer(session):
    log.info("Market Discoverer dimulai (via /events)")
    while True:
        try:
            total_games = 0
            total_tokens = 0
            for tag in GAMMA_TAGS:
                try:
                    url = (f"https://gamma-api.polymarket.com/events"
                           f"?active=true&closed=false&limit=20&tag_slug={tag}")
                    async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
                        if r.status != 200: continue
                        events = await r.json()
                    if not isinstance(events, list): continue
                    for ev in events:
                        slug = ev.get("slug", "")
                        # Skip non-game events (futures, championship, etc)
                        # Game slugs look like: nba-bos-nyk-2026-04-09
                        if "2026" not in slug and "2025" not in slug: continue
                        markets = ev.get("markets", [])
                        if not markets: continue
                        # Extract league + teams from event slug
                        # e.g. "nba-phi-hou-2026-04-09" -> lg=nba, teams=[phi, hou]
                        parts = slug.split("-")
                        if len(parts) < 4: continue
                        lg = parts[0].lower()
                        # Collect ALL token IDs from all markets in this event
                        tokens = []
                        for mkt in markets:
                            tids = mkt.get("clobTokenIds")
                            if tids:
                                if isinstance(tids, str):
                                    try: tids = json.loads(tids)
                                    except: continue
                                for t in tids:
                                    if t and str(t) not in tokens:
                                        tokens.append(str(t))
                        if not tokens: continue
                        # Use event slug as key
                        S.active_markets[slug] = {
                            "slug": slug, "lg": lg, "tokens": tokens,
                            "title": ev.get("title", ""),
                        }
                        for t in tokens:
                            S.token_to_game[t] = slug
                        total_games += 1
                        total_tokens += len(tokens)
                except Exception as e:
                    log.debug(f"Gamma tag {tag} error: {e}")
                    continue
            S.stats["markets_tracked"] = len(S.active_markets)
            S.stats["tokens_subscribed"] = len(S.token_to_game)
            msg = f"[MARKETS] {total_games} games, {total_tokens} tokens from {len(GAMMA_TAGS)} tags"
            log.info(msg); S.add_log(msg)
        except Exception as e:
            log.error(f"Market discoverer error: {e}")
        await asyncio.sleep(MARKET_REFRESH_INTERVAL)

# ============================================================
# 2. PM SPORTS WS (PRIMARY)
# ============================================================

async def pm_sports_ws(session):
    log.info("PM Sports WS dimulai (PRIMARY)")
    while True:
        try:
            async for ws in websockets.connect(PM_SPORTS_WS, ping_interval=None, ping_timeout=None, close_timeout=5):
                msg_txt = "[PM WS] Connected!"
                log.info(msg_txt); S.add_log(msg_txt)
                await tg(session, "[ON] <b>v3</b> PM Sports WS connected")
                try:
                    while True:
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=HEARTBEAT_TIMEOUT)
                            if msg == "ping":
                                await ws.send("pong"); continue
                            try:
                                process_pm_score(json.loads(msg))
                            except json.JSONDecodeError: pass
                        except asyncio.TimeoutError:
                            warn = "[PM WS] SILENT FREEZE - reconnecting"
                            log.warning(warn); S.add_log(warn)
                            S.stats["reconnects"] += 1
                            await ws.close(); break
                except websockets.ConnectionClosed as e:
                    log.warning(f"[PM WS] Disconnected: {e}")
                except Exception as e:
                    log.error(f"[PM WS] Error: {e}")
        except Exception as e:
            log.error(f"[PM WS] Connect error: {e}")
            await asyncio.sleep(3)


def process_pm_score(data):
    msgs = data if isinstance(data, list) else [data]
    for m in msgs:
        S.stats["pm_ws_msgs"] += 1
        lg = (m.get("leagueAbbreviation") or m.get("league") or "").lower()
        sr = m.get("score", "")
        home = m.get("homeTeam") or m.get("home_team") or ""
        away = m.get("awayTeam") or m.get("away_team") or ""
        status = (m.get("status") or "").lower()
        ended = m.get("ended", False)

        if status in SKIP_STATUSES or ended:
            S.stats["pm_noise_filtered"] += 1; continue
        if not home or not away or not sr or not lg: continue

        sp = (sr.split("|")[0] if "|" in sr else sr).split("-")
        if len(sp) < 2: continue
        try:
            a_sc = int(sp[0].strip()); h_sc = int(sp[1].strip())
        except ValueError: continue

        gk = gkey(lg, home, away)
        now = time.time()
        prev = S.pm_scores.get(gk)
        if prev and prev["hs"] == h_sc and prev["as"] == a_sc: continue

        first = prev is None
        S.pm_scores[gk] = {
            "lg": lg, "h": home, "a": away, "hs": h_sc, "as": a_sc,
            "t": now, "period": m.get("period", ""), "elapsed": m.get("elapsed", ""),
            "status": status, "first": first,
        }
        S.stats["pm_score_changes"] += 1

        # Build reverse mapping: slug -> gk for gap detector
        for slug, info in S.active_markets.items():
            if info["lg"] == lg:
                slug_parts = slug.lower().split("-")
                h_canon = canon(home)
                a_canon = canon(away)
                if any(p in h_canon for p in slug_parts) or any(p in a_canon for p in slug_parts):
                    S.slug_to_gk[slug] = gk

        tag = "BASE" if first else "SCORE"
        txt = f"[PM {tag}] [{lg.upper()}] {home} {h_sc}-{a_sc} {away}"
        log.info(txt); S.add_log(txt)

        if not first and S.warmed_up():
            S.pending_score_changes.append({
                "gk": gk, "t": now, "lg": lg, "h": home, "a": away,
                "hs": h_sc, "as": a_sc, "checked": False,
            })

# ============================================================
# 3. CLOB WS (PRICE TRACKING)
# ============================================================

async def clob_ws_listener(session):
    log.info("CLOB WS dimulai")
    await asyncio.sleep(10)
    while True:
        tokens = list(S.token_to_game.keys())
        if not tokens:
            log.info("[CLOB] No tokens, waiting 30s..."); await asyncio.sleep(30); continue

        # Fix 1: Only subscribe tokens from LIVE games (games with score in pm_scores)
        live_slugs = set(S.slug_to_gk.keys())  # slugs matched to live games
        if live_slugs:
            live_tokens = [t for t, slug in S.token_to_game.items() if slug in live_slugs]
            if live_tokens:
                sub_tokens = live_tokens[:100]
                log.info(f"[CLOB] Filtered to {len(live_tokens)} live tokens (from {len(tokens)} total)")
            else:
                sub_tokens = tokens[:100]
                log.info(f"[CLOB] No live tokens matched, fallback to all {len(sub_tokens)}")
        else:
            sub_tokens = tokens[:100]
            log.info(f"[CLOB] No slug mapping yet, using all {len(sub_tokens)} tokens")
        try:
            async for ws in websockets.connect(PM_CLOB_WS, ping_interval=20, ping_timeout=10, close_timeout=5):
                await ws.send(json.dumps({"assets_ids": sub_tokens, "type": "market"}))
                txt = f"[CLOB] Subscribed {len(sub_tokens)} tokens"
                log.info(txt); S.add_log(txt)
                try:
                    while True:
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=60)
                            try: process_clob(json.loads(msg))
                            except json.JSONDecodeError: pass
                        except asyncio.TimeoutError:
                            log.warning("[CLOB] Timeout 60s - reconnect")
                            S.stats["reconnects"] += 1; await ws.close(); break
                except websockets.ConnectionClosed:
                    log.warning("[CLOB] Disconnected")
                except Exception as e:
                    log.error(f"[CLOB] Error: {e}")
        except Exception as e:
            log.error(f"[CLOB] Connect error: {e}")
            await asyncio.sleep(5)


def _record_price(aid, price, etype, ev_market=None):
    """Helper: record a price change for a token."""
    if not aid or price is None or price <= 0:
        return
    now = time.time()
    prev = S.pm_prices.get(aid)
    if prev and abs(prev["price"] - price) < 0.001:
        return

    slug = S.token_to_game.get(aid, "unknown")
    gk = S.slug_to_gk.get(slug, slug)

    S.pm_prices[aid] = {"price": price, "t": now, "gk": gk, "type": etype}
    S.stats["clob_price_changes"] += 1
    S.price_changes.append({"t": now, "token": aid, "price": price, "gk": gk, "type": etype})

    txt = f"[PRICE] {gk} ${price:.3f} ({etype})"
    log.info(txt); S.add_log(txt)


def process_clob(data):
    evts = data if isinstance(data, list) else [data]
    for ev in evts:
        S.stats["clob_ws_msgs"] += 1

        # --- Debug: track ALL event types ---
        etype = ev.get("event_type") or ev.get("type") or "NO_TYPE"
        if etype not in S.clob_event_types:
            S.clob_event_types[etype] = {"count": 0, "samples": []}
        S.clob_event_types[etype]["count"] += 1
        if len(S.clob_event_types[etype]["samples"]) < 3:
            sample = {k: v for k, v in ev.items() if k != "hash"}
            S.clob_event_types[etype]["samples"].append(sample)
            log.info(f"[CLOB DEBUG] type={etype} | keys={list(ev.keys())} | sample={json.dumps(sample)[:300]}")

        # --- price_change: NESTED array (99.6% of messages) ---
        if etype == "price_change":
            for pc in ev.get("price_changes", []):
                aid = str(pc.get("asset_id", ""))
                try: price = float(pc.get("price", 0))
                except (ValueError, TypeError): continue
                _record_price(aid, price, "price_change")
            continue

        # --- book: top-level last_trade_price + best bid/ask from arrays ---
        if etype == "book":
            aid = str(ev.get("asset_id", ""))
            try: price = float(ev.get("last_trade_price", 0))
            except (ValueError, TypeError): price = 0
            _record_price(aid, price, "book")
            continue

        # --- last_trade_price: top-level price (already works) ---
        if etype == "last_trade_price":
            aid = str(ev.get("asset_id", ""))
            try: price = float(ev.get("price", 0))
            except (ValueError, TypeError): continue
            _record_price(aid, price, "last_trade_price")
            continue

# ============================================================
# 4. SCORE-PRICE GAP DETECTOR
# ============================================================

async def gap_detector(session):
    log.info(f"Gap Detector dimulai (warmup {WARMUP_SECONDS}s)")
    while True:
        await asyncio.sleep(1)
        if not S.warmed_up(): continue
        now = time.time()

        for sc in S.pending_score_changes:
            if sc["checked"]: continue
            age = now - sc["t"]

            if age > 60:
                sc["checked"] = True
                S.score_price_gaps.append({
                    "t": datetime.now().strftime("%H:%M:%S"),
                    "lg": sc["lg"], "h": sc["h"], "a": sc["a"],
                    "score": f"{sc['hs']}-{sc['as']}",
                    "gap": None, "reaction": "NO_REACTION",
                })
                txt = f"[NO REACT] [{sc['lg'].upper()}] {sc['h']} {sc['hs']}-{sc['as']} {sc['a']}"
                log.info(txt); S.add_log(txt)
                continue

            for pc in S.price_changes:
                if pc["t"] <= sc["t"]: continue
                # Fix 2: Match per-game, not per-league
                # pc["gk"] is now resolved to game key via slug_to_gk
                if pc["gk"] == sc["gk"]:
                    gap_sec = round(pc["t"] - sc["t"], 2)
                    sc["checked"] = True
                    S.score_price_gaps.append({
                        "t": datetime.now().strftime("%H:%M:%S"),
                        "lg": sc["lg"], "h": sc["h"], "a": sc["a"],
                        "score": f"{sc['hs']}-{sc['as']}",
                        "gap": gap_sec, "price": pc["price"], "reaction": "MOVED",
                    })
                    S.stats["score_price_gaps"] += 1
                    txt = f"[PRICE GAP] [{sc['lg'].upper()}] {sc['h']} {sc['hs']}-{sc['as']} {sc['a']} | {gap_sec}s"
                    log.info(txt); S.add_log(txt)
                    if gap_sec > MIN_GAP_ALERT:
                        await tg(session, f"[GAP] <b>{gap_sec}s</b>\n[{sc['lg'].upper()}] {sc['h']} {sc['hs']}-{sc['as']} {sc['a']}")
                    break

        S.pending_score_changes = [x for x in S.pending_score_changes if not x["checked"] and (now - x["t"]) < 90]

# ============================================================
# 5. ESPN BACKUP
# ============================================================

async def espn_backup(session):
    log.info(f"ESPN Backup - {len(ESPN_LEAGUES)} liga, {ESPN_POLL_INTERVAL}s")
    while True:
        for lk, path in ESPN_LEAGUES.items():
            try:
                async with session.get(f"{ESPN_BASE}/{path}/scoreboard", timeout=aiohttp.ClientTimeout(total=10)) as r:
                    if r.status != 200: continue
                    data = await r.json()
                for ev in data.get("events", []):
                    comp = (ev.get("competitions") or [{}])[0]
                    st = ev.get("status", {})
                    if st.get("type", {}).get("state") != "in": continue
                    ha = aa = None; hs = as_ = 0
                    for c in comp.get("competitors", []):
                        ab = c.get("team", {}).get("abbreviation", "?")
                        sc = int(c.get("score", "0") or "0")
                        if c.get("homeAway") == "home": ha, hs = ab, sc
                        else: aa, as_ = ab, sc
                    if not ha or not aa: continue
                    gk = gkey(lk, ha, aa)
                    prev = S.espn_scores.get(gk)
                    if prev and prev["hs"] == hs and prev["as"] == as_: continue
                    first = prev is None
                    S.espn_scores[gk] = {"lg": lk, "h": ha, "a": aa, "hs": hs, "as": as_, "t": time.time(), "first": first}
                    S.stats["espn_changes"] += 1
                    if not first:
                        txt = f"[ESPN] [{lk.upper()}] {ha} {hs}-{as_} {aa}"
                        log.info(txt); S.add_log(txt)
            except: pass
        S.stats["espn_polls"] += 1
        await asyncio.sleep(ESPN_POLL_INTERVAL)

# ============================================================
# 6. OPENDOTA
# ============================================================

async def opendota_poller(session):
    log.info("OpenDota PRO only")
    while True:
        try:
            async with session.get(OPENDOTA_LIVE_URL, timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status == 200:
                    for m in await r.json():
                        if m.get("league_id", 0) > 0:
                            rt = (m.get("radiant_team") or {}).get("team_name", "")
                            dt = (m.get("dire_team") or {}).get("team_name", "")
                            if rt and dt:
                                log.debug(f"[DOTA] {rt} {m.get('radiant_score',0)}-{m.get('dire_score',0)} {dt}")
                elif r.status == 429:
                    await asyncio.sleep(30); continue
        except: pass
        await asyncio.sleep(OPENDOTA_POLL_INTERVAL)

# ============================================================
# 7. TELEGRAM REPORTER
# ============================================================

async def telegram_reporter(session):
    log.info(f"Reporter - {SUMMARY_INTERVAL}s interval")
    await tg(session, f"[START] <b>v3</b> Dashboard: http://localhost:{DASHBOARD_PORT}")
    while True:
        await asyncio.sleep(SUMMARY_INTERVAL)
        try:
            s = S.stats; pg = len(S.score_price_gaps)
            valid = [g["gap"] for g in S.score_price_gaps if g.get("gap") is not None]
            avg = sum(valid) / len(valid) if valid else 0
            await tg(session,
                f"[STATS] PM:{s['pm_score_changes']}scores CLOB:{s['clob_price_changes']}prices "
                f"ESPN:{s['espn_changes']}c Markets:{s['markets_tracked']}g "
                f"PRICE_GAPS:{pg}(avg {avg:.1f}s) Reconnects:{s['reconnects']}")
        except: pass

# ============================================================
# 8. DATA LOGGER
# ============================================================

async def data_logger():
    log.info("Data Logger - 60s")
    if not PRICE_GAP_CSV.exists():
        with open(PRICE_GAP_CSV, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["time", "league", "home", "away", "score", "gap_s", "price", "reaction"])
    if not SCORE_GAP_CSV.exists():
        with open(SCORE_GAP_CSV, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["time", "game_key", "gap_s", "direction"])

    last_pg = last_sg = 0
    while True:
        await asyncio.sleep(60)
        try:
            gaps = list(S.score_price_gaps)
            if len(gaps) > last_pg:
                with open(PRICE_GAP_CSV, "a", newline="", encoding="utf-8") as f:
                    w = csv.writer(f)
                    for g in gaps[last_pg:]:
                        w.writerow([g.get("t",""), g.get("lg",""), g.get("h",""), g.get("a",""),
                                    g.get("score",""), g.get("gap",""), g.get("price",""), g.get("reaction","")])
                last_pg = len(gaps)

            sgaps = list(S.score_gaps)
            if len(sgaps) > last_sg:
                with open(SCORE_GAP_CSV, "a", newline="", encoding="utf-8") as f:
                    w = csv.writer(f)
                    for g in sgaps[last_sg:]:
                        w.writerow([datetime.now().strftime("%H:%M:%S"), g.get("gk",""), g.get("gap",""), g.get("dir","")])
                last_sg = len(sgaps)

            with open(DATA_DIR / "state.json", "w", encoding="utf-8") as f:
                json.dump({"stats": S.stats, "price_gaps": len(gaps), "score_gaps": len(sgaps)}, f)
        except: pass

# ============================================================
# 9. LIVE DASHBOARD (localhost:1234)
# ============================================================

DASHBOARD_HTML = """<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>FastScoreFeed v3</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{background:#0a0a0a;color:#e0e0e0;font-family:'Consolas','Courier New',monospace;font-size:13px;padding:10px}
h1{color:#00ff88;font-size:18px;margin-bottom:10px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:10px}
.box{background:#111;border:1px solid #333;border-radius:6px;padding:10px}
.box h2{color:#00aaff;font-size:14px;margin-bottom:8px;border-bottom:1px solid #333;padding-bottom:4px}
.stat{display:flex;justify-content:space-between;padding:2px 0}
.stat .val{color:#00ff88;font-weight:bold}
.gap-row{padding:3px 5px;border-bottom:1px solid #1a1a1a;font-size:12px}
.gap-row.moved{border-left:3px solid #00ff88}
.gap-row.noreact{border-left:3px solid #ff4444}
.log-row{padding:2px 5px;font-size:11px;border-bottom:1px solid #111}
.log-row:nth-child(odd){background:#0d0d0d}
#logs{max-height:300px;overflow-y:auto}
#gaps{max-height:250px;overflow-y:auto}
.uptime{color:#888;font-size:11px}
.warn{color:#ffaa00}
.ok{color:#00ff88}
.bad{color:#ff4444}
</style></head><body>
<h1>FastScoreFeed v3 - OBSERVE MODE</h1>
<div class="uptime" id="uptime"></div>

<div class="grid">
<div class="box"><h2>PM Sports WS (PRIMARY)</h2>
<div class="stat"><span>Messages</span><span class="val" id="pm_msgs">0</span></div>
<div class="stat"><span>Score Changes</span><span class="val" id="pm_scores">0</span></div>
<div class="stat"><span>Noise Filtered</span><span class="val" id="pm_filtered">0</span></div>
<div class="stat"><span>Reconnects</span><span class="val" id="reconnects">0</span></div>
</div>
<div class="box"><h2>CLOB WS (PRICES)</h2>
<div class="stat"><span>Messages</span><span class="val" id="clob_msgs">0</span></div>
<div class="stat"><span>Price Changes</span><span class="val" id="clob_prices">0</span></div>
<div class="stat"><span>Markets Tracked</span><span class="val" id="markets">0</span></div>
<div class="stat"><span>Tokens Subscribed</span><span class="val" id="tokens">0</span></div>
</div>
<div class="box"><h2>ESPN (BACKUP)</h2>
<div class="stat"><span>Polls</span><span class="val" id="espn_polls">0</span></div>
<div class="stat"><span>Score Changes</span><span class="val" id="espn_changes">0</span></div>
</div>
<div class="box"><h2>GAPS DETECTED</h2>
<div class="stat"><span>Price Gaps (score->price)</span><span class="val ok" id="price_gaps">0</span></div>
<div class="stat"><span>Avg Price Gap</span><span class="val ok" id="avg_gap">0s</span></div>
<div class="stat"><span>Score Gaps (ESPN vs PM)</span><span class="val" id="score_gaps">0</span></div>
<div class="stat"><span>Telegram Alerts</span><span class="val" id="tg_count">0</span></div>
</div>
</div>

<div class="box"><h2>PRICE GAPS (Score Change -> Price Movement)</h2>
<div id="gaps"></div></div>

<div class="box" style="margin-top:10px"><h2>LIVE LOG</h2>
<div id="logs"></div></div>

<script>
async function refresh(){
try{
const r=await fetch('/api/state');
const d=await r.json();
const s=d.stats;
document.getElementById('pm_msgs').textContent=s.pm_ws_msgs;
document.getElementById('pm_scores').textContent=s.pm_score_changes;
document.getElementById('pm_filtered').textContent=s.pm_noise_filtered;
document.getElementById('reconnects').textContent=s.reconnects;
document.getElementById('clob_msgs').textContent=s.clob_ws_msgs;
document.getElementById('clob_prices').textContent=s.clob_price_changes;
document.getElementById('markets').textContent=s.markets_tracked;
document.getElementById('tokens').textContent=s.tokens_subscribed;
document.getElementById('espn_polls').textContent=s.espn_polls;
document.getElementById('espn_changes').textContent=s.espn_changes;
document.getElementById('price_gaps').textContent=s.score_price_gaps;
document.getElementById('score_gaps').textContent=s.score_gaps;
document.getElementById('tg_count').textContent=s.telegram;
document.getElementById('uptime').textContent='Uptime: '+d.uptime+'s | Last update: '+new Date().toLocaleTimeString();

const valid=d.price_gaps.filter(g=>g.gap!==null);
const avg=valid.length>0?(valid.reduce((a,b)=>a+b.gap,0)/valid.length).toFixed(1):'0';
document.getElementById('avg_gap').textContent=avg+'s';

let gh='';
for(const g of d.price_gaps.slice(-30).reverse()){
const cls=g.reaction==='MOVED'?'moved':'noreact';
const gap_txt=g.gap!==null?g.gap+'s':'NO REACTION';
gh+=`<div class="gap-row ${cls}">[${g.t}] [${(g.lg||'').toUpperCase()}] ${g.h} ${g.score} ${g.a} | <b>${gap_txt}</b></div>`;
}
document.getElementById('gaps').innerHTML=gh||'<div style="color:#666">Waiting for data...</div>';

let lh='';
for(const l of d.logs.slice(-50).reverse()){
lh+=`<div class="log-row">[${l.t}] ${l.msg}</div>`;
}
document.getElementById('logs').innerHTML=lh||'<div style="color:#666">Waiting...</div>';
}catch(e){document.getElementById('uptime').textContent='ERROR: '+e.message}
}
setInterval(refresh,2000);
refresh();
</script></body></html>"""


async def handle_dashboard(request):
    return aiohttp.web.Response(text=DASHBOARD_HTML, content_type="text/html")


async def handle_api_state(request):
    data = {
        "stats": S.stats,
        "uptime": int(time.time() - S.start_time),
        "price_gaps": list(S.score_price_gaps)[-50:],
        "score_gaps": list(S.score_gaps)[-50:],
        "logs": list(S.recent_logs)[-100:],
        "clob_event_types": {k: {"count": v["count"], "samples": v["samples"][:1]} for k, v in S.clob_event_types.items()},
        "live_games": {k: {"h": v["h"], "a": v["a"], "hs": v["hs"], "as": v["as"], "lg": v["lg"]}
                       for k, v in S.pm_scores.items() if not v.get("first", True)},
    }
    return aiohttp.web.json_response(data)


async def start_dashboard():
    app = aiohttp.web.Application()
    app.router.add_get("/", handle_dashboard)
    app.router.add_get("/api/state", handle_api_state)
    runner = aiohttp.web.AppRunner(app)
    await runner.setup()
    site = aiohttp.web.TCPSite(runner, "0.0.0.0", DASHBOARD_PORT)
    await site.start()
    log.info(f"Dashboard running at http://localhost:{DASHBOARD_PORT}")
    S.add_log(f"Dashboard: http://localhost:{DASHBOARD_PORT}")

# ============================================================
# MAIN
# ============================================================

async def main():
    log.info("=" * 60)
    log.info("FastScoreFeed v3 - OBSERVE MODE")
    log.info(f"Strategy: PM Score -> CLOB Price gap")
    log.info(f"Dashboard: http://localhost:{DASHBOARD_PORT}")
    log.info(f"Heartbeat: {HEARTBEAT_TIMEOUT}s | Warmup: {WARMUP_SECONDS}s")
    log.info("=" * 60)

    await start_dashboard()

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
        tasks = [
            market_discoverer(session),
            pm_sports_ws(session),
            clob_ws_listener(session),
            gap_detector(session),
            espn_backup(session),
            opendota_poller(session),
            telegram_reporter(session),
            data_logger(),
        ]
        log.info(f"Starting {len(tasks)} tasks...")
        try:
            await asyncio.gather(*tasks)
        except KeyboardInterrupt:
            log.info("Shutting down...")
        except Exception as e:
            log.error(f"Fatal: {e}")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nv3 stopped.")