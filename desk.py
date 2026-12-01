"""BCB Gold Desk - Scout, Shield, paper Pilot, Journal and Coordinator messages.

Runs on Railway. Standard Python only (no extra packages).
TradingView sends two kinds of webhook to this service:
  POST /alert  - a BUY/SELL signal (Scout -> Shield -> Pilot)
  POST /tick   - the latest 1-minute candle (keeps prices fresh, manages paper trades)
GET /health and GET /status are for checking it is alive.
"""
import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import sqlite3
import threading
import time
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo

VERSION = "1.10.0"
UK = ZoneInfo("Europe/London")
HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.environ.get("DESK_CONFIG", os.path.join(HERE, "bcbdesk_config.yaml"))
DB_PATH = os.environ.get("DESK_DB", os.path.join(HERE, "desk.db"))
LOCK = threading.RLock()
STARTED = time.time()
GRADES = {"A": 3, "B": 2, "C": 1}


# ---------------------------------------------------------------- config
def _value(raw):
    raw = raw.strip()
    if raw.startswith("[") and raw.endswith("]"):
        return [_value(x) for x in raw[1:-1].split(",") if x.strip()]
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in "\"'":
        return raw[1:-1]
    if raw.lower() in ("true", "false"):
        return raw.lower() == "true"
    for kind in (int, float):
        try:
            return kind(raw)
        except ValueError:
            pass
    return raw


def load_config(path=None):
    cfg = {}
    with open(path or CONFIG_PATH, encoding="utf-8") as fh:
        for line in fh:
            line = line.split(" #")[0].strip()
            if not line or line.startswith("#") or ":" not in line:
                continue
            key, raw = line.split(":", 1)
            cfg[key.strip()] = _value(raw)
    return cfg


# ---------------------------------------------------------------- ledger
def db():
    con = sqlite3.connect(DB_PATH, check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.executescript(
        """
        CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, ts TEXT, agent TEXT,
            event TEXT, detail TEXT);
        CREATE TABLE IF NOT EXISTS alerts(alert_id TEXT PRIMARY KEY, ts TEXT);
        CREATE TABLE IF NOT EXISTS approvals(approval_id TEXT PRIMARY KEY, ts REAL, used INTEGER);
        CREATE TABLE IF NOT EXISTS trades(id INTEGER PRIMARY KEY, opened TEXT, uk_day TEXT,
            side TEXT, entry REAL, stop REAL, target REAL, lots REAL, risk_gbp REAL,
            status TEXT, closed TEXT, exit REAL, pnl_gbp REAL, r REAL, reason TEXT, gbpusd REAL);
        CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value TEXT);
        """
    )
    try:
        con.execute("ALTER TABLE trades ADD COLUMN confirmed INTEGER DEFAULT 0")
        con.commit()
    except sqlite3.OperationalError:
        pass  # already there
    for col in ("broker_pos INTEGER", "volume INTEGER"):
        try:
            con.execute(f"ALTER TABLE trades ADD COLUMN {col}")
            con.commit()
        except sqlite3.OperationalError:
            pass
    return con


def journal(con, agent, event, detail, now):
    con.execute("INSERT INTO events(ts, agent, event, detail) VALUES (?,?,?,?)",
                (now.isoformat(), agent, event, json.dumps(detail, default=str)))
    con.commit()


def get_state(con, key, default=None):
    row = con.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
    return json.loads(row["value"]) if row else default


def set_state(con, key, value):
    con.execute("INSERT OR REPLACE INTO state(key, value) VALUES (?,?)", (key, json.dumps(value)))
    con.commit()


# ---------------------------------------------------------------- time helpers
def parse_time(value):
    """TradingView {{timenow}} is ISO like 2026-11-23T10:15:00Z. Epoch ms also accepted."""
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000 if value > 1e11 else value, tz=timezone.utc)
    text = str(value).strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def uk_day(now):
    return now.astimezone(UK).date().isoformat()


def _minutes(hhmm):
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def entry_mode(cfg):
    m = str(cfg.get("entry_mode", "5_15")).upper().replace("_", "").replace(" ", "")
    return {"240": "4H", "4H": "4H", "30": "30M", "30M": "30M", "30MIN": "30M"}.get(m, m)


def lq_mode(cfg):
    """LQ mode: trade the BCB Liquidity Levels reversals on the 5m (line sweeps + fresh low/high rejections)."""
    return entry_mode(cfg) == "LQ"


def asia_mode(cfg):
    """ASIA mode: one trade a day off the Asia range (00:00-07:00 UK), held into New York."""
    return entry_mode(cfg) == "ASIA"


def four_hour(cfg):
    return entry_mode(cfg) == "4H"


def flip_mode(cfg):
    """4H and 30M: enter on one timeframe's swing flip, at 50% margin."""
    return entry_mode(cfg) in ("4H", "30M")


def tp_usd(cfg, lots=None, gbpusd=1.27):
    """30M mode banks a fixed amount per trade: take_profit_gbp (default £200), turned into a $ move
    for this trade's size. Set take_profit_usd instead for a fixed $ move."""
    if entry_mode(cfg) != "30M":
        return 0.0
    if cfg.get("take_profit_usd"):
        return float(cfg["take_profit_usd"])
    gbp = float(cfg.get("take_profit_gbp", 200) or 0)
    if not gbp or not lots:
        return 0.0
    per_dollar = lots * cfg["oz_per_lot"] / gbpusd
    return round(gbp / per_dollar, 2)


def acct_tag(cfg):
    return "DEMO" if str(cfg.get("broker", "")).upper() == "CTRADER" else "PAPER"


def in_session(cfg, now):
    local = now.astimezone(UK)
    if local.weekday() >= 5:
        return None
    mins = local.hour * 60 + local.minute
    for name in cfg.get("sessions_allowed", []):
        window = cfg.get(f"{name.lower()}_hours")
        if not window:
            continue
        start, end = window.split("-")
        if _minutes(start) <= mins < _minutes(end):
            return name
    return None


# ---------------------------------------------------------------- Telegram (Coordinator voice)
def send_telegram(text, wait=False):
    token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        print("[telegram off]", text)
        return False

    def _send():
        try:
            body = json.dumps({"chat_id": chat, "text": text}).encode()
            req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage",
                                         data=body, headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=10).read()
            return True
        except Exception as exc:  # never let Telegram crash the desk
            print("[telegram error]", exc)
            return False

    if wait:
        return _send()
    threading.Thread(target=_send, daemon=True).start()
    return True


# ---------------------------------------------------------------- cTrader link (Open API, JSON over WebSocket)
class CTraderError(Exception):
    pass


class _WS:
    """Tiny WebSocket client using only the standard library."""

    def __init__(self, host, port, use_tls=True, timeout=40):
        raw = socket.create_connection((host, port), timeout=timeout)
        self.sock = ssl.create_default_context().wrap_socket(raw, server_hostname=host) if use_tls else raw
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall((f"GET / HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\n"
                           f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                           f"Sec-WebSocket-Version: 13\r\n\r\n").encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise CTraderError("cTrader closed the connection during handshake")
            resp += chunk
        head, self.buf = resp.split(b"\r\n\r\n", 1)
        if b" 101" not in head.split(b"\r\n")[0]:
            raise CTraderError("cTrader refused the WebSocket connection: " + head.split(b"\r\n")[0].decode(errors="ignore"))

    def _frame(self, opcode, data):
        mask = os.urandom(4)
        n = len(data)
        hdr = bytearray([0x80 | opcode])
        if n < 126:
            hdr.append(0x80 | n)
        elif n < 65536:
            hdr.append(0x80 | 126); hdr += struct.pack(">H", n)
        else:
            hdr.append(0x80 | 127); hdr += struct.pack(">Q", n)
        self.sock.sendall(bytes(hdr) + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def send(self, text):
        self._frame(0x1, text.encode())

    def _read(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise CTraderError("cTrader connection closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def recv(self):
        msg = b""
        while True:
            b1, b2 = self._read(2)
            op, n = b1 & 0x0F, b2 & 0x7F
            if n == 126:
                n = struct.unpack(">H", self._read(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self._read(8))[0]
            mask = self._read(4) if b2 & 0x80 else None
            data = self._read(n)
            if mask:
                data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
            if op == 0x9:
                self._frame(0xA, data)
                continue
            if op == 0xA:
                continue
            if op == 0x8:
                raise CTraderError("cTrader closed the connection")
            msg += data
            if b1 & 0x80:
                return msg.decode()

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


class CTrader:
    HOSTS = {"demo": "demo.ctraderapi.com", "live": "live.ctraderapi.com"}

    def __init__(self, env=None, host=None, port=5036, use_tls=True):
        env = env if env is not None else os.environ
        # tolerate names saved with stray spaces / line breaks (e.g. pasted on a phone)
        env = {str(k).strip().upper(): str(v).strip() for k, v in env.items()}
        self.client_id = env.get("CTRADER_CLIENT_ID", "").strip()
        self.client_secret = env.get("CTRADER_CLIENT_SECRET", "").strip()
        self.token = env.get("CTRADER_ACCESS_TOKEN", "").strip()
        self.login = env.get("CTRADER_ACCOUNT_LOGIN", "").strip()
        self.env = env.get("CTRADER_ENV", "demo").strip().lower()
        self.host, self.port, self.use_tls = host or self.HOSTS.get(self.env, self.HOSTS["demo"]), port, use_tls
        self.account_id = None
        self.symbol = None
        self.candidates = []
        self.want = None      # symbol name from the config, e.g. XAUUSD_SB
        self.strict = False
        self.stake_usd_move = 1.0  # spread bet: £ stake is per this many $ of gold movement

    def setup(self, cfg):
        # Pepperstone UK spread betting account: only the _SB symbols can trade. Spot = XAUUSD_SB (matches TradingView)
        self.want = str(cfg.get("ctrader_symbol") or "XAUUSD_SB").strip()
        self.strict = True
        self.stake_usd_move = float(cfg.get("sb_point_usd", 1.0) or 1.0)
        return self

    def configured(self):
        missing = [k for k, v in (("CTRADER_CLIENT_ID", self.client_id), ("CTRADER_CLIENT_SECRET", self.client_secret),
                                  ("CTRADER_ACCESS_TOKEN", self.token), ("CTRADER_ACCOUNT_LOGIN", self.login)) if not v]
        return missing

    def _call(self, ws, ptype, payload, want, timeout=20):
        ws.send(json.dumps({"clientMsgId": uuid.uuid4().hex, "payloadType": ptype, "payload": payload}))
        end = time.time() + timeout
        while time.time() < end:
            msg = json.loads(ws.recv())
            pt, pl = msg.get("payloadType"), msg.get("payload") or {}
            if pt in (50, 2142, 2132):
                raise CTraderError(f"{pl.get('errorCode', 'ERROR')}: {pl.get('description', '')}".strip(": "))
            if pt == 2126 and pl.get("executionType") == 7:  # ORDER_REJECTED
                raise CTraderError(f"order rejected: {pl.get('errorCode', '')}")
            if pt in want and (pt != 2126 or want[pt](pl)):
                return pl
        raise CTraderError(f"no reply from cTrader to message {ptype}")

    def session(self):
        missing = self.configured()
        if missing:
            raise CTraderError("missing Railway variables: " + ", ".join(missing))
        ws = _WS(self.host, self.port, self.use_tls)
        try:
            self._call(ws, 2100, {"clientId": self.client_id, "clientSecret": self.client_secret}, {2101: None})
            if self.account_id is None:
                res = self._call(ws, 2149, {"accessToken": self.token}, {2150: None})
                accounts = res.get("ctidTraderAccount", [])
                match = [a for a in accounts if str(a.get("traderLogin")) == self.login]
                if not match:
                    seen = ", ".join(f"{a.get('traderLogin')} ({'live' if a.get('isLive') else 'demo'})" for a in accounts)
                    raise CTraderError(f"account {self.login} not found for this token. Token can see: {seen or 'none'}")
                acc = match[0]
                if acc.get("isLive") and self.env != "live":
                    raise CTraderError(f"account {self.login} is a LIVE account - refused (desk is demo only)")
                self.account_id = int(acc["ctidTraderAccountId"])
            self._call(ws, 2102, {"ctidTraderAccountId": self.account_id, "accessToken": self.token}, {2103: None})
            return ws
        except Exception:
            ws.close()
            raise

    def _symbol(self, ws, name=None):
        """Find the gold symbol that can actually be traded. Brokers often list several
        (XAUUSD, XAU/USD, XAUUSD.r ...) and some are locked with an absurd minimum size."""
        name = name or self.want or "XAUUSD"
        if self.symbol and self.symbol.get("asked") == name:
            return self.symbol
        res = self._call(ws, 2114, {"ctidTraderAccountId": self.account_id}, {2115: None})
        key = lambda n: "".join(ch for ch in str(n).upper() if ch.isalpha())
        cands = [s for s in res.get("symbol", []) if key(s.get("symbolName", "")).startswith("XAU")
                 or key(s.get("symbolName", "")).startswith("GOLD")]
        if not cands:
            raise CTraderError(f"{name} not found on this account")
        ids = [int(s["symbolId"]) for s in cands]
        names = {int(s["symbolId"]): s.get("symbolName") for s in cands}
        info = self._call(ws, 2116, {"ctidTraderAccountId": self.account_id, "symbolId": ids}, {2117: None})
        self.candidates = []
        for s in info.get("symbol", []):
            sid = int(s.get("symbolId"))
            lot = int(s.get("lotSize", 10000))
            mn = int(s.get("minVolume", 100))
            self.candidates.append({"id": sid, "name": names.get(sid), "lotSize": lot, "minVolume": mn,
                                    "stepVolume": int(s.get("stepVolume", 100)), "digits": int(s.get("digits", 2)),
                                    "tradable": mn <= lot})
        ok = [c for c in self.candidates if c["tradable"]]
        if not ok:
            raise CTraderError("no tradable gold symbol on this account: " +
                               "; ".join(f"{c['name']} (id {c['id']}) min {c['minVolume'] / c['lotSize']:g} lots"
                                         for c in self.candidates))
        exact = [c for c in self.candidates if key(c["name"]) == key(name)]
        if self.strict:
            # a symbol was named in the config: use exactly that one or nothing (never a CFD by accident)
            if not exact:
                raise CTraderError(f"{name} not found on this account. Gold symbols seen: "
                                   + ", ".join(str(c["name"]) for c in self.candidates))
            if not exact[0]["tradable"]:
                raise CTraderError(f"{name} is locked on this account (min {exact[0]['minVolume']} units)")
            pick = exact[0]
        else:
            pick = ([c for c in exact if c["tradable"]] or ok)[0]
        pick = dict(pick, asked=name, spread_bet=str(pick["name"]).upper().replace("-", "_").split("_")[-1] in ("SB", "SBE"))
        self.symbol = pick
        return self.symbol

    def check(self):
        ws = self.session()
        try:
            t = self._call(ws, 2121, {"ctidTraderAccountId": self.account_id}, {2122: None}).get("trader", {})
            sym = self._symbol(ws)
            bal = int(t.get("balance", 0)) / (10 ** int(t.get("moneyDigits", 2)))
            return {"ok": True, "account": self.login, "env": self.env, "balance": round(bal, 2),
                    "trading_symbol": sym, "gold_symbols_found": self.candidates}
        finally:
            ws.close()

    def size_units(self, lots, sym, gbpusd=1.27, oz_per_lot=100):
        """What we ask cTrader for, in its own display units: lots for CFDs,
        £ per point stakes for spread bets (same money exposure as the lots)."""
        if sym.get("spread_bet"):
            return lots * oz_per_lot * self.stake_usd_move / gbpusd
        return lots

    def volume_for(self, lots, sym, max_lots=3.0, gbpusd=1.27, oz_per_lot=100):
        """Volume in cTrader units (cents). Never rounds UP to a broker minimum and never
        exceeds max_lots - if the size is outside what we asked for, refuse instead."""
        units = self.size_units(lots, sym, gbpusd, oz_per_lot)
        cap = self.size_units(max_lots, sym, gbpusd, oz_per_lot)
        step = max(int(sym.get("stepVolume") or 1), 1)
        vol = int(round(units * sym["lotSize"], 6) // step) * step
        word = "stake" if sym.get("spread_bet") else "lots"
        if vol <= 0 or vol < int(sym.get("minVolume") or 0):
            raise CTraderError(f"{units:.2f} {word} is below cTrader's minimum")
        if vol > cap * sym["lotSize"] + 1e-9:
            raise CTraderError(f"size {vol / sym['lotSize']:g} {word} is above the max ({cap:.2f}) - refused")
        return vol

    def open_market(self, side, lots, stop_distance, max_lots=3.0, gbpusd=1.27, oz_per_lot=100, tp_distance=0):
        if stop_distance <= 0:
            raise CTraderError("no valid stop distance - refused")
        ws = self.session()
        try:
            sym = self._symbol(ws)
            vol = self.volume_for(lots, sym, max_lots, gbpusd, oz_per_lot)
            req = {"ctidTraderAccountId": self.account_id, "symbolId": sym["id"], "orderType": 1,
                   "tradeSide": 1 if side == "BUY" else 2, "volume": vol,
                   "relativeStopLoss": int(round(stop_distance * 100000)), "label": "BCBDesk"}
            if tp_distance and tp_distance > 0:
                req["relativeTakeProfit"] = int(round(tp_distance * 100000))
            ev = self._call(ws, 2106, req, {2126: lambda p: p.get("executionType") == 3 and p.get("position")})
            pos, deal = ev["position"], ev.get("deal", {})
            price = deal.get("executionPrice") or pos.get("price")
            return {"positionId": int(pos["positionId"]), "price": float(price), "volume": vol,
                    "symbol": sym["name"], "size": vol / sym["lotSize"],
                    "unit": "£/pt stake" if sym.get("spread_bet") else "lots"}
        finally:
            ws.close()

    def amend_stop(self, position_id, stop):
        ws = self.session()
        try:
            self._call(ws, 2110, {"ctidTraderAccountId": self.account_id, "positionId": position_id,
                                  "stopLoss": round(stop, int((self.symbol or {}).get("digits", 2)))}, {2126: lambda p: True})
        finally:
            ws.close()

    def close_position(self, position_id, volume):
        ws = self.session()
        try:
            ev = self._call(ws, 2111, {"ctidTraderAccountId": self.account_id, "positionId": position_id,
                                       "volume": volume}, {2126: lambda p: p.get("executionType") == 3})
            return float((ev.get("deal") or {}).get("executionPrice") or 0) or None
        finally:
            ws.close()

    def desk_positions(self):
        """Full details of positions this desk opened (label BCBDesk) on its gold symbol."""
        ws = self.session()
        try:
            sym = self._symbol(ws)
            res = self._call(ws, 2124, {"ctidTraderAccountId": self.account_id}, {2125: None})
        finally:
            ws.close()
        out = []
        for p in res.get("position", []):
            td = p.get("tradeData") or {}
            if int(td.get("symbolId", -1)) != sym["id"] or td.get("label") != "BCBDesk":
                continue
            out.append({"positionId": int(p["positionId"]), "side": "BUY" if td.get("tradeSide") in (1, "BUY") else "SELL",
                        "volume": int(td.get("volume", 0)), "size": int(td.get("volume", 0)) / sym["lotSize"],
                        "price": float(p.get("price", 0)), "stop": p.get("stopLoss"),
                        "opened": td.get("openTimestamp"), "spread_bet": sym.get("spread_bet")})
        return out

    def open_positions(self):
        ws = self.session()
        try:
            res = self._call(ws, 2124, {"ctidTraderAccountId": self.account_id}, {2125: None})
            return {int(p["positionId"]) for p in res.get("position", [])}
        finally:
            ws.close()


CT = None


def broker(cfg):
    """Returns the cTrader link when the config says to use it, otherwise None (paper)."""
    global CT
    if str(cfg.get("broker", "PAPER")).upper() != "CTRADER":
        return None
    if CT is None:
        CT = CTrader()
    return CT.setup(cfg)


# ---------------------------------------------------------------- SCOUT
REQUIRED = ("symbol", "side", "price", "stop", "time", "trend_4h", "atr", "level_distance")


def scout(alert, cfg, now):
    missing = [k for k in REQUIRED if alert.get(k) in (None, "")]
    if missing:
        return {"status": "STALE", "reason": "Missing from alert: " + ", ".join(missing)}
    try:
        sent = parse_time(alert["time"])
        price, stop = float(alert["price"]), float(alert["stop"])
        atr, level_distance = float(alert["atr"]), abs(float(alert["level_distance"]))
    except (ValueError, TypeError) as exc:
        return {"status": "STALE", "reason": f"Unreadable alert value ({exc})"}
    age = (now - sent).total_seconds()
    if age > cfg["alert_max_age_seconds"] or age < -30:
        return {"status": "STALE", "reason": f"Alert is {int(age)}s old", "alert_time": sent.isoformat()}

    side = str(alert["side"]).upper()
    if side not in ("BUY", "SELL") or str(alert["symbol"]).upper().replace("/", "") != cfg["market"]:
        return {"status": "NO SETUP", "reason": "Wrong side or symbol"}
    direction = 1 if side == "BUY" else -1
    risk_usd = (price - stop) * direction
    if risk_usd <= 0:
        return {"status": "NO SETUP", "reason": "Stop is on the wrong side of the entry"}

    trend_ok = str(alert["trend_4h"]).upper() == ("UP" if side == "BUY" else "DOWN")
    level_ok = level_distance <= atr
    session = in_session(cfg, now)
    news_ok = not bool(alert.get("news"))
    passed = sum([trend_ok, level_ok, bool(session), news_ok])
    grade = "A" if passed == 4 else "B" if passed == 3 else "C"
    tp_r = cfg.get("take_profit_r") or 0
    target = price + direction * risk_usd * tp_r if tp_r > 0 else None
    notes = [("with" if trend_ok else "against") + " the 4H trend",
             ("near" if level_ok else "away from") + " a key level",
             f"{session} session" if session else "outside sessions",
             "no news flag" if news_ok else "NEWS flag"]
    return {"status": "SETUP", "side": side, "entry": round(price, 2), "stop": round(stop, 2),
            "target": round(target, 2) if target else None, "risk_usd": round(risk_usd, 2), "grade": grade,
            "session": session, "reason": f"{side} {grade}: " + ", ".join(notes),
            "alert_time": sent.isoformat(), "gbpusd": float(alert.get("gbpusd") or cfg["gbpusd_estimate"])}


# ---------------------------------------------------------------- ledger maths
def balance(con, cfg):
    total = con.execute("SELECT COALESCE(SUM(pnl_gbp),0) s FROM trades WHERE status!='OPEN'").fetchone()["s"]
    return cfg["balance_start_gbp"] + total


def today_closed(con, now):
    return con.execute("SELECT * FROM trades WHERE uk_day=? AND status!='OPEN' ORDER BY id",
                       (uk_day(now),)).fetchall()


def day_pnl(con, now):
    return sum(t["pnl_gbp"] for t in today_closed(con, now))


def losses_in_a_row(con, now):
    streak = 0
    for t in reversed(today_closed(con, now)):
        if t["pnl_gbp"] < 0:
            streak += 1
        else:
            break
    return streak


def open_trade(con):
    return con.execute("SELECT * FROM trades WHERE status='OPEN' LIMIT 1").fetchone()


def stopped_today(con, now):
    return get_state(con, "stopped_day") == uk_day(now)


# ---------------------------------------------------------------- SHIELD
def shield(card, cfg, con, now):
    def block(reason):
        return {"decision": "BLOCK", "reason": reason}

    if card.get("status") != "SETUP":
        return block("No valid setup")
    if not card.get("stop"):
        return block("No stop price")
    if stopped_today(con, now):
        return block("Desk stopped for today (" + str(get_state(con, "stopped_reason", "")) + ")")
    start = balance(con, cfg) - day_pnl(con, now)
    pnl = day_pnl(con, now)
    if pnl <= -start * cfg["daily_loss_limit_pct"] / 100:
        return block("Daily loss limit reached")
    if entry_mode(cfg) in ("30M", "LQ"):
        if pnl >= float(cfg.get("daily_profit_gbp", 500)):
            return block(f"Daily target £{cfg.get('daily_profit_gbp', 500)} already banked")
    elif pnl >= start * cfg["daily_profit_target_pct"] / 100 and not four_hour(cfg):
        return block("Daily profit target already hit")
    if losses_in_a_row(con, now) >= cfg["max_losses_in_a_row"]:
        return block(f"{cfg['max_losses_in_a_row']} losses in a row")
    open_count = con.execute("SELECT COUNT(*) c FROM trades WHERE status='OPEN'").fetchone()["c"]
    if open_count >= cfg["max_open_trades"]:
        return block("A position is already open")
    last_tick = get_state(con, "last_tick_ts")
    if last_tick is None or now.timestamp() - last_tick > cfg["feed_max_age_seconds"]:
        return block("Price feed is stale or missing")
    if not card.get("session") and not four_hour(cfg):
        return block("Outside allowed sessions")
    if GRADES[card["grade"]] < GRADES[cfg["min_grade"]]:
        return block(f"Grade {card['grade']} below minimum {cfg['min_grade']}")

    bal = balance(con, cfg)
    mode = "RISK" if asia_mode(cfg) else str(cfg.get("sizing_mode", "MARGIN")).upper()
    if mode == "MARGIN":
        # use a fixed share of the account as margin, with the broker's leverage
        pct = cfg.get("margin_use_pct_4h", 50) if (flip_mode(cfg) or lq_mode(cfg)) else cfg.get("margin_use_pct", 75)
        margin_gbp = bal * pct / 100
        notional_usd = margin_gbp * cfg.get("leverage", 20) * card["gbpusd"]
        lots_raw = notional_usd / (card["entry"] * cfg["oz_per_lot"])
    else:
        risk_pct = cfg.get("asia_risk_pct", 5) if asia_mode(cfg) else cfg["risk_per_trade_pct"]
        risk_gbp = bal * risk_pct / 100
        lots_raw = (risk_gbp * card["gbpusd"]) / (card["risk_usd"] * cfg["oz_per_lot"])
    lots = int(lots_raw * 100) / 100  # round DOWN to 0.01
    if lots < 0.01:
        return block("Position size below 0.01 lots")
    if lots > cfg["max_lots"]:
        return block(f"Size {lots} lots is above max_lots {cfg['max_lots']} (stop too tight?)")
    risk_if_stopped = lots * card["risk_usd"] * cfg["oz_per_lot"] / card["gbpusd"]
    max_risk = bal * cfg.get("max_risk_pct", 20) / 100
    if risk_if_stopped > max_risk:
        return block(f"Stop too far: would lose £{risk_if_stopped:.0f}, over the £{max_risk:.0f} limit")
    approval_id = uuid.uuid4().hex
    con.execute("INSERT INTO approvals VALUES (?,?,0)", (approval_id, now.timestamp()))
    con.commit()
    real_risk = lots * card["risk_usd"] * cfg["oz_per_lot"] / card["gbpusd"]
    return {"decision": "APPROVE", "lots": lots, "risk_gbp": round(real_risk, 2),
            "approval_id": approval_id, "approved_at": now.timestamp()}


def stop_all(con, cfg, now, reason):
    set_state(con, "stopped_day", uk_day(now))
    set_state(con, "stopped_reason", reason)
    journal(con, "Shield", "STOP ALL", {"reason": reason}, now)
    send_telegram(f"STOP ALL - {reason}. No new trades until midnight UK.")


# ---------------------------------------------------------------- PILOT (paper)
def pilot(card, approval, cfg, con, now):
    if cfg.get("mode") != "PAPER" or cfg.get("live_trading"):
        return {"result": "REFUSED", "reason": "Live trading is not built yet - paper only"}
    row = con.execute("SELECT * FROM approvals WHERE approval_id=?", (approval.get("approval_id"),)).fetchone()
    if not row or row["used"]:
        return {"result": "REFUSED", "reason": "Approval missing or already used"}
    if now.timestamp() - row["ts"] > 30:
        return {"result": "REFUSED", "reason": "Approval older than 30 seconds"}
    con.execute("UPDATE approvals SET used=1 WHERE approval_id=?", (row["approval_id"],))
    con.commit()
    direction = 1 if card["side"] == "BUY" else -1
    last = get_state(con, "last_price") or card["entry"]
    pos_id, volume, label = None, None, "FILLED (PAPER)"
    bk = broker(cfg)
    if bk is not None:
        try:
            stop_dist = abs(last - card["stop"])
            res = bk.open_market(card["side"], approval["lots"], stop_dist, cfg.get("max_lots", 3.0),
                                 card["gbpusd"], cfg["oz_per_lot"],
                                 tp_usd(cfg, approval["lots"], card["gbpusd"]))
        except Exception as exc:
            send_telegram(f"cTrader order FAILED ({card['side']} {approval['lots']} lots): {exc}")
            return {"result": "REFUSED", "reason": f"cTrader: {exc}"}
        fill, pos_id, volume = res["price"], res["positionId"], res["volume"]
        label = f"FILLED (CTRADER DEMO) {res.get('symbol')} {res.get('size'):g} {res.get('unit')}"
        send_telegram(f"cTrader DEMO: {card['side']} {res.get('symbol')} {res.get('size'):g} {res.get('unit')} "
                      f"filled @ {fill}")
    else:
        fill = last + direction * (cfg["spread_usd_estimate"] + cfg["slippage_usd_estimate"])
    tp = tp_usd(cfg, approval["lots"], card["gbpusd"])
    if tp:
        card["target"] = round(fill + direction * tp, 2)
    cur = con.execute(
        "INSERT INTO trades(opened, uk_day, side, entry, stop, target, lots, risk_gbp, status, reason, gbpusd,"
        " broker_pos, volume) VALUES (?,?,?,?,?,?,?,?, 'OPEN', ?, ?, ?, ?)",
        (now.isoformat(), uk_day(now), card["side"], round(fill, 2), card["stop"], card["target"],
         approval["lots"], approval["risk_gbp"], card["reason"], card["gbpusd"], pos_id, volume))
    con.commit()
    return {"result": label, "trade_id": cur.lastrowid, "fill": round(fill, 2), "position": pos_id}


def close_trade(con, cfg, trade, exit_price, why, now, already_closed=False):
    bk = broker(cfg) if trade["broker_pos"] else None
    if bk is not None and not already_closed:
        try:
            real = bk.close_position(int(trade["broker_pos"]), int(trade["volume"]))
            exit_price = real or exit_price
        except Exception as exc:
            gone = False
            if "MARKET_CLOSED" not in str(exc):
                try:  # a timeout may still have closed it - ask cTrader what is really open
                    gone = int(trade["broker_pos"]) not in bk.open_positions()
                except Exception:
                    gone = False
            if not gone and "MARKET_CLOSED" in str(exc) and why == "flat by close":
                # market shut before we could get flat: let it ride, the 5m/15m signals manage it from the reopen
                if get_state(con, "carry_pos") != trade["broker_pos"]:
                    set_state(con, "carry_pos", trade["broker_pos"])
                    journal(con, "Pilot", "CARRY", {"pos": trade["broker_pos"]}, now)
                    send_telegram(f"Gold closed before the desk could close position {trade['broker_pos']}. "
                                  "Letting it ride - the stop stays on in cTrader and the next swing flip will close it.")
                return "OPEN", 0.0
            if not gone:
                msg = str(exc)
                kind = "MARKET_CLOSED" if "MARKET_CLOSED" in msg else msg[:40]
                wait = 1800 if kind == "MARKET_CLOSED" else 300
                set_state(con, "close_retry_at", now.timestamp() + wait)
                journal(con, "Pilot", "CLOSE FAILED", {"reason": msg}, now)
                if get_state(con, "close_fail_note") != f"{trade['broker_pos']}|{kind}":
                    set_state(con, "close_fail_note", f"{trade['broker_pos']}|{kind}")
                    extra = (" Gold is closed - the stop stays on in cTrader and I'll close it as soon as the market reopens."
                             if kind == "MARKET_CLOSED" else f" Retrying every {wait // 60} min (no more messages unless it changes).")
                    send_telegram(f"cTrader CLOSE FAILED for position {trade['broker_pos']} ({why}): {msg}.{extra}")
                return "OPEN", 0.0
    if bk is not None:
        set_state(con, "close_fail_note", None)
        set_state(con, "close_retry_at", None)
        set_state(con, "carry_pos", None)
    direction = 1 if trade["side"] == "BUY" else -1
    pnl_usd = (exit_price - trade["entry"]) * direction * trade["lots"] * cfg["oz_per_lot"]
    pnl_gbp = round(pnl_usd / trade["gbpusd"], 2)
    r = round(pnl_gbp / trade["risk_gbp"], 2) if trade["risk_gbp"] else 0
    status = "WIN" if pnl_gbp > 0 else "LOSS" if pnl_gbp < 0 else "FLAT"
    con.execute("UPDATE trades SET status=?, closed=?, exit=?, pnl_gbp=?, r=? WHERE id=?",
                (status, now.isoformat(), round(exit_price, 2), pnl_gbp, r, trade["id"]))
    con.commit()
    journal(con, "Pilot", "CLOSE", {"id": trade["id"], "why": why, "exit": exit_price,
                                     "pnl_gbp": pnl_gbp, "r": r}, now)
    send_telegram(f"{acct_tag(cfg)} {trade['side']} closed ({why}) at {exit_price:.2f}: "
                  f"{'+' if pnl_gbp >= 0 else '-'}£{abs(pnl_gbp):.2f} ({r:+.2f}R). "
                  f"Day: £{day_pnl(con, now):+.2f}. Balance £{balance(con, cfg):,.2f}")
    # Shield checks after every close
    start = balance(con, cfg) - day_pnl(con, now)
    if losses_in_a_row(con, now) >= cfg["max_losses_in_a_row"]:
        stop_all(con, cfg, now, f"{cfg['max_losses_in_a_row']} losses in a row")
    elif day_pnl(con, now) <= -start * cfg["daily_loss_limit_pct"] / 100:
        stop_all(con, cfg, now, "daily loss limit hit")
    elif entry_mode(cfg) in ("30M", "LQ") and day_pnl(con, now) >= float(cfg.get("daily_profit_gbp", 500)):
        stop_all(con, cfg, now, f"+£{cfg.get('daily_profit_gbp', 500)} day target banked")
    elif entry_mode(cfg) not in ("30M", "LQ") and day_pnl(con, now) >= start * cfg["daily_profit_target_pct"] / 100 \
            and not four_hour(cfg):
        stop_all(con, cfg, now, f"+{cfg['daily_profit_target_pct']}% target banked")
    elif why == "target" and cfg.get("stop_after_target_win"):
        stop_all(con, cfg, now, "full 3R winner banked")
    return status, pnl_gbp


# ---------------------------------------------------------------- handlers
def open_new(card, cfg, con, now, result, confirmed, tag):
    decision = shield(card, cfg, con, now)
    journal(con, "Shield", decision["decision"], decision, now)
    result["shield"] = decision
    if decision["decision"] != "APPROVE":
        send_telegram(f"{card['side']} signal ({tag}) BLOCKED by Shield: {decision['reason']}")
        return result
    fill = pilot(card, decision, cfg, con, now)
    journal(con, "Pilot", fill["result"], fill, now)
    result["pilot"] = fill
    if fill.get("trade_id"):
        con.execute("UPDATE trades SET confirmed=? WHERE id=?", (1 if confirmed else 0, fill["trade_id"]))
        con.commit()
        send_telegram(f"{acct_tag(cfg)} {card['side']} XAUUSD {decision['lots']} lots @ {fill.get('fill')} | "
                      f"stop {card['stop']} | target {card['target'] or 'next flip'} | {tag} | "
                      f"loss if stopped £{decision['risk_gbp']}\n{card['reason']}")
    return result


def five_fifteen(card, tf, cfg, con, now, result):
    """5m flip = early entry. 15m flip the same way = confirmed, hold until the 15m flips back.
    A 5m flip back before the 15m confirms = false start, get out."""
    side = card["side"]
    set_state(con, f"trend{tf}", side)
    trade = open_trade(con)
    last = get_state(con, "last_price") or card["entry"]
    trend15, trend5 = get_state(con, "trend15"), get_state(con, "trend5")
    if tf == "5":
        if trade and trade["side"] == side:
            result["note"] = "already in this direction"
            return result
        if trade and trade["confirmed"]:
            journal(con, "Pilot", "HOLD", {"reason": f"5m {side} wobble ignored - trade confirmed by 15m"}, now)
            result["note"] = "holding - 15m confirmed"
            return result
        if trade:
            result["closed"] = close_trade(con, cfg, trade, last, "5m false start", now)
        confirmed = trend15 == side
        return open_new(card, cfg, con, now, result, confirmed,
                        "5m entry, already confirmed by 15m" if confirmed else "5m entry, waiting for 15m")
    # 15-minute flip
    if trade and trade["side"] == side:
        new_stop = card["stop"]
        ok = new_stop < last if side == "BUY" else new_stop > last
        if not trade["confirmed"]:
            bk = broker(cfg) if trade["broker_pos"] else None
            if ok and bk is not None:
                try:
                    bk.amend_stop(int(trade["broker_pos"]), new_stop)
                except Exception as exc:
                    ok = False
                    send_telegram(f"cTrader stop move FAILED ({exc}) - stop left at {trade['stop']}.")
            if ok:
                con.execute("UPDATE trades SET confirmed=1, stop=? WHERE id=?", (new_stop, trade["id"]))
            else:
                con.execute("UPDATE trades SET confirmed=1 WHERE id=?", (trade["id"],))
            con.commit()
            journal(con, "Pilot", "CONFIRMED", {"reason": f"15m agrees - holding to the 15m flip, stop {new_stop if ok else trade['stop']}"}, now)
            send_telegram(f"15m CONFIRMS the {side} - holding until the 15m flips. Stop now {new_stop if ok else trade['stop']}.")
        result["note"] = "confirmed"
        return result
    if trade:
        result["closed"] = close_trade(con, cfg, trade, last, "15m flipped", now)
    if trend5 is None or trend5 == side:  # no 5m alert yet, or 5m already agrees
        return open_new(card, cfg, con, now, result, True, "15m flip, 5m agrees")
    result["note"] = "15m flipped, waiting for a 5m entry"
    return result


def handle_alert(alert, cfg, con, now, tf="15"):
    with LOCK:
        key = tf + "|" + "|".join(str(alert.get(k, "")) for k in ("symbol", "side", "time", "price"))
        alert_id = hashlib.sha1(key.encode()).hexdigest()
        try:
            con.execute("INSERT INTO alerts VALUES (?,?)", (alert_id, now.isoformat()))
            con.commit()
        except sqlite3.IntegrityError:
            journal(con, "Scout", "DUPLICATE", {"alert_id": alert_id}, now)
            return {"scout": {"status": "DUPLICATE"}, "shield": None, "pilot": None}
        card = scout(alert, cfg, now)
        journal(con, f"Scout {tf}m", card["status"], card, now)
        result = {"scout": card, "shield": None, "pilot": None}
        if card["status"] != "SETUP":
            return result
        if asia_mode(cfg):
            result["note"] = f"{tf}m swing alert ignored - desk is in ASIA mode"
            return result
        if lq_mode(cfg):
            result["note"] = f"{tf}m swing alert ignored - desk is trading the liquidity lines (LQ mode)"
            return result
        if flip_mode(cfg):
            return four_hour_flip(card, tf, cfg, con, now, result)
        if str(cfg.get("entry_mode", "5_15")).replace("_", "") == "515":
            return five_fifteen(card, tf, cfg, con, now, result)
        if tf != "15":
            result["note"] = "5m alert ignored in 15_only mode"
            return result
        trade = open_trade(con)
        if trade and trade["side"] != card["side"] and cfg.get("exit_on_opposite_signal"):
            last = get_state(con, "last_price") or card["entry"]
            result["closed"] = close_trade(con, cfg, trade, last, "swing flipped", now)
        decision = shield(card, cfg, con, now)
        journal(con, "Shield", decision["decision"], decision, now)
        result["shield"] = decision
        if decision["decision"] == "APPROVE":
            fill = pilot(card, decision, cfg, con, now)
            journal(con, "Pilot", fill["result"], fill, now)
            result["pilot"] = fill
            send_telegram(f"{acct_tag(cfg)} {card['side']} XAUUSD {decision['lots']} lots @ {fill.get('fill')} | "
                          f"stop {card['stop']} | target {card['target'] or 'next flip'} | risk £{decision['risk_gbp']}\n"
                          f"{card['reason']}")
        elif card["grade"] == "A":
            send_telegram(f"A-grade {card['side']} setup BLOCKED by Shield: {decision['reason']}")
        return result


def four_hour_flip(card, tf, cfg, con, now, result):
    """4H mode: get in on a 4-hour swing flip, hold (days if need be) until the 4-hour flips back."""
    want = "240" if four_hour(cfg) else "30"
    if tf != want:
        result["note"] = f"{tf}m alert ignored - desk is in {entry_mode(cfg)} mode"
        return result
    trade = open_trade(con)
    if trade and trade["side"] == card["side"]:
        result["note"] = "already in this direction - holding"
        return result
    if trade:
        last = get_state(con, "last_price") or card["entry"]
        status, _ = close_trade(con, cfg, trade, last, "4H flipped", now)
        result["closed"] = status
        if status == "OPEN":
            return result  # couldn't close it - don't stack a second trade on top
    return open_new(card, cfg, con, now, result, True, f"{entry_mode(cfg)} flip")


def join_now(side, stop, cfg, con, now):
    """Open in the current 4H direction straight away, without waiting for the next flip."""
    with LOCK:
        last = get_state(con, "last_price")
        if not last:
            return {"ok": False, "error": "no live price yet - is the TradingView price feed running?"}
        trade = open_trade(con)
        if trade and trade["side"] == side:
            return {"ok": False, "error": f"already in a {side} - nothing to do"}
        alert = {"symbol": cfg["market"], "side": side, "price": last, "stop": stop, "time": now.isoformat(),
                 "trend_4h": "UP" if side == "BUY" else "DOWN", "atr": 1, "level_distance": 0}
        card = scout(alert, cfg, now)
        journal(con, "Scout 4H", "JOIN " + card["status"], card, now)
        if card["status"] != "SETUP":
            return {"ok": False, "error": card.get("reason")}
        card["reason"] = f"{side}: joined the current 4H direction by hand"
        result = {"scout": card, "shield": None, "pilot": None}
        if trade:
            status, _ = close_trade(con, cfg, trade, last, "joined other way", now)
            if status == "OPEN":
                return {"ok": False, "error": "could not close the open trade first"}
        out = open_new(card, cfg, con, now, result, True, "4H join")
        out["ok"] = bool(out.get("pilot") and out["pilot"].get("trade_id"))
        return out



# ---------------------------------------------------------------- LQ mode (BCB Liquidity Levels, 5m)
def lq_card(alert, cfg, now):
    """Turn a BCB Liquidity Levels alert into a Scout card. Stop goes just past the wick."""
    try:
        sent = parse_time(alert["time"])
        price = float(alert["price"])
        wick = float(alert["wick"])
        atr = float(alert.get("atr") or 0)
    except (KeyError, ValueError, TypeError) as exc:
        return {"status": "STALE", "reason": f"Liquidity alert missing/unreadable value ({exc})"}
    age = (now - sent).total_seconds()
    if age > cfg["alert_max_age_seconds"] or age < -30:
        return {"status": "STALE", "reason": f"Alert is {int(age)}s old", "alert_time": sent.isoformat()}
    side = str(alert.get("side", "")).upper()
    if side not in ("BUY", "SELL") or str(alert.get("symbol", cfg["market"])).upper().replace("/", "") != cfg["market"]:
        return {"status": "NO SETUP", "reason": "Wrong side or symbol"}
    direction = 1 if side == "BUY" else -1
    buf = max(float(cfg.get("lq_stop_buffer_atr", 0.3)) * atr, float(cfg.get("lq_min_stop_buffer_usd", 0.5)))
    stop = wick - direction * buf
    risk_usd = (price - stop) * direction
    if risk_usd <= 0:
        return {"status": "NO SETUP", "reason": "Stop is on the wrong side of the entry"}
    kind = str(alert.get("type", "liquidity")).lower()
    strong = str(alert.get("strong", "")).lower() == "true"
    if kind == "fresh":
        what, grade = ("fresh low held" if side == "BUY" else "fresh high rejected"), "C"
    else:
        what = ("swept liquidity below" if side == "BUY" else "swept liquidity above") + (" (strong pool)" if strong else "")
        grade = "A" if strong else "B"
    if kind == "fresh" and not cfg.get("lq_trade_fresh", True):
        return {"status": "NO SETUP", "reason": "Fresh low/high signals switched off (lq_trade_fresh: false)"}
    if kind != "fresh" and cfg.get("lq_strong_only") and not strong:
        return {"status": "NO SETUP", "reason": "Only strong sweeps are traded (lq_strong_only: true)"}
    session = in_session(cfg, now)
    t1 = alert.get("target1")
    lvl = alert.get("level")
    return {"status": "SETUP", "side": side, "entry": round(price, 2), "stop": round(stop, 2), "target": None,
            "risk_usd": round(risk_usd, 2), "grade": grade, "session": session,
            "t1": float(t1) if t1 not in (None, "", "null") else None,
            "reason": f"{side} {grade}: {what} at {lvl}, " + (f"{session} session" if session else "outside sessions")
                      + (f", next line {t1}" if t1 not in (None, "", "null") else ""),
            "alert_time": sent.isoformat(), "gbpusd": float(alert.get("gbpusd") or cfg["gbpusd_estimate"])}


def lq_move_stop(cfg, con, trade, new_stop, why, now):
    """Move the open trade's stop (in cTrader too). Only ever tightens it."""
    better = new_stop > trade["stop"] if trade["side"] == "BUY" else new_stop < trade["stop"]
    if not better:
        return False
    bk = broker(cfg) if trade["broker_pos"] else None
    if bk is not None:
        try:
            bk.amend_stop(int(trade["broker_pos"]), new_stop)
        except Exception as exc:
            send_telegram(f"cTrader stop move FAILED ({exc}) - stop left at {trade['stop']}.")
            return False
    con.execute("UPDATE trades SET stop=? WHERE id=?", (round(new_stop, 2), trade["id"]))
    con.commit()
    journal(con, "Pilot", "STOP MOVED", {"reason": why, "stop": new_stop}, now)
    send_telegram(f"{trade['side']} stop moved to {new_stop:.2f} - {why}.")
    return True


def handle_liquidity(alert, cfg, con, now):
    """Reversal off a line (or a fresh low/high that holds) = get in. Same-way signal while in = hold and
    tighten the stop to the new wick. Opposite signal = close and reverse. Breakouts through a line = keep holding."""
    with LOCK:
        key = "lq|" + "|".join(str(alert.get(k, "")) for k in ("type", "side", "time", "price"))
        alert_id = hashlib.sha1(key.encode()).hexdigest()
        try:
            con.execute("INSERT INTO alerts VALUES (?,?)", (alert_id, now.isoformat()))
            con.commit()
        except sqlite3.IntegrityError:
            journal(con, "Scout LQ", "DUPLICATE", {"alert_id": alert_id}, now)
            return {"scout": {"status": "DUPLICATE"}}
        if not lq_mode(cfg):
            journal(con, "Scout LQ", "IGNORED", {"reason": "desk not in LQ mode (entry_mode: LQ in the config)"}, now)
            return {"note": "liquidity alert ignored - desk not in LQ mode"}
        card = lq_card(alert, cfg, now)
        journal(con, "Scout LQ", card["status"], card, now)
        result = {"scout": card, "shield": None, "pilot": None}
        if card["status"] != "SETUP":
            return result
        trade = open_trade(con)
        if trade and trade["side"] == card["side"]:
            lq_move_stop(cfg, con, trade, card["stop"], "new same-way signal, stop tucked under its wick"
                         if card["side"] == "BUY" else "new same-way signal, stop tucked over its wick", now)
            result["note"] = "already in this direction - holding"
            return result
        if trade:
            last = get_state(con, "last_price") or card["entry"]
            status, _ = close_trade(con, cfg, trade, last, "liquidity reversal", now)
            result["closed"] = status
            if status == "OPEN":
                return result
        out = open_new(card, cfg, con, now, result, True, "5m liquidity")
        tid = (out.get("pilot") or {}).get("trade_id")
        if tid:
            set_state(con, "lq_trade", {"id": tid, "t1": card.get("t1"), "be": False})
        return out


def lq_breakeven(cfg, con, trade, high, low, now):
    """Once price reaches the next line, the stop goes to break-even - then it can run through the lines."""
    if not lq_mode(cfg) or not cfg.get("lq_breakeven_at_next_line", True):
        return
    st = get_state(con, "lq_trade") or {}
    if st.get("id") != trade["id"] or st.get("be") or not st.get("t1"):
        return
    reached = high >= st["t1"] if trade["side"] == "BUY" else low <= st["t1"]
    if reached:
        st["be"] = True
        set_state(con, "lq_trade", st)
        lq_move_stop(cfg, con, trade, trade["entry"], f"reached the next line {st['t1']}, stop to break-even", now)



# ---------------------------------------------------------------- ASIA mode (Asia range, 7am edge entry or first break)
def asia_open(cfg, con, now, side, price, st, why):
    hi, lo = st["hi"], st["lo"]
    rng_ = hi - lo
    edge = hi if side == "BUY" else lo
    stop = lo if side == "BUY" else hi
    direction = 1 if side == "BUY" else -1
    tx = cfg.get("asia_target_x", 1.0)
    target = round(edge + direction * float(tx) * rng_, 2) if tx not in (None, "", "none", 0) else None
    risk_usd = (price - stop) * direction
    st["done"] = True
    set_state(con, "asia", st)
    if risk_usd <= 0:
        journal(con, "Scout ASIA", "NO SETUP", {"reason": "price already beyond the stop"}, now)
        return None
    card = {"status": "SETUP", "side": side, "entry": round(price, 2), "stop": round(stop, 2), "target": target,
            "risk_usd": round(risk_usd, 2), "grade": "A", "session": in_session(cfg, now) or "London",
            "reason": f"{side}: {why}. Asia range {lo:.2f}-{hi:.2f} (${rng_:.2f}), stop other side, "
                      f"target {target}, close by {cfg.get('asia_exit', '21:00')}",
            "alert_time": now.isoformat(), "gbpusd": float(cfg["gbpusd_estimate"])}
    journal(con, "Scout ASIA", "SETUP", card, now)
    return open_new(card, cfg, con, now, {"scout": card}, True, "Asia plan")


def asia_tick(tick, cfg, con, now):
    """Builds the Asia range from the 1-minute feed and fires the day's one trade."""
    try:
        bar = parse_time(tick["time"]) - timedelta(minutes=1)
    except Exception:
        bar = now - timedelta(minutes=1)
    bar = bar.astimezone(UK)
    if bar.weekday() >= 5:
        return None
    day, mins = bar.date().isoformat(), bar.hour * 60 + bar.minute
    price, high, low = float(tick["price"]), float(tick.get("high", tick["price"])), float(tick.get("low", tick["price"]))
    a_end = _minutes(cfg.get("asia_end", "07:00"))
    st = get_state(con, "asia") or {}
    if st.get("day") != day:
        st = {"day": day, "hi": None, "lo": None, "first": mins, "bars": 0, "phase": "build", "done": False}
    if mins < a_end:
        st["hi"] = high if st["hi"] is None else max(st["hi"], high)
        st["lo"] = low if st["lo"] is None else min(st["lo"], low)
        st["bars"] += 1
        set_state(con, "asia", st)
        if mins < a_end - 1:
            return None
    if st["phase"] == "build":
        st["phase"] = "armed"
        if st["hi"] is None or st["first"] > 30 or st["bars"] < 300:
            st["done"] = True
            set_state(con, "asia", st)
            send_telegram(f"Asia plan: no trade today - the Asia range is incomplete "
                          f"(prices from {st['first'] // 60:02d}:{st['first'] % 60:02d}, {st['bars']} of 420 minutes).")
            return None
        hi, lo = st["hi"], st["lo"]
        pos = (price - lo) / (hi - lo) if hi > lo else 0.5
        edge = float(cfg.get("asia_edge_pct", 20)) / 100
        set_state(con, "asia", st)
        if open_trade(con) is not None:
            st["done"] = True
            set_state(con, "asia", st)
            send_telegram("Asia plan: a trade is still open from before - no new Asia trade today.")
            return None
        if pos >= 1 - edge:
            send_telegram(f"Asia range {lo:.2f}-{hi:.2f} (${hi - lo:.2f}). Gold at {price:.2f} = top {100 - pos * 100:.0f}% -> BUY now.")
            return asia_open(cfg, con, now, "BUY", price, st, f"7am in the top {edge:.0%} of the Asia range")
        if pos <= edge:
            send_telegram(f"Asia range {lo:.2f}-{hi:.2f} (${hi - lo:.2f}). Gold at {price:.2f} = bottom {pos * 100:.0f}% -> SELL now.")
            return asia_open(cfg, con, now, "SELL", price, st, f"7am in the bottom {edge:.0%} of the Asia range")
        send_telegram(f"Asia range {lo:.2f}-{hi:.2f} (${hi - lo:.2f}). Gold at {price:.2f} ({pos * 100:.0f}% up the range) - "
                      f"waiting for a break: BUY above {hi:.2f}, SELL below {lo:.2f}, until {cfg.get('asia_last_entry', '19:00')}.")
        return None
    if st.get("done") or mins < a_end or mins >= _minutes(cfg.get("asia_last_entry", "19:00")):
        return None
    hi, lo = st["hi"], st["lo"]
    up, down = high > hi, low < lo
    if up and down:
        st["done"] = True
        set_state(con, "asia", st)
        return None
    if up:
        return asia_open(cfg, con, now, "BUY", price, st, "broke the Asia high")
    if down:
        return asia_open(cfg, con, now, "SELL", price, st, "broke the Asia low")
    return None


def handle_tick(tick, cfg, con, now):
    with LOCK:
        price = float(tick["price"])
        high, low = float(tick.get("high", price)), float(tick.get("low", price))
        set_state(con, "last_tick_ts", now.timestamp())
        set_state(con, "last_price", price)
        set_state(con, "feed_warned", False)
        day = uk_day(now)
        mkt = get_state(con, "market_day") or {}
        if mkt.get("day") != day:
            mkt = {"day": day, "open": price, "high": high, "low": low}
        mkt.update(high=max(mkt["high"], high), low=min(mkt["low"], low), last=price)
        set_state(con, "market_day", mkt)
        if asia_mode(cfg):
            opened = asia_tick(tick, cfg, con, now)
            if opened is not None:
                return {"asia": opened}
        trade = open_trade(con)
        if not trade:
            return {"ok": True}
        lq_breakeven(cfg, con, trade, high, low, now)
        trade = open_trade(con)
        if not trade:
            return {"ok": True}
        slip = cfg["slippage_usd_estimate"]
        hit = (low <= trade["stop"]) if trade["side"] == "BUY" else (high >= trade["stop"])
        bk = broker(cfg) if trade["broker_pos"] else None
        if hit and bk is not None:
            try:
                still_open = int(trade["broker_pos"]) in bk.open_positions()
            except Exception as exc:
                journal(con, "Pilot", "CHECK FAILED", {"reason": str(exc)}, now)
                return {"ok": True}
            if still_open:
                return {"ok": True}  # cTrader's own stop hasn't triggered yet
            ex = trade["stop"] - slip if trade["side"] == "BUY" else trade["stop"] + slip
            return {"closed": close_trade(con, cfg, trade, ex, "stop (cTrader)", now, already_closed=True)}
        if trade["side"] == "BUY":
            if low <= trade["stop"]:  # stop first if both touched - worst case
                return {"closed": close_trade(con, cfg, trade, trade["stop"] - slip, "stop", now)}
            if trade["target"] is not None and high >= trade["target"]:
                return {"closed": close_trade(con, cfg, trade, trade["target"], "target", now)}
        else:
            if high >= trade["stop"]:
                return {"closed": close_trade(con, cfg, trade, trade["stop"] + slip, "stop", now)}
            if trade["target"] is not None and low <= trade["target"]:
                return {"closed": close_trade(con, cfg, trade, trade["target"], "target", now)}
        return {"ok": True}


def daily_report(cfg, con, now):
    day = uk_day(now)
    rows = con.execute("SELECT agent, event, detail FROM events WHERE ts LIKE ?", (day[:10] + "%",)).fetchall()
    grades = {"A": 0, "B": 0, "C": 0}
    blocks = []
    for r in rows:
        if r["agent"] == "Scout" and r["event"] == "SETUP":
            grades[json.loads(r["detail"])["grade"]] += 1
        if r["agent"] == "Shield" and r["event"] == "BLOCK":
            blocks.append(json.loads(r["detail"])["reason"])
    closed = today_closed(con, now)
    wins = sum(1 for t in closed if t["pnl_gbp"] > 0)
    mkt = get_state(con, "market_day") or {}
    market = (f"Gold opened {mkt['open']:.2f}, high {mkt['high']:.2f}, low {mkt['low']:.2f}, last {mkt['last']:.2f}."
              if mkt.get("day") == day else "No price data received today.")
    still_open = open_trade(con)
    decision = "No decision needed."
    if not rows:
        decision = "No alerts arrived today - check the TradingView alerts are switched on."
    elif get_state(con, "feed_warned"):
        decision = "The price feed went quiet - check the 1-minute TradingView alert."
    text = (f"BCB Gold Desk - {day} (PAPER)\n{market}\n"
            f"Scout: {sum(grades.values())} setups (A {grades['A']}, B {grades['B']}, C {grades['C']}).\n"
            f"Shield: {len(blocks)} blocked" + (f" - mainly: {max(set(blocks), key=blocks.count)}" if blocks else "") + ".\n"
            f"Pilot: {len(closed)} closed ({wins} won), {'1 open' if still_open else 'none open'}.\n"
            f"Day P&L £{day_pnl(con, now):+.2f}. Balance £{balance(con, cfg):,.2f}.\n"
            f"Decision: {decision}")
    return text


def adopt_open(cfg, con, now):
    """If the ledger was wiped (restart with no storage), pick the desk's own open cTrader trade back up."""
    bk = broker(cfg)
    if bk is None or open_trade(con):
        return None
    try:
        found = bk.desk_positions()
    except Exception as exc:
        print("[adopt] could not check cTrader:", exc)
        return None
    if not found:
        return None
    p = max(found, key=lambda x: x["opened"] or 0)
    gbpusd = cfg.get("gbpusd_estimate", 1.27)
    lots = p["size"] * gbpusd / cfg["oz_per_lot"] if p["spread_bet"] else p["size"]
    stop = float(p["stop"]) if p["stop"] else None
    risk = abs(p["price"] - stop) * lots * cfg["oz_per_lot"] / gbpusd if stop else 0
    opened = datetime.fromtimestamp(p["opened"] / 1000, timezone.utc) if p["opened"] else now
    con.execute(
        "INSERT INTO trades(opened, uk_day, side, entry, stop, target, lots, risk_gbp, status, reason, gbpusd,"
        " broker_pos, volume, confirmed) VALUES (?,?,?,?,?,NULL,?,?, 'OPEN', ?, ?, ?, ?, 1)",
        (opened.isoformat(), uk_day(opened), p["side"], round(p["price"], 2), stop, round(lots, 4), round(risk, 2),
         "picked back up from cTrader after a restart", gbpusd, p["positionId"], p["volume"]))
    con.commit()
    if opened.astimezone(UK).date() < now.astimezone(UK).date():
        set_state(con, "carry_pos", p["positionId"])  # an older trade rides until the next swing flip
    journal(con, "Pilot", "ADOPTED", p, now)
    send_telegram(f"Desk restarted and found its open {p['side']} on cTrader (position {p['positionId']}, "
                  f"{p['size']:g} {'£/pt' if p['spread_bet'] else 'lots'} @ {p['price']}). Managing it again.")
    return p


def sync_closed(cfg, con, now):
    """If the desk's trade was closed in cTrader (by hand, or by the stop), close it in the ledger too."""
    trade = open_trade(con)
    bk = broker(cfg)
    if not trade or bk is None or not trade["broker_pos"]:
        return None
    try:
        still = int(trade["broker_pos"]) in bk.open_positions()
    except Exception as exc:
        print("[sync] could not check cTrader:", exc)
        return None
    if still:
        return None
    last = get_state(con, "last_price") or trade["entry"]
    return close_trade(con, cfg, trade, last, "closed in cTrader", now, already_closed=True)


def watchdog_once(cfg, con, now):
    if now.timestamp() - (get_state(con, "sync_checked") or 0) > 120:
        set_state(con, "sync_checked", now.timestamp())
        with LOCK:
            sync_closed(cfg, con, now)
    if now.timestamp() - (get_state(con, "adopt_checked") or 0) > 600:
        set_state(con, "adopt_checked", now.timestamp())
        with LOCK:
            adopt_open(cfg, con, now)
    with LOCK:
        local = now.astimezone(UK)
        trade = open_trade(con)
        last = get_state(con, "last_price")
        retry_at = get_state(con, "close_retry_at") or 0
        if trade and last and asia_mode(cfg) and local.hour * 60 + local.minute >= _minutes(cfg.get("asia_exit", "21:00")) \
                and now.timestamp() >= retry_at \
                and (not trade["broker_pos"] or trade["broker_pos"] != get_state(con, "carry_pos")):
            close_trade(con, cfg, trade, last, "Asia plan day over", now)
            trade = open_trade(con)
        if trade and last and not four_hour(cfg) and local.hour * 60 + local.minute >= _minutes(cfg["flat_by"]) \
                and now.timestamp() >= retry_at and trade["broker_pos"] != get_state(con, "carry_pos"):
            close_trade(con, cfg, trade, last, "flat by close", now)
        last_tick = get_state(con, "last_tick_ts")
        if in_session(cfg, now) and not get_state(con, "feed_warned"):
            since = max(last_tick or 0, STARTED)  # give a fresh start time to receive its first price
            if now.timestamp() - since > cfg["feed_dead_warn_seconds"]:
                set_state(con, "feed_warned", True)
                journal(con, "Shield", "FEED DEAD", {}, now)
                send_telegram("Price feed has gone quiet - Shield is blocking new trades until it's back.")
        if local.weekday() < 5 and local.strftime("%H:%M") >= cfg["daily_report_time"] \
                and get_state(con, "report_day") != uk_day(now):
            set_state(con, "report_day", uk_day(now))
            send_telegram(daily_report(cfg, con, now))


def watchdog_loop():
    con = db()
    while True:
        try:
            watchdog_once(load_config(), con, datetime.now(timezone.utc))
        except Exception as exc:
            print("[watchdog error]", exc)
        time.sleep(30)


# ---------------------------------------------------------------- web server
class Handler(BaseHTTPRequestHandler):
    con = None

    def _reply(self, code, body):
        data = json.dumps(body, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/ctrader-check"):
            ccfg = load_config()
            bk = CTrader().setup(ccfg)
            seen = [repr(k) for k in os.environ if "CTRADER" in k.upper()]
            try:
                out = bk.check()
            except Exception as exc:
                out = {"ok": False, "error": str(exc)}
            if out.get("ok"):
                sym = out["trading_symbol"]
                ex = bk.size_units(0.27, sym, ccfg.get("gbpusd_estimate", 1.27), ccfg.get("oz_per_lot", 100))
                out["example"] = (f"0.27 lots of exposure = {ex:.2f} {'£ per point stake' if sym.get('spread_bet') else 'lots'}"
                                  f" on {sym['name']}")
            out["variable_names_seen"] = seen or "none containing CTRADER"
            return self._reply(200, out)
        if self.path.startswith("/join"):
            from urllib.parse import urlparse, parse_qs
            q = {k: v[0] for k, v in parse_qs(urlparse(self.path).query).items()}
            secret = os.environ.get("WEBHOOK_SECRET")
            if not secret or q.get("key") != secret:
                return self._reply(403, {"ok": False, "error": "wrong key - use the same secret as TradingView"})
            cfg, now = load_config(), datetime.now(timezone.utc)
            if not four_hour(cfg):
                return self._reply(400, {"ok": False, "error": "join only works in 4H mode (entry_mode: 4H in the config)"})
            side = str(q.get("side", "")).upper()
            try:
                stop = float(q.get("stop", ""))
            except ValueError:
                return self._reply(400, {"ok": False, "error": "add &stop= with the 4H swing price, e.g. &stop=3650"})
            if side not in ("BUY", "SELL"):
                return self._reply(400, {"ok": False, "error": "side must be BUY or SELL"})
            try:
                return self._reply(200, join_now(side, stop, cfg, self.con, now))
            except Exception as exc:
                return self._reply(500, {"ok": False, "error": str(exc)})
        if self.path == "/health":
            return self._reply(200, {"ok": True, "version": VERSION})
        if self.path == "/status":
            cfg = load_config()
            now = datetime.now(timezone.utc)
            with LOCK:
                t = open_trade(self.con)
                last = get_state(self.con, "last_price")
            live = None
            if t and last:
                dirn = 1 if t["side"] == "BUY" else -1
                live = round((last - t["entry"]) * dirn * t["lots"] * cfg["oz_per_lot"] / t["gbpusd"], 2)
            return self._reply(200, {"mode": cfg["mode"], "broker": str(cfg.get("broker", "PAPER")),
                                     "open_trade_pnl_gbp": live, "last_price": last,
                                     "balance_gbp": balance(self.con, cfg),
                                     "day_pnl_gbp": day_pnl(self.con, now),
                                     "open_trade": dict(t) if t else None,
                                     "stopped_today": stopped_today(self.con, now),
                                     "entry_mode": entry_mode(cfg), "asia": get_state(self.con, "asia")})
        if self.path.startswith("/events"):
            with LOCK:
                rows = self.con.execute(
                    "SELECT ts, agent, event, detail FROM events ORDER BY id DESC LIMIT 50").fetchall()
                last_tick = get_state(self.con, "last_tick_ts")
                last_price = get_state(self.con, "last_price")
            out = []
            for r in rows:
                d = json.loads(r["detail"] or "{}")
                why = d.get("reason") or d.get("why") or d.get("result") or ""
                uk = datetime.fromisoformat(r["ts"]).astimezone(UK).strftime("%a %H:%M")
                out.append(f"{uk}  {r['agent']}: {r['event']}  {why}".rstrip())
            age = (f"{int(time.time() - last_tick)}s ago at {last_price}" if last_tick else "never")
            text = (f"BCB Gold Desk {VERSION}\nLast price received: {age}\n"
                    f"Alerts/events (newest first):\n" + ("\n".join(out) or "none yet"))
            data = text.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        self._reply(404, {"error": "not found"})

    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            return self._reply(400, {"error": "body must be JSON"})
        secret = os.environ.get("WEBHOOK_SECRET")
        if not secret or payload.get("secret") != secret:
            journal(self.con, "Desk", "BAD SECRET", {"reason": f"{self.path} - secret in TradingView doesn't match Railway"},
                    datetime.now(timezone.utc))
            return self._reply(403, {"error": "bad secret"})
        cfg, now = load_config(), datetime.now(timezone.utc)
        try:
            if self.path == "/alert":
                return self._reply(200, handle_alert(payload, cfg, self.con, now, tf="15"))
            if self.path == "/alert30":
                return self._reply(200, handle_alert(payload, cfg, self.con, now, tf="30"))
            if self.path == "/alert4h":
                return self._reply(200, handle_alert(payload, cfg, self.con, now, tf="240"))
            if self.path == "/alert5":
                return self._reply(200, handle_alert(payload, cfg, self.con, now, tf="5"))
            if self.path == "/liquidity":
                return self._reply(200, handle_liquidity(payload, cfg, self.con, now))
            if self.path == "/tick":
                return self._reply(200, handle_tick(payload, cfg, self.con, now))
        except Exception as exc:
            journal(self.con, "Desk", "ERROR", {"path": self.path, "error": str(exc)}, now)
            send_telegram(f"Desk error on {self.path}: {exc}")
            return self._reply(500, {"error": str(exc)})
        self._reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


def main():
    Handler.con = db()
    threading.Thread(target=watchdog_loop, daemon=True).start()
    port = int(os.environ.get("PORT", 8080))
    print(f"BCB Gold Desk {VERSION} listening on {port}")
    _c = load_config()
    send_telegram(f"BCB Gold Desk {VERSION} started ("
                  + (f"cTrader demo, {_c.get('ctrader_symbol') or 'XAUUSD_SB'}" if str(_c.get('broker', '')).upper() == 'CTRADER'
                     else "PAPER") + ").")
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
