from __future__ import annotations
import json
import logging
import os
import queue
import signal
import sys
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, asdict
from datetime import datetime
from pathlib import Path
from statistics import median
from typing import Optional
from zoneinfo import ZoneInfo
import requests
import websocket
ORIGINAL_50 = [
  "SOLUSDT", "BTCUSDT", "ETHUSDT", "XRPUSDT", "BNBUSDT",
  "DOGEUSDT", "AVAXUSDT", "SUIUSDT", "LINKUSDT", "ADAUSDT",
  "NEARUSDT", "UNIUSDT", "LTCUSDT", "DOTUSDT", "APTUSDT",
  "ARBUSDT", "OPUSDT", "INJUSDT", "RENDERUSDT", "1000PEPEUSDT",
  "FILUSDT", "ETCUSDT", "AAVEUSDT", "TIAUSDT", "SEIUSDT",
  "HBARUSDT", "XLMUSDT", "TRXUSDT", "ONDOUSDT", "ENAUSDT",
  "WIFUSDT", "TAOUSDT", "1000SHIBUSDT", "1000BONKUSDT", "WLDUSDT",
  "FETUSDT", "ATOMUSDT", "BCHUSDT", "JUPUSDT", "PENDLEUSDT",
  "HYPEUSDT", "ZECUSDT", "XTZUSDT", "CRVUSDT", "STXUSDT",
  "ICPUSDT", "SANDUSDT", "POLUSDT", "ALGOUSDT", "LDOUSDT",
]
ADDED_10 = [
  "GALAUSDT", "RUNEUSDT", "JASMYUSDT", "ARUSDT", "APEUSDT",
  "CHZUSDT", "AXSUSDT", "EIGENUSDT", "PYTHUSDT", "WUSDT",
]
SYMBOLS = ORIGINAL_50 + ADDED_10
assert len(SYMBOLS) == 60 and len(set(SYMBOLS)) == 60
BOT_NAME = "MOMENTUM 4H 60"
BOT_VERSION = "1.13"
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
ATR_PERIOD = 14
REJECTION_LOOKBACK_4H = 6
REJECTION_LOOKBACK_1H = 24
REJECTION_WICK_BODY_4H = 2.0
REJECTION_WICK_BODY_1H = 3.0
REJECTION_OPPOSITE_WICK_MAX = 0.05
REJECTION_VOLUME_MIN = 1.20
REJECTION_LOOKBACK_15M = 96
REJECTION_WICK_BODY_15M = 4.0
REJECTION_VOLUME_MIN_15M = 1.50
REJECTION_CONFIRM_BODY_15M = 0.70
REJECTION_CONFIRM_WICK_MAX_15M = 0.15
REJECTION_DOUBLE_BODY_15M = 0.50
REJECTION_DOUBLE_WICK_15M = 0.30
REJECTION_DOUBLE_OPPOSITE_WICK_15M = 0.05
REJECTION_CONFIRM_BARS_4H = 2
REJECTION_CONFIRM_BARS_1H = 1
REJECTION_MAX_CONFIRM_BARS = 4
REJECTION_CONFIG_A_MAX_CONFIRM_BARS_1H = 2
REJECTION_ATR_PERIOD = 14
REJECTION_SL_ATR = 1.0
REJECTION_TAKE_PROFITS_PERCENT = (0.005, 0.01, 0.015)
REJECTION_MODE = "PRICE REJECTION"
HISTORY_LIMIT = 420
FIFTEEN_MIN_MS = 15 * 60 * 1000
ONE_HOUR_MS = 60 * 60 * 1000
FOUR_HOURS_MS = 4 * ONE_HOUR_MS
EVENT_LOOP_POLL_SECONDS = 0.10
EVENT_DEBOUNCE_SECONDS = 2.0
EVENT_MAX_RETRY_SECONDS = 40.0
REST_MIN_GAP_SECONDS = 0.14
REST_FALLBACK_AFTER_CLOSE_SECONDS = 12.0
REST_FALLBACK_RETRY_SECONDS = 180.0
REST_HISTORY_LIMIT = 420
REST_TIMEOUT = 18
BASE_HTTP = "https://fapi.binance.com"
BASE_WS = "wss://fstream.binance.com/market/stream?streams="
STATE_PATH = Path(os.getenv("STATE_FILE", "/tmp/momentum_4h_60_state.json"))
ROME = ZoneInfo("Europe/Rome")
logging.basicConfig(
  level=os.getenv("LOG_LEVEL", "INFO").upper(),
  format="%(asctime)s %(levelname)s %(message)s",
  stream=sys.stdout,
)
log = logging.getLogger(BOT_NAME)
def now_ms() -> int:
  return int(time.time() * 1000)
def price_string(value: float) -> str:
  if value >= 1000:
    digits = 2
  elif value >= 1:
    digits = 4
  elif value >= 0.01:
    digits = 6
  else:
    digits = 8
  return f"{value:.{digits}f}"
def is_bull(c: dict) -> bool:
  return c["c"] > c["o"]
def is_bear(c: dict) -> bool:
  return c["c"] < c["o"]
def ratios(c: dict) -> Optional[tuple[float, float, float]]:
  span = c["h"] - c["l"]
  if span <= 0:
    return None
  body = abs(c["c"] - c["o"]) / span
  upper = max(0.0, c["h"] - max(c["o"], c["c"])) / span
  lower = max(0.0, min(c["o"], c["c"]) - c["l"]) / span
  return body, upper, lower
def average_true_range(candles: list[dict], count: int = ATR_PERIOD) -> Optional[float]:
  if len(candles) < count + 1:
    return None
  chosen = candles[-(count + 1):]
  tr = []
  for prev, current in zip(chosen[:-1], chosen[1:]):
    tr.append(max(current["h"] - current["l"],
           abs(current["h"] - prev["c"]),
           abs(current["l"] - prev["c"])))
  value = sum(tr) / len(tr)
  return value if value > 0 else None
def aggregate_closed(candles_15m: list[dict], period_ms: int) -> list[dict]:
  count = period_ms // FIFTEEN_MIN_MS
  groups: dict[int, list[dict]] = defaultdict(list)
  for c in candles_15m:
    groups[(c["t"] // period_ms) * period_ms].append(c)
  result = []
  for start, bars in sorted(groups.items()):
    bars.sort(key=lambda b: b["t"])
    if len(bars) != count or any(b["t"] != start + i * FIFTEEN_MIN_MS
                   for i, b in enumerate(bars)):
      continue
    result.append({
      "t": start, "o": bars[0]["o"],
      "h": max(b["h"] for b in bars),
      "l": min(b["l"] for b in bars),
      "c": bars[-1]["c"], "v": sum(b["v"] for b in bars),
    })
  return result
@dataclass
class RejectionSetup:
  symbol: str
  direction: str
  timeframe: str
  macro_open_ms: int
  macro_close_ms: int
  level: float
  rejection_price: float
  atr: float
  sl: float
  @property
  def key(self) -> str:
    return f"REJECTION:{self.timeframe}:{self.symbol}:{self.macro_close_ms}"
def detect_price_rejection(symbol: str, candles: list[dict], close_time: int,
             timeframe: str) -> Optional[RejectionSetup]:
  if timeframe == "4H":
    period, lookback, wick_multiple = (FOUR_HOURS_MS, REJECTION_LOOKBACK_4H,
                     REJECTION_WICK_BODY_4H)
  elif timeframe == "1H":
    period, lookback, wick_multiple = (ONE_HOUR_MS, REJECTION_LOOKBACK_1H,
                     REJECTION_WICK_BODY_1H)
  elif timeframe == "15M":
    period, lookback, wick_multiple = (FIFTEEN_MIN_MS, REJECTION_LOOKBACK_15M,
                     REJECTION_WICK_BODY_15M)
  else:
    return None
  if symbol not in SYMBOLS or close_time % period:
    return None
  source = candles if timeframe == "15M" else aggregate_closed(candles, period)
  macro = [b for b in source
      if b["t"] + period <= close_time]
  required = max(lookback, REJECTION_ATR_PERIOD + 1, 20) + 1
  if len(macro) < required:
    return None
  macro = macro[-required:]
  if (macro[-1]["t"] + period != close_time
      or any(b["t"] != a["t"] + period for a, b in zip(macro, macro[1:]))):
    return None
  bar, prior = macro[-1], macro[:-1]
  base = median(float(b["v"]) for b in prior[-20:])
  volume_min = REJECTION_VOLUME_MIN_15M if timeframe == "15M" else REJECTION_VOLUME_MIN
  if base <= 0 or float(bar["v"]) / base < volume_min:
    return None
  parts = ratios(bar)
  if parts is None:
    return None
  body, upper, lower = parts
  if body <= 0:
    return None
  levels = prior[-lookback:]
  top = max(b["h"] for b in levels)
  bottom = min(b["l"] for b in levels)
  eps = 1e-8
  if (is_bull(bar) and upper + eps >= wick_multiple * body
      and lower <= REJECTION_OPPOSITE_WICK_MAX + eps and bar["h"] >= top):
    direction, level, extreme = "SHORT", top, float(bar["h"])
  elif (is_bear(bar) and lower + eps >= wick_multiple * body
     and upper <= REJECTION_OPPOSITE_WICK_MAX + eps and bar["l"] <= bottom):
    direction, level, extreme = "LONG", bottom, float(bar["l"])
  else:
    return None
  atr = average_true_range(prior, REJECTION_ATR_PERIOD)
  if atr is None:
    return None
  sl = extreme + REJECTION_SL_ATR * atr if direction == "SHORT" else extreme - REJECTION_SL_ATR * atr
  if sl <= 0:
    return None
  return RejectionSetup(symbol, direction, timeframe, bar["t"], close_time,
             level, extreme, atr, sl)
def rejection_confirmation_window(timeframe: str) -> int:
  if timeframe == "15M":
    return FIFTEEN_MIN_MS
  count = REJECTION_CONFIG_A_MAX_CONFIRM_BARS_1H if timeframe == "1H" else REJECTION_MAX_CONFIRM_BARS
  return count * FIFTEEN_MIN_MS

def rejection_same_episode(a: RejectionSetup, b: RejectionSetup) -> bool:
  window = REJECTION_MAX_CONFIRM_BARS * FIFTEEN_MIN_MS
  return (a.symbol == b.symbol and a.direction == b.direction
      and a.timeframe != b.timeframe
      and a.macro_open_ms < b.macro_close_ms + window
      and b.macro_open_ms < a.macro_close_ms + window)
def rejection_duplicate(setup: RejectionSetup, sent: RejectionSetup) -> bool:
  # M15 non puo' sopprimere un successivo segnale 4H/1H.
  return sent.timeframe != "15M" and rejection_same_episode(setup, sent)

def evaluate_m15_confirmation(setup: RejectionSetup, candles: list[dict],
                 close_time: int) -> Optional[tuple[float, float]]:
  if (close_time != setup.macro_close_ms + FIFTEEN_MIN_MS or len(candles) < 2
      or candles[-2]["t"] != setup.macro_open_ms
      or candles[-1]["t"] != setup.macro_close_ms):
    return None
  rejection, confirmation = candles[-2:]
  parts = ratios(confirmation)
  if parts is None:
    return None
  body, upper, lower = parts
  long = setup.direction == "LONG"
  if not (is_bull(confirmation) if long else is_bear(confirmation)):
    return None
  eps = 1e-8
  price_eps = 1e-12 * max(abs(rejection["o"]), abs(rejection["c"]),
                            abs(confirmation["o"]), abs(confirmation["c"]))
  if abs(confirmation["c"] - confirmation["o"]) + price_eps < abs(rejection["c"] - rejection["o"]):
    return None
  if long and confirmation["c"] + price_eps < rejection["o"]:
    return None
  if not long and confirmation["c"] - price_eps > rejection["o"]:
    return None
  favorable, contrary = (lower, upper) if long else (upper, lower)
  violates = (confirmation["l"] < setup.rejection_price if long
              else confirmation["h"] > setup.rejection_price)
  classic = (body + eps >= REJECTION_CONFIRM_BODY_15M
             and upper <= REJECTION_CONFIRM_WICK_MAX_15M + eps
             and lower <= REJECTION_CONFIRM_WICK_MAX_15M + eps
             and not violates)
  double = (body + eps >= REJECTION_DOUBLE_BODY_15M
            and favorable + eps >= REJECTION_DOUBLE_WICK_15M
            and contrary <= REJECTION_DOUBLE_OPPOSITE_WICK_15M + eps)
  if not (classic or double):
    return None
  extreme = (min(setup.rejection_price, confirmation["l"]) if long
             else max(setup.rejection_price, confirmation["h"]))
  sl = extreme - REJECTION_SL_ATR * setup.atr if long else extreme + REJECTION_SL_ATR * setup.atr
  if sl <= 0:
    return None
  return float(confirmation["c"]), sl

def evaluate_price_rejection(setup: RejectionSetup, candles: list[dict],
              close_time: int) -> Optional[dict]:
  elapsed = close_time - setup.macro_close_ms
  if not (0 < elapsed <= rejection_confirmation_window(setup.timeframe)):
    return None
  count = REJECTION_CONFIRM_BARS_4H if setup.timeframe == "4H" else REJECTION_CONFIRM_BARS_1H
  recent = candles[-count:]
  if (len(recent) != count or recent[-1]["t"] + FIFTEEN_MIN_MS != close_time
      or recent[0]["t"] < setup.macro_close_ms
      or any(b["t"] != a["t"] + FIFTEEN_MIN_MS for a, b in zip(recent, recent[1:]))):
    return None
  directional = is_bull if setup.direction == "LONG" else is_bear
  if not all(directional(b) for b in recent):
    return None
  # Solo CONFIG A 1H: la seconda M15 deve avere un corpo almeno al 50%
  # del proprio range e recuperare per intero il corpo della prima, se contraria.
  if setup.timeframe == "1H" and elapsed == 2 * FIFTEEN_MIN_MS:
    if len(candles) < 2 or candles[-2]["t"] != setup.macro_close_ms:
      return None
    first, second = candles[-2:]
    parts = ratios(second)
    if parts is None or parts[0] + 1e-8 < 0.50:
      return None
    opposite = is_bear if setup.direction == "LONG" else is_bull
    if opposite(first):
      first_body = abs(first["c"] - first["o"])
      second_body = abs(second["c"] - second["o"])
      eps = 1e-12 * max(abs(first["o"]), abs(first["c"]), abs(second["o"]), abs(second["c"]))
      if second_body + eps < first_body:
        return None
      if setup.direction == "LONG" and second["c"] + eps < first["o"]:
        return None
      if setup.direction == "SHORT" and second["c"] - eps > first["o"]:
        return None
  entry = float(recent[-1]["c"])
  sl = setup.sl
  if setup.timeframe == "15M":
    result = evaluate_m15_confirmation(setup, candles, close_time)
    if result is None:
      return None
    entry, sl = result
  sign = 1 if setup.direction == "LONG" else -1
  if entry <= 0 or sign * (entry - sl) <= 0:
    return None
  targets = [entry * (1 + sign * p) for p in REJECTION_TAKE_PROFITS_PERCENT]
  payload = {
    "symbol": setup.symbol, "direction": setup.direction,
    "timeframe": setup.timeframe, "mode": REJECTION_MODE,
    "entry": entry, "sl": sl,
    "tp1": targets[0], "tp2": targets[1], "tp3": targets[2],
    "level": setup.level, "rejection_price": setup.rejection_price,
    "atr": setup.atr, "confirm_bars": count,
    "confirm_time": close_time, "rejection_time": setup.macro_close_ms,
  }
  return payload
def load_state() -> dict:
  try:
    data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    return data if isinstance(data, dict) else {}
  except (OSError, ValueError):
    return {}
def save_state(data: dict) -> None:
  try:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, STATE_PATH)
  except OSError as exc:
    log.error("Impossibile salvare stato: %s", exc)
def telegram_send(message: str, *, tries: int = 3) -> bool:
  if not TOKEN or not CHAT_ID:
    log.warning("Telegram non configurato: TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID mancanti")
    return False
  url = f"https://api.telegram.org/bot{TOKEN}/sendMessage"
  for i in range(tries):
    try:
      response = requests.post(url, data={"chat_id": CHAT_ID, "text": message}, timeout=15)
      if response.status_code == 429:
        try:
          pause = min(30, int(response.json().get("parameters", {}).get("retry_after", 2)))
        except Exception:
          pause = 3
        time.sleep(pause)
        continue
      response.raise_for_status()
      if response.json().get("ok"):
        return True
      log.error("Telegram rifiuta il messaggio: %s", response.text[:150])
    except (requests.RequestException, ValueError) as exc:
      log.warning("Invio Telegram fallito (%s/%s): %s", i + 1, tries, type(exc).__name__)
    if i + 1 < tries:
      time.sleep(2 * (i + 1))
  return False
def format_signal(s: dict) -> str:
  emoji = "🟢" if s["direction"] == "LONG" else "🔴"
  sym = s["symbol"].removesuffix("USDT") + "/USDT"
  when = datetime.fromtimestamp(s["confirm_time"] / 1000, ROME).strftime("%d/%m/%Y %H:%M")
  tf = s.get("timeframe", "4H")
  if s.get("mode") == REJECTION_MODE:
    return (
      f"{emoji} {s['direction']} | {sym} | {tf}\n\n"
      f"Entry: {price_string(s['entry'])}\n"
      f"Stop Loss: {price_string(s['sl'])}\n"
      f"TP1: {price_string(s['tp1'])}\n"
      f"TP2: {price_string(s['tp2'])}\n"
      f"TP3: {price_string(s['tp3'])}\n\n"
      f"Orario: {when} (Roma)\n"
      "SOLO SEGNALE - nessun ordine automatico"
    )
  raise ValueError("Modalita non supportata: solo PRICE REJECTION")
class BinanceREST:
  def __init__(self) -> None:
    self.lock = threading.Lock()
    self.last = 0.0
  def get(self, path: str, params: Optional[dict] = None) -> dict | list:
    for attempt in range(4):
      with self.lock:
        pause = REST_MIN_GAP_SECONDS - (time.monotonic() - self.last)
        if pause > 0:
          time.sleep(pause)
        self.last = time.monotonic()
      try:
        resp = requests.get(BASE_HTTP + path, params=params, timeout=REST_TIMEOUT)
        if resp.status_code in (418, 429, 500, 502, 503, 504):
          log.warning("Binance REST status %s (%s)", resp.status_code, path)
          if resp.status_code == 418:
            raise RuntimeError("IP Binance bloccato temporaneamente (HTTP 418)")
          time.sleep(min(12, 2 ** (attempt + 1)))
          continue
        resp.raise_for_status()
        return resp.json()
      except requests.RequestException as exc:
        log.warning("REST %s fallito: %s", path, exc)
        if attempt < 3:
          time.sleep(min(12, 2 ** (attempt + 1)))
    raise RuntimeError(f"REST Binance non disponibile: {path}")
  def active_perpetuals(self) -> set[str]:
    result = self.get("/fapi/v1/exchangeInfo")
    return {
      s["symbol"] for s in result["symbols"]
      if s.get("status") == "TRADING" and s.get("quoteAsset") == "USDT"
      and s.get("contractType") == "PERPETUAL"
    }
  def recent_bars(self, symbol: str, limit: int) -> list[dict]:
    rows = self.get("/fapi/v1/klines", {"symbol": symbol, "interval": "15m", "limit": limit})
    current_ms = now_ms()
    return [{
      "t": int(c[0]), "o": float(c[1]), "h": float(c[2]),
      "l": float(c[3]), "c": float(c[4]), "v": float(c[5]),
    } for c in rows if int(c[0]) + FIFTEEN_MIN_MS <= current_ms]
class SignalEngine:
  def __init__(self) -> None:
    self.rest = BinanceREST()
    self.running = threading.Event()
    self.running.set()
    self.lock = threading.RLock()
    self.active_symbols: list[str] = []
    self.bars: dict[str, dict[int, dict]] = {}
    self.last_processed: dict[str, int] = {}
    self.checked_1h: dict[str, int] = {}
    self.checked_15m: dict[str, int] = {}
    self.checked_4h: dict[str, int] = {}
    self.scan_errors = 0
    self.pending: dict[str, tuple[int, float, float]] = {}
    self.events: queue.Queue[tuple[str, dict]] = queue.Queue(maxsize=4096)
    self.state = load_state()
    self.rejection_setups: dict[str, RejectionSetup] = {}
    self.rejection_sent: dict[str, RejectionSetup] = {}
    # Migrazione: non riattivare setup o messaggi B di versioni precedenti.
    migrated = "config_b_rules_version" in self.state
    for field, destination in (("rejection_setups", self.rejection_setups),
                 ("rejection_sent", self.rejection_sent)):
      raw = self.state.get(field, {})
      if not isinstance(raw, dict):
        continue
      for key, value in raw.items():
        try:
          value = dict(value)
          if value.pop("config_b", False):
            migrated = True
            continue
          setup = RejectionSetup(**value)
          if (setup.key == key and setup.symbol in SYMBOLS
              and setup.timeframe in {"4H", "1H", "15M"}
              and setup.direction in {"LONG", "SHORT"}):
            destination[key] = setup
        except (TypeError, ValueError):
          log.warning("Stato PRICE REJECTION non valido: %s", key)
    self.sent = set(self.state.get("sent", []))
    self.sent_slots: set[str] = set(self.state.get("sent_slots", []))
    self.outbox: dict[str, dict] = dict(self.state.get("outbox", {}))
    rank = {"4H": 0, "1H": 1, "15M": 2}
    selected: dict[str, tuple[str, dict]] = {}
    discarded_b_slots: set[str] = set()
    for old_key, payload in self.outbox.items():
      if not isinstance(payload, dict):
        continue
      tf = payload.get("timeframe", "4H")
      if tf not in rank or not {"symbol", "confirm_time"}.issubset(payload):
        continue
      if payload.get("mode") != REJECTION_MODE:
        continue
      slot = f"{payload['confirm_time']}:{payload['symbol']}"
      if payload.get("config_b", False):
        # Un segnale B della vecchia logica ancora in coda non va inviato.
        self.sent.discard(old_key)
        self.rejection_sent.pop(old_key, None)
        discarded_b_slots.add(slot)
        continue
      prior = selected.get(slot)
      priority = rank[tf]
      if prior is None or priority < rank[prior[1].get("timeframe", "4H")]:
        selected[slot] = (old_key, payload)
    cleaned = {key: data for key, data in selected.values()}
    if len(cleaned) < len(self.outbox):
      log.info("Coda ripulita: %d segnali duplicati/non PRICE REJECTION rimossi",
          len(self.outbox) - len(cleaned))
    self.outbox = cleaned
    self.sent_slots.difference_update(discarded_b_slots - set(selected))
    self.sent_slots.update(selected)
    self.ws_last_message = 0.0
    self.ws = None
    self.last_recovery = defaultdict(float)
    if migrated or len(cleaned) < len(self.state.get("outbox", {})) or any(
        field in self.state for field in ("m15_last_signal_bar", "m15_setup_strategy_version", "m15_setups")):
      self.persist()
  def persist(self) -> None:
    recent = sorted(self.sent)[-5000:]
    self.state["sent"] = recent
    self.state["sent_slots"] = sorted(self.sent_slots)[-5000:]
    for field in ("m15_last_signal_bar", "m15_setup_strategy_version", "m15_setups"):
      self.state.pop(field, None)
    self.state["rejection_setups"] = {k: asdict(v) for k, v in self.rejection_setups.items()}
    self.state["rejection_sent"] = {k: asdict(v) for k, v in self.rejection_sent.items()}
    self.state["outbox"] = self.outbox
    self.state.pop("config_b_rules_version", None)
    save_state(self.state)
  def enqueue_unique(self, key: str, payload: dict) -> bool:
    slot = f"{payload['confirm_time']}:{payload['symbol']}"
    if slot in self.sent_slots:
      log.info("DUPLICATO SOPPRESSO %s %s: esiste gia' segnale alle %s",
          payload["symbol"], payload.get("timeframe", "4H"), payload["confirm_time"])
      return False
    if key in self.sent:
      return False
    self.sent.add(key)
    self.sent_slots.add(slot)
    self.outbox[key] = payload
    self.persist()
    return True
  def initialize(self) -> None:
    tradable = self.rest.active_perpetuals()
    self.active_symbols = [s for s in SYMBOLS if s in tradable]
    missing = [s for s in SYMBOLS if s not in tradable]
    if missing:
      log.warning("NON disponibili su Binance futures USDT: %s", ", ".join(missing))
    if not self.active_symbols:
      raise RuntimeError("Nessuna coppia Binance futures disponibile")
    log.info("Avvio raccolta dati: %s/%s coppie disponibili", len(self.active_symbols), len(SYMBOLS))
    for index, sym in enumerate(self.active_symbols, 1):
      try:
        loaded = self.rest.recent_bars(sym, REST_HISTORY_LIMIT)
        if len(aggregate_closed(loaded, FOUR_HOURS_MS)) < max(
            REJECTION_LOOKBACK_4H, REJECTION_ATR_PERIOD + 1, 20) + 1:
          log.warning("Storico 4H insufficiente per PRICE REJECTION %s: %s barre M15", sym, len(loaded))
        with self.lock:
          self.bars[sym] = {bar["t"]: bar for bar in loaded[-HISTORY_LIMIT:]}
          if loaded:
            self.last_processed[sym] = loaded[-1]["t"]
      except Exception as exc:
        log.error("Inizializzazione %s fallita: %s", sym, exc)
        with self.lock:
          self.bars[sym] = {}
      if index % 10 == 0:
        log.info("Storico pronto per %d/%d coppie", index, len(self.active_symbols))
    status = (
      f"🟢 {BOT_NAME} V{BOT_VERSION} AVVIATO [SIMULAZIONE]\n"
      f"{len(self.active_symbols)}/{len(SYMBOLS)} crypto USDT perpetual | SOLO PRICE REJECTION 4H/1H/15M\n"
      "PRICE REJECTION 4H: wick rifiuto >=2x corpo; opposta <=5% range; livello 24h (6 barre)\n"
      "PRICE REJECTION 1H: wick rifiuto >=3x corpo; opposta <=5% range; livello 24h (24 barre)\n"
      "PRICE REJECTION 15M: wick rifiuto >=4x corpo; opposta <=5% range; livello 24h (96 barre)\n"
      f"REJECTION volume 4H/1H >={REJECTION_VOLUME_MIN:.2f}x; 15M >={REJECTION_VOLUME_MIN_15M:.2f}x mediana delle 20 precedenti\n"
      "REJECTION SHORT macro verde / LONG macro rossa; conferma M15 4H=2 consecutive, 1H=1\n"
      f"REJECTION attesa max: 1H={REJECTION_CONFIG_A_MAX_CONFIRM_BARS_1H} M15; 4H={REJECTION_MAX_CONFIRM_BARS} M15; 15M=1 M15\n"
      "REJECTION 15M: conferma classica corpo >=70%, ciascuna wick <=15%, senza violare estremo; doppio rifiuto corpo >=50%, wick favorevole >=30%, contraria <=5%; recupero integrale del corpo di rifiuto\n"
      "REJECTION 15M: doppio rifiuto puo' superare estremo; SL oltre estremo delle due candele +/-1 ATR15 precedente\n"
      "CONFIG A 1H: seconda M15 corpo >=50% range; se prima contraria, corpo >= corpo precedente e chiusura a recupero integrale del corpo\n"
      "REJECTION SL estremo wick +/-1 ATR14 macro; TP 0.50% / 1.00% / 1.50% dall'Entry\n"
      "REJECTION ANTIDUPLICATI: 4H > 1H > 15M; M15 non blocca setup macro successivi\n"
      "ANTIDUPLICATI: una notifica per coppia e chiusura 15m"
    )
    log.info("%s", status)
  def recent(self, symbol: str) -> list[dict]:
    return [v for _, v in sorted(self.bars.get(symbol, {}).items())]
  def merge(self, symbol: str, additions: list[dict]) -> None:
    bucket = self.bars.setdefault(symbol, {})
    for c in additions:
      bucket[c["t"]] = c
    if len(bucket) > HISTORY_LIMIT:
      for old in sorted(bucket)[:-HISTORY_LIMIT]:
        bucket.pop(old, None)
  def websocket_loop(self) -> None:
    retry = 1
    while self.running.is_set():
      streams = "/".join(s.lower() + "@kline_15m" for s in self.active_symbols)
      url = BASE_WS + streams
      def on_open(_ws):
        nonlocal retry
        retry = 1
        self.ws_last_message = time.monotonic()
        log.info("WebSocket Binance connesso: %s stream 15m", len(self.active_symbols))
      def on_message(_ws, raw):
        self.ws_last_message = time.monotonic()
        try:
          event = json.loads(raw)
          data = event.get("data", event)
          if data.get("e") != "kline":
            return
          k = data["k"]
          if k.get("i") != "15m" or not k.get("x"):
            return
          sym = data.get("s", k.get("s", ""))
          if sym not in self.active_symbols:
            return
          bar = {
            "t": int(k["t"]), "o": float(k["o"]),
            "h": float(k["h"]), "l": float(k["l"]),
            "c": float(k["c"]), "v": float(k["v"]),
          }
          try:
            self.events.put_nowait((sym, bar))
          except queue.Full:
            log.error("Coda eventi piena: %s, necessaria ottimizzazione", sym)
        except (KeyError, ValueError, TypeError, json.JSONDecodeError) as exc:
          log.warning("Evento WS non valido: %s", exc)
      def on_error(_ws, error):
        log.warning("WebSocket errore: %s", error)
      def on_close(_ws, code, message):
        log.warning("WebSocket chiuso: %s %s", code, message)
      try:
        self.ws = websocket.WebSocketApp(
          url, on_open=on_open, on_message=on_message,
          on_error=on_error, on_close=on_close,
        )
        self.ws.run_forever(ping_interval=180, ping_timeout=30)
      except Exception as exc:
        log.warning("WebSocket riavvio: %s", exc)
      if self.running.is_set():
        time.sleep(retry)
        retry = min(retry * 2, 30)
  def fallback_loop(self) -> None:
    while self.running.is_set():
      t = now_ms()
      current_bar_t = (t // FIFTEEN_MIN_MS) * FIFTEEN_MIN_MS
      previous_start = current_bar_t - FIFTEEN_MIN_MS
      if t - current_bar_t >= REST_FALLBACK_AFTER_CLOSE_SECONDS * 1000:
        for sym in self.active_symbols:
          if not self.running.is_set():
            break
          with self.lock:
            has_closed = previous_start in self.bars.get(sym, {})
          if has_closed:
            continue
          if time.monotonic() - self.last_recovery[sym] < REST_FALLBACK_RETRY_SECONDS:
            continue
          self.last_recovery[sym] = time.monotonic()
          try:
            recent = self.rest.recent_bars(sym, 8)
            if not recent:
              continue
            with self.lock:
              prior = set(self.bars.get(sym, {}))
              self.merge(sym, recent)
            for bar in recent:
              if bar["t"] not in prior and bar["t"] >= previous_start - FIFTEEN_MIN_MS:
                self.schedule(sym, bar["t"])
          except Exception as exc:
            log.warning("Fallback REST %s: %s", sym, exc)
      time.sleep(4)
  def schedule(self, symbol: str, bar_t: int) -> None:
    with self.lock:
      if bar_t <= self.last_processed.get(symbol, -1):
        return
      current = self.pending.get(symbol)
      if current is None or bar_t > current[0]:
        self.pending[symbol] = (
          bar_t, time.monotonic() + EVENT_DEBOUNCE_SECONDS,
          time.monotonic() + EVENT_MAX_RETRY_SECONDS,
        )
  def apply_new_close(self, sym: str, bar: dict) -> None:
    with self.lock:
      self.merge(sym, [bar])
    self.schedule(sym, bar["t"])
  def process_rejection(self, symbol: str, bar_t: int, timeframe: str) -> None:
    close_t = bar_t + FIFTEEN_MIN_MS
    window = rejection_confirmation_window(timeframe)
    period = {"4H": FOUR_HOURS_MS, "1H": ONE_HOUR_MS, "15M": FIFTEEN_MIN_MS}[timeframe]
    with self.lock:
      history = self.recent(symbol)
      if not history or history[-1]["t"] != bar_t:
        return
      changed = False
      if timeframe == "4H" and close_t % ONE_HOUR_MS == 0:
        for key, old in list(self.rejection_sent.items()):
          if close_t - old.macro_close_ms > 48 * ONE_HOUR_MS:
            self.rejection_sent.pop(key, None)
            changed = True
      for key, old in list(self.rejection_setups.items()):
        if (old.symbol == symbol and old.timeframe == timeframe
            and close_t > old.macro_close_ms + window):
          self.rejection_setups.pop(key, None)
          changed = True
          log.info("PRICE REJECTION %s SCADUTO %s", timeframe, symbol)
      if close_t % period == 0:
        candidate = detect_price_rejection(symbol, history, close_t, timeframe)
        if (candidate and candidate.key not in self.rejection_setups
            and candidate.key not in self.sent
            and not any(rejection_duplicate(candidate, sent)
                  for sent in self.rejection_sent.values())):
          self.rejection_setups[candidate.key] = candidate
          changed = True
          log.info("PRICE REJECTION SETUP %s %s %s livello24h %s estremo %s",
              timeframe, symbol, candidate.direction, price_string(candidate.level),
              price_string(candidate.rejection_price))
      for key, setup in list(self.rejection_setups.items()):
        if setup.symbol != symbol or setup.timeframe != timeframe:
          continue
        if key in self.sent or any(rejection_duplicate(setup, sent)
                     for sent in self.rejection_sent.values()):
          self.rejection_setups.pop(key, None)
          changed = True
          log.info("PRICE REJECTION DUPLICATO SOPPRESSO %s %s", timeframe, symbol)
          continue
        if close_t <= setup.macro_close_ms:
          continue
        # 4H > 1H > 15M. La nuova M15 non blocca mai i timeframe maggiori.
        blocked = any(
          ((timeframe == "1H" and other.timeframe == "4H")
           or (timeframe == "15M" and other.timeframe in {"4H", "1H"}))
          and rejection_same_episode(setup, other)
          and other.macro_close_ms <= close_t <= other.macro_close_ms + rejection_confirmation_window(other.timeframe)
          for other in self.rejection_setups.values())
        out = None if blocked else evaluate_price_rejection(setup, history, close_t)
        if out is not None:
          self.rejection_setups.pop(key, None)
          changed = True
          self.rejection_sent[key] = setup
          if self.enqueue_unique(key, out):
            log.info("SEGNALE PRICE REJECTION %s IN CODA %s %s conferma %d M15",
                timeframe, symbol, setup.direction, out["confirm_bars"])
          else:
            self.rejection_sent.pop(key, None)
        elif close_t == setup.macro_close_ms + window:
          self.rejection_setups.pop(key, None)
          changed = True
          log.info("PRICE REJECTION %s SCADUTO %s%s", timeframe, symbol,
              " (priorita' timeframe superiore)" if blocked else "")
      if changed:
        self.persist()
  def telegram_loop(self) -> None:
    while self.running.is_set():
      with self.lock:
        item = next(iter(self.outbox.items()), None)
      if item is None:
        time.sleep(0.4)
        continue
      key, payload = item
      if telegram_send(format_signal(payload), tries=2):
        with self.lock:
          self.outbox.pop(key, None)
          self.persist()
        log.info("TELEGRAM CONSEGNATO: %s", key)
      else:
        log.error("Telegram in attesa di nuovo invio: %s", key)
        time.sleep(12)
  def event_loop(self) -> None:
    last_health = time.monotonic()
    while self.running.is_set():
      try:
        symbol, bar = self.events.get(timeout=EVENT_LOOP_POLL_SECONDS)
        self.apply_new_close(symbol, bar)
      except queue.Empty:
        pass
      with self.lock:
        ready = [(sym, item) for sym, item in self.pending.items()
            if time.monotonic() >= item[1]]
      for sym, item in ready:
        bar_t, due, deadline = item
        if bar_t <= self.last_processed.get(sym, -1):
          with self.lock:
            self.pending.pop(sym, None)
          continue
        try:
          # I tre timeframe PRICE REJECTION non dipendono dai dati BTC.
          # Prima i timeframe originali, poi la nuova M15.
          self.process_rejection(sym, bar_t, "4H")
          self.process_rejection(sym, bar_t, "1H")
          self.process_rejection(sym, bar_t, "15M")
          with self.lock:
            history = self.recent(sym)
            if history and history[-1]["t"] == bar_t:
              close_t = bar_t + FIFTEEN_MIN_MS
              self.checked_15m[sym] = bar_t
              if close_t % FOUR_HOURS_MS == 0:
                self.checked_4h[sym] = close_t
              if close_t % ONE_HOUR_MS == 0:
                self.checked_1h[sym] = close_t
          finished = True
        except Exception:
          self.scan_errors += 1
          self.checked_15m.pop(sym, None)
          log.exception("Errore scansione %s", sym)
          finished = False
        if not finished and time.monotonic() < deadline:
          with self.lock:
            self.pending[sym] = (bar_t, time.monotonic() + 2.0, deadline)
          continue
        with self.lock:
          self.last_processed[sym] = bar_t
          self.pending.pop(sym, None)
      if time.monotonic() - last_health >= 20:
        last_health = time.monotonic()
        bar_t = (now_ms() // FIFTEEN_MIN_MS - 1) * FIFTEEN_MIN_MS
        hour4_end = (now_ms() // FOUR_HOURS_MS) * FOUR_HOURS_MS
        with self.lock:
          total = len(self.active_symbols)
          feed = sum(bar_t in self.bars.get(s, {}) for s in self.active_symbols)
          checked = sum(self.checked_15m.get(s) == bar_t for s in self.active_symbols)
          checked_4h = sum(self.checked_4h.get(s) == hour4_end for s in self.active_symbols)
          log.info("SCAN 15m | feed %d/%d | analizzate %d/%d | 4H ultima chiusura %d/%d | errori %d | pending %d | WS %.1fs fa",
              feed, total, checked, total, checked_4h, total,
              self.scan_errors, len(self.pending),
              time.monotonic() - self.ws_last_message if self.ws_last_message else -1)
          hour_end = (now_ms() // ONE_HOUR_MS) * ONE_HOUR_MS
          checked_1h = sum(self.checked_1h.get(s) == hour_end for s in self.active_symbols)
          log.info("SCAN 1H | controllate %d/%d", checked_1h, total)
          log.info("SCAN PRICE REJECTION | setup 4H %d | setup 1H %d | setup 15M %d",
              sum(s.timeframe == "4H" for s in self.rejection_setups.values()),
              sum(s.timeframe == "1H" for s in self.rejection_setups.values()),
              sum(s.timeframe == "15M" for s in self.rejection_setups.values()))
  def stop(self, *_args) -> None:
    log.info("Interruzione richiesta")
    self.running.clear()
    if self.ws:
      try:
        self.ws.close()
      except Exception:
        pass
  def run(self) -> None:
    self.initialize()
    signal.signal(signal.SIGTERM, self.stop)
    signal.signal(signal.SIGINT, self.stop)
    thread = threading.Thread(target=self.websocket_loop, daemon=True, name="binance-ws")
    backup = threading.Thread(target=self.fallback_loop, daemon=True, name="rest-backup")
    sender = threading.Thread(target=self.telegram_loop, daemon=True, name="telegram-outbox")
    thread.start()
    backup.start()
    sender.start()
    self.event_loop()
def main() -> None:
  log.info("AVVIO %s V%s: 60 crypto; SOLO PRICE REJECTION 4H/1H/15M; scan EVENT-DRIVEN",
      BOT_NAME, BOT_VERSION)
  if not TOKEN or not CHAT_ID:
    raise RuntimeError("Imposta TELEGRAM_BOT_TOKEN e TELEGRAM_CHAT_ID nelle Variables di Railway")
  engine = SignalEngine()
  engine.run()
if __name__ == "__main__":
  main()
