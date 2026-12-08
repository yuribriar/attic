#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MIDAS ICT/SMC SIGNAL ENGINE  (XAUUSD / Hyperliquid xyz:GOLD)
=============================================================
One execution == one complete scan, then a clean exit (built for GitHub Actions).

* Market data : Hyperliquid Info API only (HIP-3 dex "xyz", coin xyz:GOLD, validated live).
* Strategy    : ICT / Smart Money Concepts (structure, liquidity, FVG, OB, breakers,
                premium/discount, OTE, sessions, 12 trade models) on closed candles only.
* Output      : Telegram signals (Entry / TP / SL, single TP) + trade-status replies
                + one daily performance summary (Asia/Manila)
                + weekly calibration report. Candidates that are NOT sent are paper-tracked ("shadow") so
                scores/thresholds can be calibrated from real outcomes: python midas_ict_engine.py --report
* Memory      : state.json (atomic writes) - active signals, history, stats, cooldowns,
                adaptive offsets, circuit breaker, Telegram outbox.
* Safety      : signal generation / monitoring only. No trading, no private keys.

Environment: TG_BOT_TOKEN, TG_CHAT_ID (optional: STATE_FILE, MIDAS_DEBUG=1).
Requires Python 3.11+ and the standard library only.
"""
from __future__ import annotations

import hashlib
import html
import json
import logging
import math
import os
import random
import sys
import tempfile
import time
import traceback
import urllib.error
import urllib.request
from collections import Counter, namedtuple
from datetime import date, datetime, time as dtime, timedelta, timezone, tzinfo
from pathlib import Path

try:
    import fcntl  # POSIX only; used for the overlapping-run lock
except ImportError:  # pragma: no cover
    fcntl = None

# =============================================================================
# 1. CONFIGURATION
# =============================================================================
# Changelog
# 1.3.0 (#4) Pending LIMIT invalidation: unfilled LIMIT signals/shadows are now cancelled (not only expired)
#            when price travels PENDING_CANCEL_PROGRESS of entry->TP without filling, or an opposing
#            MSS/BOS with displacement forms on the profile's execution TF. Tighter pending_expiry_min.
#      (#5) Cost model: fees, half-spread, slippage and swap. r_gross / r_net stored; all stats use net.
#            Candidates with cost_r > MAX_COST_R are not sent (paper-tracked as "gate:cost").
#      (#6) Volatility-spike guard and optional news blackout calendar (blackouts.json).
#            Blocked signals are paper-tracked as "gate:volatility" / "gate:blackout".
#      (#7) Market-closed / illiquid windows (New York time, DST safe): daily break, weekend and a quiet period
#            after each reopen. Only NEW signals are gated (open ones keep being monitored); blocked candidates are
#            paper-tracked as "gate:hours". Diagnostic: python midas_ict_engine.py --diagnose-hours
#      (#8) Regime-aware model selection (REGIME_MODEL_RULES): per regime/model "ok" | "penalty" | "block".
#            Mismatches are paper-tracked as "gate:regime". The mapping is a HYPOTHESIS to be validated by shadow data.
#      (#9) Structure-noise A/B test, SHADOW ONLY: analyze(c, tf, n_int, mss_disp_min) is parameterised and VARIANTS
#            B/C/D are re-run each scan on the same candles; their candidates are paper-tracked as "variant:<name>"
#            and never sent. Calibration gets a "By variant" table (live vs B/C/D). Live defaults are unchanged.
#      (#10) New-signal message now names the order type ("GOLD BUY LIMIT" / "GOLD SELL MARKET") and adds one line:
#            "Expires: HH:MM (Asia/Manila)" for LIMIT, "Skip if price above/below: X" for MARKET. MARKET_AS_LIMIT (default
#            off) converts MARKET setups to a limit at the retest price, else paper-tracks them as "gate:market".
VERSION = "1.3.0"
HL_URL = "https://api.hyperliquid.xyz/info"
HL_DEX = "xyz"
HL_COIN_HINT = "xyz:GOLD"
HTTP_TIMEOUT = 15
HTTP_RETRIES = 4
MIN_REQ_INTERVAL = 0.12          # seconds between Hyperliquid requests
USER_AGENT = "midas-ict-engine/1.0"
ENGINE_NAME = "MIDAS ICT Engine"   # shown at the top of new-signal and daily-summary messages

STATE_PATH = Path(os.environ.get("STATE_FILE", "state.json"))

MIN_RR = 1.5                     # reject below this reward:risk
PREF_RR = 2.0                    # preferred reward:risk for the single TP
BASE_MIN_SCORE = 70              # minimum quality score (adaptive offsets only raise it)
DISP_ATR = 1.0                   # displacement: body >= DISP_ATR * ATR and body/range >= 0.5
N_INT = 2                        # internal swing fractal size
N_EXT = 5                        # external swing fractal size
MAX_ACTIVE_SIGNALS = 2
MAX_NEW_PER_SCAN = 1
SIGNAL_DELIVERY_TTL_MS = 12 * 60_000
OUTBOX_TTL_MS = 24 * 3600_000
SUMMARY_TIME_MNL = "23:30"       # daily summary delivery time (Asia/Manila, HH:MM)
BREAKER_HOURS = 6
BREAKER_LOSS_STREAK = 4
BREAKER_WINDOW = 12
SHADOW_MAX_OPEN = 60             # paper-tracked candidates (not sent to Telegram) tracked at once
SHADOW_MAX_PER_SCAN = 8
SHADOW_KEEP_CLOSED = 800
SHADOW_DEDUP_MS = 12 * 3600_000
WEEKLY_REPORT = True             # Sunday calibration report (after SUMMARY_TIME_MNL, Asia/Manila)
ADAPT_DECAY_MS = 24 * 3600_000   # a raised score offset relaxes by 1 point per day without new data
# --- #4 pending-limit invalidation ---
PENDING_CANCEL_ENABLED = True    # master toggle for invalidating (cancelling) unfilled LIMIT signals / shadows
PENDING_CANCEL_PROGRESS = 0.5    # cancel if price travelled >= this fraction of entry->TP without filling
PENDING_CANCEL_ON_STRUCTURE = True   # cancel on an opposing MSS/BOS + displacement on the execution TF (ttf)

# --- #5 cost model ---  (fees as supplied by the operator; 1 bps = 0.01%)
COST_MODEL_ENABLED = True        # False: r_net = r_gross and no cost gate
COST_GATE_ENABLED = True         # reject candidates whose planned cost_r > MAX_COST_R
FEE_TAKER_BPS = 2.0              # 0.02% per non-crypto buy or sell (GOLD)
FEE_MAKER_BPS = 2.0              # same rate on both sides
SWAP_DAILY_BPS = 3.3             # 0.033% per day per open position...
SWAP_INTERVAL_MS = 4 * 3600_000  # ...charged in six equal parts. ASSUMED at 00/04/08/12/16/20 UTC
SWAP_IN_COST_GATE = True         # gate assumes the position is held to max_hold_min (worst case)
SLIPPAGE_ENTRY_MARKET = 0.30     # price units; TODO(verify) placeholder. Also used for time-stop exits
SLIPPAGE_STOP = 0.50             # price units; TODO(verify) placeholder
COST_DEFAULT_SPREAD = 0.50       # price units, used when no order book spread is known; TODO(verify)
MAX_COST_R = 0.25                # max planned round-trip cost as a fraction of risk

# --- #6 volatility / news filter ---
VOL_SPIKE_GATE = True
VOL_SPIKE_ATR = 3.0              # spike: candle range > this x ATR(14) of the candles BEFORE it
VOL_SPIKE_LOOKBACK_5M = 3        # any of the last N closed 5m candles
VOL_SPIKE_LOOKBACK_15M = 1       # last N closed 15m candles
VOL_SPIKE_COOLDOWN_MIN = 20      # also block until this long after a spike candle closed
BLACKOUT_GATE = True
BLACKOUT_PATH = Path(os.environ.get("MIDAS_BLACKOUTS") or STATE_PATH.with_name("blackouts.json"))
BLACKOUT_DEFAULT_BEFORE_MIN = 30  # used when an entry omits before_min / after_min
BLACKOUT_DEFAULT_AFTER_MIN = 30
BLACKOUT_CANCEL_PENDING = False   # also cancel unfilled LIMITs (needs PENDING_CANCEL_ENABLED)

# --- #7 market-closed / illiquid windows (New York wall-clock, DST safe) ---
# These defaults are a HYPOTHESIS (CME-style metals break/weekend). Verify with: python midas_ict_engine.py --diagnose-hours
# Only NEW signal generation is gated; open signals/shadows are still monitored. Gated candidates -> shadow "gate:hours".
MARKET_HOURS_GATE = True
# One rule per dict: days = weekdays (Mon=0 .. Sun=6) on which the window STARTS; start/end = "HH:MM" New York time;
# end_day_offset = days after the start day on which it ends (weekend: starts Fri 17:00, ends Sun 18:00 => 2).
NO_SIGNAL_WINDOWS_NY = (
    dict(label="daily_break", days=(0, 1, 2, 3), start="17:00", end="18:00", end_day_offset=0),   # Mon-Thu break
    dict(label="weekend", days=(4,), start="17:00", end="18:00", end_day_offset=2),               # Fri 17:00 -> Sun 18:00
)
REOPEN_QUIET_MIN = 30            # also no new signals for this long after every reopen (0 = off)
DIAG_HOURS_DAYS = 14             # --diagnose-hours: days of 5m candles to pull

# --- #8 regime-aware model selection ---
# !! The mapping below is a HYPOTHESIS, not a finding. It exists so shadow data can confirm or refute it:
# every candidate it penalises/blocks is paper-tracked as "gate:regime" (see the calibration "By gate / variant" and
# "Regime x model" tables). Change the mapping only after those tables show a consistent edge.
# Modes: "ok" = no change | "penalty" = needs REGIME_PENALTY extra score (applied per REGIME_GATE_MODE) | "block" = never sent.
REGIME_GATE = True               # master toggle
REGIME_GATE_MODE = "penalty"     # how "penalty" rules act: "penalty" = add REGIME_PENALTY to the required score;
                                 # "block" = treat every "penalty" rule as a hard block. Explicit "block" rules always block.
REGIME_PENALTY = 8               # extra score points required when a "penalty" rule applies (on top of the adaptive offsets)
_ALL_MODELS = ("SILVER_BULLET", "ICT_2022", "JUDAS_SWING", "TURTLE_SOUP", "MARKET_MAKER_MODEL", "POWER_OF_THREE",
               "LIQ_SWEEP_MSS_FVG", "BREAKER_BLOCK", "UNICORN", "FVG_CONTINUATION", "OPTIMAL_TRADE_ENTRY")
REGIME_MODEL_RULES = {
    "TRENDING": {**{m: "ok" for m in _ALL_MODELS}, "TURTLE_SOUP": "penalty", "JUDAS_SWING": "penalty"},
    "RANGING": {**{m: "ok" for m in _ALL_MODELS}, "FVG_CONTINUATION": "block"},
    "VOLATILE": {m: "penalty" for m in _ALL_MODELS},
}                                # a regime/model missing here (e.g. regime "UNKNOWN") counts as "ok"

# --- #10 market vs limit ---
MARKET_SKIP_ATR = 0.35           # MARKET is only actionable within this x ATR(stf) of entry (signal_actionable + the "Skip if" line)
MARKET_AS_LIMIT = False          # True: turn MARKET setups into a LIMIT at the refined retest price (zone CE / refined entry),
                                 # provided it still satisfies the limit distance rules; otherwise paper-track as "gate:market"
SIGNAL_TIME_FMT = "%H:%M"        # time format of the "Expires:" line (shown in Asia/Manila)

# --- #9 structure-noise A/B test (SHADOW ONLY - variants are never sent to Telegram) ---
# n_int = internal swing fractal size (live: N_INT). mss_disp_min = minimum displacement (body/ATR) of the candle that
# confirms the MSS/BOS after a sweep in the reversal models (live: DISP_ATR). A value <= DISP_ATR changes nothing, because
# the live structure scan already requires DISP_ATR; variants can only be stricter on this axis.
# Promote a variant to live only after the "By variant" calibration table shows a consistent edge over live.
SHADOW_VARIANTS = True           # master toggle (False = no extra analysis, no variant shadows)
VARIANTS = {
    "B": {"n_int": 3, "mss_disp_min": 1.0},
    "C": {"n_int": 2, "mss_disp_min": 1.3},
    "D": {"n_int": 3, "mss_disp_min": 1.3},
}
SHADOW_VARIANT_MAX_PER_SCAN = 2  # new variant shadows per variant per scan (best score first, at most one per profile)
SHADOW_VARIANT_MAX_OPEN = 20     # open variant shadows; a separate pool so they never crowd out gate/score shadows
SHADOW_VARIANT_MAX_SECONDS = 20.0  # CPU guard: stop starting new variants once the variant pass exceeds this

TF_MS = {"1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000,
         "4h": 14_400_000, "1d": 86_400_000}
TF_FETCH = {"5m": 700, "15m": 700, "1h": 600, "4h": 400, "1d": 150}
STALE_MAX_MS = {"5m": 25 * 60_000, "15m": 50 * 60_000, "1h": 210 * 60_000,
                "4h": 9 * 3600_000, "1d": 50 * 3600_000}

# pending_expiry_min tightened in 1.3.0 (#4). Previous values: SCALP 60 / INTRADAY 240 / DAYTRADE 720 - revert here if needed.
PROFILES = {
    "SCALP": dict(htf="1h", stf="15m", ttf="5m", enabled=True, cooldown_min=20,
                  pending_expiry_min=45, max_hold_min=240, max_entry_dist_atr=1.6, max_risk_atr=3.5,
                  min_risk_atr=0.45, max_tp_atr=12.0, sweep_lb=32, setup_age=16, mss_window=8),
    "INTRADAY": dict(htf="4h", stf="1h", ttf="15m", enabled=True, cooldown_min=60,
                     pending_expiry_min=180, max_hold_min=720, max_entry_dist_atr=1.6, max_risk_atr=3.0,
                     min_risk_atr=0.45, max_tp_atr=10.0, sweep_lb=30, setup_age=14, mss_window=6),
    "DAYTRADE": dict(htf="1d", stf="4h", ttf="1h", enabled=True, cooldown_min=180,
                     pending_expiry_min=480, max_hold_min=2880, max_entry_dist_atr=1.5, max_risk_atr=2.5,
                     min_risk_atr=0.40, max_tp_atr=8.0, sweep_lb=24, setup_age=10, mss_window=5),
}
PROFILE_CODE = {"SCALP": "SC", "INTRADAY": "ID", "DAYTRADE": "DT"}

Candle = namedtuple("Candle", "t o h l c v")
Swing = namedtuple("Swing", "i kind price")

log = logging.getLogger("midas")


class HLError(Exception):
    """Hyperliquid transport error."""


class DataError(Exception):
    """Malformed / unusable market data."""


# =============================================================================
# 2. TIME ZONES AND SMALL HELPERS
# =============================================================================
class _NYFallback(tzinfo):
    """US Eastern time with automatic DST (used only if tzdata is unavailable)."""

    @staticmethod
    def _nth_sunday(year, month, nth):
        d = date(year, month, 1)
        d += timedelta(days=(6 - d.weekday()) % 7)
        return d + timedelta(weeks=nth - 1)

    def _is_dst(self, dt):
        if dt is None:
            return False
        start = datetime(dt.year, 3, self._nth_sunday(dt.year, 3, 2).day, 2)
        end = datetime(dt.year, 11, self._nth_sunday(dt.year, 11, 1).day, 2)
        return start <= dt.replace(tzinfo=None) < end

    def utcoffset(self, dt):
        return timedelta(hours=-4 if self._is_dst(dt) else -5)

    def dst(self, dt):
        return timedelta(hours=1 if self._is_dst(dt) else 0)

    def tzname(self, dt):
        return "EDT" if self._is_dst(dt) else "EST"


try:
    from zoneinfo import ZoneInfo
    TZ_NY = ZoneInfo("America/New_York")
    TZ_MNL = ZoneInfo("Asia/Manila")
except Exception:  # pragma: no cover
    TZ_NY = _NYFallback()
    TZ_MNL = timezone(timedelta(hours=8), "Asia/Manila")


def now_ms() -> int:
    return int(time.time() * 1000)


def iso(ms) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ny_dt(ms) -> datetime:
    return datetime.fromtimestamp(ms / 1000, TZ_NY)


def mnl_date(ms) -> str:
    return datetime.fromtimestamp(ms / 1000, TZ_MNL).date().isoformat()


def ny_midnight_ms(d: date, plus_hours: float = 0.0) -> int:
    base = datetime.combine(d, dtime(0, 0), TZ_NY) + timedelta(hours=plus_hours)
    return int(base.timestamp() * 1000)


def fnum(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def px(x) -> str:
    return f"{x:.2f}"


def scrub(s) -> str:
    s = str(s)
    tok = os.environ.get("TG_BOT_TOKEN", "").strip()
    if tok:
        s = s.replace(tok, "***")
    return s


def setup_logging():
    logging.basicConfig(level=logging.DEBUG if os.environ.get("MIDAS_DEBUG") else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S", stream=sys.stdout)


# =============================================================================
# 3. PERSISTENT STATE
# =============================================================================
def default_state() -> dict:
    return {
        "version": 1, "created": iso(now_ms()),
        "active": [], "history": [],
        "totals": {"generated": 0, "filled": 0, "tp": 0, "sl": 0, "expired": 0,
                   "gross_win_r": 0.0, "gross_loss_r": 0.0, "net_r": 0.0},
        "daily": {},
        "buckets": {"profile": {}, "model": {}, "regime": {}, "grade": {}, "direction": {}},
        "cooldowns": {}, "recent": [],
        "monitor": {"last_candle_t": 0},
        "telegram": {"last_signal_ok": "", "last_status_ok": "", "last_summary_ok": "", "last_failure": ""},
        "outbox": [], "sent_keys": {}, "msg_ids": {},
        "last_summary_date": "", "last_report_date": "",
        "shadow": {"open": [], "closed": [], "keys": {}},
        "adaptive": {"offsets": {}, "history": [], "adapt_n": 0, "seen": {}, "stamp": {}},
        "breaker": {"until_ms": 0, "reason": "", "resolved_at_trigger": 0},
        "health": {"last_alert_ms": 0},
        "scan": {"last_scan_ms": 0, "last_ok_ms": 0, "runs": 0},
    }


def _deep_fill(dst: dict, ref: dict):
    for k, v in ref.items():
        if k not in dst:
            dst[k] = json.loads(json.dumps(v))
        elif isinstance(v, dict) and isinstance(dst[k], dict):
            _deep_fill(dst[k], v)


def load_state() -> dict:
    if not STATE_PATH.exists():
        log.info("No state file found - starting fresh state.")
        return default_state()
    try:
        st = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        if not isinstance(st, dict):
            raise ValueError("state root is not an object")
        _deep_fill(st, default_state())
        for key in ("active", "history", "outbox", "recent"):
            if not isinstance(st[key], list):
                raise ValueError(f"state field {key} invalid")
        return st
    except Exception as e:
        bad = STATE_PATH.with_name(f"state.corrupt.{int(time.time())}.json")
        try:
            STATE_PATH.replace(bad)
            log.error("Corrupt state (%s). Quarantined as %s - starting fresh.", e, bad.name)
        except OSError:
            log.error("Corrupt state (%s) and quarantine failed - starting fresh.", e)
        return default_state()


def trim_state(st: dict):
    st["history"] = st["history"][-500:]
    st["recent"] = st["recent"][-200:]
    st["adaptive"]["history"] = st["adaptive"]["history"][-200:]
    st["outbox"] = st["outbox"][-100:]
    sh = st["shadow"]
    sh["open"] = sh["open"][-(SHADOW_MAX_OPEN + SHADOW_VARIANT_MAX_OPEN):]
    sh["closed"] = sh["closed"][-SHADOW_KEEP_CLOSED:]
    cut = now_ms() - 2 * SHADOW_DEDUP_MS
    sh["keys"] = {k: v for k, v in sh["keys"].items() if v > cut}
    if len(st["daily"]) > 90:
        for k in sorted(st["daily"])[:-90]:
            del st["daily"][k]
    if len(st["sent_keys"]) > 600:
        for k, _ in sorted(st["sent_keys"].items(), key=lambda kv: kv[1])[:-500]:
            del st["sent_keys"][k]
    if len(st["msg_ids"]) > 600:
        for k in list(st["msg_ids"])[:-500]:
            del st["msg_ids"][k]
    now = now_ms()
    st["cooldowns"] = {k: v for k, v in st["cooldowns"].items() if v > now - 86_400_000}


def save_state(st: dict):
    trim_state(st)
    tmp = STATE_PATH.with_name(STATE_PATH.name + ".tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(st, f, indent=1, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, STATE_PATH)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


class RunLock:
    """Exclusive non-blocking lock so overlapping local executions cannot interleave."""

    def __init__(self):
        key = hashlib.sha1(str(STATE_PATH.resolve()).encode()).hexdigest()[:12]
        self.path = Path(tempfile.gettempdir()) / f"midas_ict_{key}.lock"
        self.fd = None

    def acquire(self) -> bool:
        if fcntl is None:
            return True
        try:
            self.fd = open(self.path, "w")
            fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False

    def release(self):
        if self.fd is not None and fcntl is not None:
            try:
                fcntl.flock(self.fd, fcntl.LOCK_UN)
                self.fd.close()
            except OSError:
                pass


def bump_daily(st: dict, ms: int, key: str, val: float = 1):
    d = st["daily"].setdefault(mnl_date(ms), {"generated": 0, "filled": 0, "tp": 0, "sl": 0,
                                              "expired": 0, "net_r": 0.0})
    d[key] = d.get(key, 0) + val


# =============================================================================
# 4. HYPERLIQUID CLIENT
# =============================================================================
class HLClient:
    def __init__(self):
        self._last = 0.0
        self.requests = 0

    def post(self, payload: dict):
        body = json.dumps(payload).encode()
        delay = 1.0
        last_err = "unknown"
        for attempt in range(HTTP_RETRIES + 1):
            wait = self._last + MIN_REQ_INTERVAL - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()
            self.requests += 1
            try:
                req = urllib.request.Request(HL_URL, data=body, headers={
                    "Content-Type": "application/json", "User-Agent": USER_AGENT})
                with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
                    return json.loads(r.read())
            except urllib.error.HTTPError as e:
                last_err = f"HTTP {e.code}"
                if e.code == 429 or e.code >= 500:
                    ra = fnum(e.headers.get("Retry-After")) if e.headers else None
                    time.sleep(min(ra if ra else delay, 20))
                    delay = min(delay * 2, 16)
                    continue
                raise HLError(f"{payload.get('type')}: {last_err}")
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, json.JSONDecodeError) as e:
                last_err = f"{type(e).__name__}"
                time.sleep(delay + random.random() * 0.3)
                delay = min(delay * 2, 16)
        raise HLError(f"{payload.get('type')}: retries exhausted ({last_err})")

    def candles(self, coin: str, tf: str, start: int, end: int):
        return self.post({"type": "candleSnapshot",
                          "req": {"coin": coin, "interval": tf, "startTime": int(start), "endTime": int(end)}})


def _universe(meta) -> list:
    if not isinstance(meta, dict) or not isinstance(meta.get("universe"), list):
        raise DataError("meta response malformed")
    return meta["universe"]


def _find_gold(universe: list):
    hits = []
    for i, u in enumerate(universe):
        if not isinstance(u, dict):
            continue
        name = str(u.get("name", ""))
        up = name.upper()
        if up == HL_COIN_HINT.upper():
            return i, u
        if up == "GOLD" or up.endswith(":GOLD"):
            hits.append((i, u))
    return hits[0] if hits else (None, None)


def discover_market(hl: HLClient) -> dict:
    """Validate the GOLD instrument against live Hyperliquid metadata (every scan)."""
    meta = hl.post({"type": "meta", "dex": HL_DEX})
    i, u = _find_gold(_universe(meta))
    if u is None:
        return {"ok": False, "reason": f"GOLD not present in live '{HL_DEX}' universe"}
    if u.get("isDelisted"):
        return {"ok": False, "reason": f"{u.get('name')} is delisted"}
    mc = hl.post({"type": "metaAndAssetCtxs", "dex": HL_DEX})
    if not (isinstance(mc, list) and len(mc) == 2 and isinstance(mc[1], list)):
        raise DataError("metaAndAssetCtxs malformed")
    j, u2 = _find_gold(_universe(mc[0]))
    if u2 is None or u2.get("isDelisted") or j >= len(mc[1]) or not isinstance(mc[1][j], dict):
        return {"ok": False, "reason": "GOLD missing/delisted in metaAndAssetCtxs"}
    if u2.get("name") != u.get("name"):
        return {"ok": False, "reason": "GOLD name mismatch between meta endpoints"}
    return {"ok": True, "coin": u["name"], "ctx": mc[1][j], "meta": u2}


def gather_prices(hl: HLClient, mkt: dict, c5_last_close) -> dict:
    ctx = mkt["ctx"]
    coin = mkt["coin"]
    p = {"mark": fnum(ctx.get("markPx")), "oracle": fnum(ctx.get("oraclePx")),
         "mid_ctx": fnum(ctx.get("midPx")), "funding": fnum(ctx.get("funding")),
         "oi": fnum(ctx.get("openInterest")), "vol24": fnum(ctx.get("dayNtlVlm")),
         "all_mids": None, "bid": None, "ask": None, "depth": None}
    try:
        am = hl.post({"type": "allMids", "dex": HL_DEX})
        if isinstance(am, dict):
            p["all_mids"] = fnum(am.get(coin))
    except (HLError, DataError) as e:
        log.warning("allMids unavailable: %s", e)
    try:
        bk = hl.post({"type": "l2Book", "coin": coin})
        lv = bk.get("levels") if isinstance(bk, dict) else None
        if lv and len(lv) == 2 and lv[0] and lv[1]:
            bid, ask = fnum(lv[0][0]["px"]), fnum(lv[1][0]["px"])
            if bid and ask and 0 < bid < ask:
                p["bid"], p["ask"] = bid, ask
                p["depth"] = sum(fnum(x.get("sz")) or 0 for x in lv[0][:5]) + sum(fnum(x.get("sz")) or 0 for x in lv[1][:5])
    except (HLError, DataError, KeyError, TypeError) as e:
        log.warning("l2Book unavailable: %s", e)
    if p["bid"] and p["ask"]:
        price = (p["bid"] + p["ask"]) / 2
        p["spread"] = p["ask"] - p["bid"]
    else:
        price = p["mid_ctx"] or p["all_mids"] or p["mark"]
        p["spread"] = None
    if not price or price <= 0:
        raise DataError("no valid market price available")
    refs = [v for v in (p["mark"], p["mid_ctx"], p["all_mids"], price) if v]
    if max(refs) / min(refs) - 1 > 0.01:
        raise DataError(f"market price sources disagree ({min(refs):.2f}..{max(refs):.2f})")
    if p["oracle"] and abs(p["oracle"] / price - 1) > 0.02:
        raise DataError("oracle price deviates >2% from market price")
    if c5_last_close and abs(price / c5_last_close - 1) > 0.01:
        raise DataError("market price inconsistent with latest M5 candle (>1%)")
    p["price"] = price
    return p


def parse_candles(raw, tf: str, now: int) -> list:
    if not isinstance(raw, list):
        raise DataError(f"candle payload for {tf} malformed")
    tfm = TF_MS[tf]
    seen = {}
    for r in raw:
        try:
            t = int(r["t"])
            o, h, l, c = (float(r[k]) for k in ("o", "h", "l", "c"))
            v = float(r.get("v", 0) or 0)
        except (KeyError, TypeError, ValueError):
            continue
        if not all(map(math.isfinite, (o, h, l, c, v))) or min(o, h, l, c) <= 0:
            continue
        if h < l or h < max(o, c) - 1e-9 or l > min(o, c) + 1e-9:
            continue
        if t + tfm > now:          # still-forming candle: never used
            continue
        seen[t] = Candle(t, o, h, l, c, v)   # duplicate removal (latest wins)
    return [seen[k] for k in sorted(seen)]


def fetch_tf(hl: HLClient, coin: str, tf: str, count: int, now: int) -> list:
    count = min(count, 4900)
    raw = hl.candles(coin, tf, now - count * TF_MS[tf], now)
    return parse_candles(raw, tf, now)


def quality_check(c: list, tf: str, now: int):
    if len(c) < 60:
        return False, f"{tf}: only {len(c)} candles"
    age = now - (c[-1].t + TF_MS[tf])
    if age > STALE_MAX_MS[tf]:
        return False, f"{tf}: stale data (last close {age // 60000} min ago)"
    if tf in ("5m", "15m", "1h"):
        k = 24
        span = (c[-1].t - c[-k].t) / TF_MS[tf] + 1
        missing = (span - k) / span
        if missing > 0.34:
            return False, f"{tf}: {missing:.0%} of last {k} candles missing"
    return True, ""


# =============================================================================
# 5. TELEGRAM
# =============================================================================
def tg_creds():
    return os.environ.get("TG_BOT_TOKEN", "").strip(), os.environ.get("TG_CHAT_ID", "").strip()


def tg_send(text: str, reply_to=None):
    """Returns (ok, message_id, error). Handles timeouts, 429 and 5xx with retries."""
    token, chat = tg_creds()
    if not token or not chat:
        return False, None, "missing TG_BOT_TOKEN / TG_CHAT_ID"
    if len(text) > 4000:
        text = text[:3990] + "…"
    payload = {"chat_id": chat, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if reply_to:
        payload["reply_parameters"] = {"message_id": int(reply_to), "allow_sending_without_reply": True}
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    body = json.dumps(payload).encode()
    delay = 1.5
    err = "unknown"
    for _ in range(4):
        try:
            req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json",
                                                                   "User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
                data = json.loads(r.read())
            if data.get("ok"):
                return True, data["result"]["message_id"], ""
            err = f"api error {data.get('description')}"
            return False, None, err
        except urllib.error.HTTPError as e:
            try:
                info = json.loads(e.read())
            except Exception:
                info = {}
            err = f"HTTP {e.code} {info.get('description', '')}".strip()
            if e.code == 429:
                wait = fnum((info.get("parameters") or {}).get("retry_after")) or delay
                if wait > 25:
                    return False, None, f"rate limited (retry_after={wait:.0f}s)"
                time.sleep(wait + 0.5)
                continue
            if e.code >= 500:
                time.sleep(delay)
                delay *= 2
                continue
            return False, None, scrub(err)
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, json.JSONDecodeError) as e:
            err = type(e).__name__
            time.sleep(delay)
            delay *= 2
    return False, None, scrub(err)


def fmt_signal(sig: dict) -> str:
    """New-signal message (#10): direction line carries the order type; one extra line depends on the mode.
    LIMIT  -> "Expires: HH:MM (Asia/Manila)" = creation time + pending_expiry_min (sig["expires_ms"] is set at creation).
    MARKET -> "Skip if price above/below: X" = entry +/- MARKET_SKIP_ATR x atr_stf, on the side that makes the trade worse."""
    # <code> makes every price tap-to-copy on its own in Telegram.
    mode = sig.get("mode", "LIMIT")
    head = (f"<b>{ENGINE_NAME}</b>\n\n"
            f"GOLD {sig['dir']} {mode}\n\n"
            f"Entry: <code>{px(sig['entry'])}</code>\n"
            f"TP: <code>{px(sig['tp'])}</code>\n"
            f"SL: <code>{px(sig['sl'])}</code>")
    try:
        if mode == "MARKET":
            tol = MARKET_SKIP_ATR * sig["atr_stf"]
            buy = sig["dir"] == "BUY"
            return head + f"\nSkip if price {'above' if buy else 'below'}: <code>{px(sig['entry'] + tol if buy else sig['entry'] - tol)}</code>"
        exp = datetime.fromtimestamp(sig["expires_ms"] / 1000, TZ_MNL).strftime(SIGNAL_TIME_FMT)
        return head + f"\nExpires: {exp} (Asia/Manila)"
    except Exception as e:   # never lose a signal over the extra line
        log.error("fmt_signal extra line failed (%s): %s", sig.get("id"), e)
        return head


def enqueue(st: dict, key: str, kind: str, text: str, sig_id=None, ttl=OUTBOX_TTL_MS, extra=None):
    if key in st["sent_keys"] or any(o["key"] == key for o in st["outbox"]):
        return
    st["outbox"].append({"key": key, "kind": kind, "text": text, "sig_id": sig_id, "created": now_ms(),
                         "ttl": ttl, "attempts": 0, "extra": extra or {}})


def find_sig(st: dict, sig_id):
    for s in st["active"]:
        if s["id"] == sig_id:
            return s
    return None


def flush_outbox(st: dict, price_now=None, now=None):
    now = now or now_ms()
    keep = []
    token, chat = tg_creds()
    for it in st["outbox"]:
        if it["key"] in st["sent_keys"]:
            continue
        sig = find_sig(st, it["sig_id"]) if it["sig_id"] else None
        if now - it["created"] > it["ttl"]:
            log.error("Outbox item %s expired undelivered - dropped.", it["key"])
            if it["kind"] == "signal" and sig is not None and not sig["delivered"]:
                st["active"].remove(sig)
            continue
        if it["kind"] == "signal":
            if sig is None:
                continue
            if it["attempts"] > 0 and not signal_actionable(sig, price_now):
                log.warning("Undelivered signal %s no longer actionable - cancelled.", sig["id"])
                st["active"].remove(sig)
                continue
        if not token or not chat:
            it["attempts"] += 1
            keep.append(it)
            continue
        reply = None
        if it["kind"] in ("status",) and it["sig_id"]:
            reply = st["msg_ids"].get(it["sig_id"])
        ok, mid, err = tg_send(it["text"], reply)
        it["attempts"] += 1
        if ok:
            st["sent_keys"][it["key"]] = now
            stamp = iso(now)
            if it["kind"] == "signal" and sig is not None:
                st["msg_ids"][sig["id"]] = mid
                mark_delivered(st, sig, mid, now)
                st["telegram"]["last_signal_ok"] = stamp
            elif it["kind"] == "summary":
                st["telegram"]["last_summary_ok"] = stamp
                st["last_summary_date"] = max(st["last_summary_date"], it["extra"].get("date", ""))
            else:
                st["telegram"]["last_status_ok"] = stamp
            log.info("Telegram delivered: %s (message_id=%s)", it["key"], mid)
        else:
            st["telegram"]["last_failure"] = f"{iso(now)} {it['key']}: {err}"
            log.error("Telegram delivery failed for %s: %s (will retry)", it["key"], scrub(err))
            keep.append(it)
    st["outbox"] = keep


def mark_delivered(st: dict, sig: dict, mid, now: int):
    sig["delivered"] = True
    sig["tg_msg_id"] = mid
    sig["created_ms"] = now
    sig["first_monitor_t"] = (now // TF_MS["5m"] + 1) * TF_MS["5m"]
    sig["last_candle_t"] = sig["first_monitor_t"] - TF_MS["5m"]
    sig["expires_ms"] = now + PROFILES[sig["profile"]]["pending_expiry_min"] * 60_000
    if sig["mode"] == "MARKET":
        sig["filled"] = True
        sig["filled_ms"] = now
        sig["status"] = "OPEN"
        st["totals"]["filled"] += 1
        bump_daily(st, now, "filled")
    st["totals"]["generated"] += 1
    bump_daily(st, now, "generated")
    st["cooldowns"][f"{sig['profile']}:{sig['dir']}"] = now + PROFILES[sig["profile"]]["cooldown_min"] * 60_000
    st["recent"].append({"k": sig["event_key"], "d": sig["dir"], "e": sig["entry"], "ts": now})
    log.info("SIGNAL DISPATCHED %s %s %s entry=%s tp=%s sl=%s", sig["id"], sig["dir"], sig["model"],
             px(sig["entry"]), px(sig["tp"]), px(sig["sl"]))


def signal_actionable(sig: dict, price_now) -> bool:
    if price_now is None:
        return True
    d = 1 if sig["dir"] == "BUY" else -1
    if (price_now - sig["sl"]) * d <= 0:
        return False
    if (sig["tp"] - price_now) * d <= 0:
        return False
    if sig["mode"] == "LIMIT":
        return (price_now - sig["entry"]) * d > 0
    return abs(price_now - sig["entry"]) <= MARKET_SKIP_ATR * sig["atr_stf"]


# =============================================================================
# 6. ICT / SMC PRIMITIVES
# =============================================================================
def atr_series(c: list, n: int = 14) -> list:
    out = [None] * len(c)
    if len(c) <= n:
        return out
    trs = [max(c[i].h - c[i].l, abs(c[i].h - c[i - 1].c), abs(c[i].l - c[i - 1].c)) for i in range(1, len(c))]
    a = sum(trs[:n]) / n
    out[n] = a
    for k in range(n, len(trs)):
        a = (a * (n - 1) + trs[k]) / n
        out[k + 1] = a
    first = out[n]
    for i in range(n):
        out[i] = first
    return out


def _a(atr, i):
    return atr[i - 1] if i > 0 and atr[i - 1] else atr[i]


def find_swings(c: list, n: int) -> list:
    sw = []
    for i in range(n, len(c) - n):
        h, l = c[i].h, c[i].l
        if all(h > c[j].h for j in range(i - n, i)) and all(h >= c[j].h for j in range(i + 1, i + n + 1)):
            sw.append(Swing(i, "H", h))
        if all(l < c[j].l for j in range(i - n, i)) and all(l <= c[j].l for j in range(i + 1, i + n + 1)):
            sw.append(Swing(i, "L", l))
    return sw


def is_disp(c, atr, j, d, thr=DISP_ATR) -> float:
    """Displacement strength (body/ATR) if candle j is a displacement candle in direction d, else 0."""
    x = c[j]
    rng = x.h - x.l
    body = (x.c - x.o) if d == 1 else (x.o - x.c)
    a = _a(atr, j)
    if rng <= 0 or body <= 0 or not a:
        return 0.0
    s = body / a
    return s if (s >= thr and body / rng >= 0.5) else 0.0


def struct_events(c, atr, sw, n, thr=DISP_ATR) -> list:
    """BOS / MSS detection with candle-close validation on confirmed swings only."""
    ev, trend, last_h, last_l, p = [], 0, None, None, 0
    for i in range(len(c)):
        while p < len(sw) and sw[p].i + n <= i:
            s = sw[p]
            p += 1
            if s.kind == "H":
                last_h = s
            else:
                last_l = s
        a = _a(atr, i)
        if not a:
            continue
        x = c[i]
        d = 0
        if last_h is not None and x.c > last_h.price + 0.05 * a:
            d, brk, prot = 1, last_h, last_l
        elif last_l is not None and x.c < last_l.price - 0.05 * a:
            d, brk, prot = -1, last_l, last_h
        if d == 0:
            continue
        kind = "BOS" if trend == d else "MSS"
        start = prot.i if prot is not None else brk.i
        disp_i, strength = None, 0.0
        for j in range(start, i + 1):
            s_ = is_disp(c, atr, j, d, thr)
            if s_ > 0:
                strength = max(strength, s_)
                if disp_i is None:
                    disp_i = j
        ev.append({"i": i, "dir": d, "kind": kind, "level": brk.price, "sw_i": brk.i, "prot": prot,
                   "trend_before": trend, "disp_i": disp_i, "disp": strength})
        trend = d
        if d == 1:
            last_h = None
        else:
            last_l = None
    return ev


def lifecycle(c: list, z: dict, start: int, tf: str):
    """Mitigation / invalidation tracking for any zone (dir 1 = demand, -1 = supply)."""
    d, lo, hi, ce = z["dir"], z["lo"], z["hi"], z["ce"]
    touch = cei = inv = None
    for j in range(start, len(c)):
        x = c[j]
        if d == 1:
            if touch is None and x.l <= hi:
                touch = j
            if cei is None and x.l <= ce:
                cei = j
            if x.c < lo:
                inv = j
                break
        else:
            if touch is None and x.h >= lo:
                touch = j
            if cei is None and x.h >= ce:
                cei = j
            if x.c > hi:
                inv = j
                break
    z["touch_i"], z["ce_i"], z["inv_i"] = touch, cei, inv
    z["ce_ms"] = c[cei].t if cei is not None else None
    z["inv_ms"] = c[inv].t if inv is not None else None
    z["tf_ms"] = TF_MS[tf]
    z["tf"] = tf


def build_fvgs(c, atr, tf):
    fvgs, ifvgs = [], []
    for i in range(2, len(c)):
        a0, b, d0 = c[i - 2], c[i - 1], c[i]
        a = _a(atr, i - 1)
        if not a:
            continue
        if d0.l > a0.h and (d0.l - a0.h) >= 0.15 * a and b.c > b.o:
            dr, lo, hi = 1, a0.h, d0.l
        elif d0.h < a0.l and (a0.l - d0.h) >= 0.15 * a and b.c < b.o:
            dr, lo, hi = -1, d0.h, a0.l
        else:
            continue
        z = {"kind": "FVG", "dir": dr, "lo": lo, "hi": hi, "ce": (lo + hi) / 2, "i": i, "mid_i": i - 1,
             "disp": abs(b.c - b.o) / a, "size": hi - lo}
        lifecycle(c, z, i + 1, tf)
        fvgs.append(z)
        if z["inv_i"] is not None and is_disp(c, atr, z["inv_i"], -dr):   # inversion FVG
            iz = {"kind": "IFVG", "dir": -dr, "lo": lo, "hi": hi, "ce": z["ce"], "i": z["inv_i"],
                  "mid_i": z["inv_i"], "disp": 0.0, "size": hi - lo}
            lifecycle(c, iz, z["inv_i"] + 1, tf)
            ifvgs.append(iz)
    return fvgs, ifvgs


def build_obs(c, atr, events, swings, tf):
    obs = []
    for e in events:
        p, dsp = e["prot"], e["disp_i"]
        if p is None or dsp is None:
            continue
        d = e["dir"]
        k = None
        for x in range(dsp - 1, max(p.i - 1, dsp - 7), -1):
            if (d == 1 and c[x].c < c[x].o) or (d == -1 and c[x].c > c[x].o):
                k = x
                break
        if k is None:
            continue
        prev = [s for s in swings if s.kind == p.kind and s.i < p.i]
        swept = True if not prev else ((p.price < prev[-1].price) if d == 1 else (p.price > prev[-1].price))
        z = {"kind": "OB" if swept else "MB", "dir": d, "lo": c[k].l, "hi": c[k].h,
             "ce": (c[k].o + c[k].c) / 2, "k": k, "i": e["i"], "d": dsp, "ev": e}
        lifecycle(c, z, dsp + 1, tf)
        obs.append(z)
    return obs


def build_breakers(c, atr, obs, events, tf):
    out = []
    for ob in obs:
        inv = ob["inv_i"]
        if inv is None or not is_disp(c, atr, inv, -ob["dir"]):
            continue
        z = {"kind": "BB", "dir": -ob["dir"], "lo": ob["lo"], "hi": ob["hi"], "ce": ob["ce"],
             "flip_i": inv, "i": inv, "src": ob["kind"]}
        lifecycle(c, z, inv + 1, tf)
        z["flip_ev"] = next((e for e in events if e["dir"] == z["dir"] and inv - 1 <= e["i"] <= inv + 5), None)
        out.append(z)
    return out


def analyze(c: list, tf: str, n_int: int = N_INT, mss_disp_min: float = DISP_ATR):
    """n_int: internal fractal size. mss_disp_min: stored in the result and enforced by core_reversal (#9);
    the defaults reproduce the live behaviour exactly."""
    if len(c) < 60:
        return None
    atr = atr_series(c)
    if not atr[-1] or atr[-1] <= 0:
        return None
    sw_i, sw_x = find_swings(c, n_int), find_swings(c, N_EXT)
    ev_i = struct_events(c, atr, sw_i, n_int)
    ev_x = struct_events(c, atr, sw_x, N_EXT)
    fvgs, ifvgs = build_fvgs(c, atr, tf)
    obs = build_obs(c, atr, ev_i, sw_i, tf)
    bbs = build_breakers(c, atr, obs, ev_i, tf)
    return {"tf": tf, "c": c, "atr": atr, "a": atr[-1], "sw_i": sw_i, "sw_x": sw_x, "ev_i": ev_i, "ev_x": ev_x,
            "fvgs": fvgs, "ifvgs": ifvgs, "obs": obs, "bbs": bbs,
            "n_int": n_int, "mss_disp_min": mss_disp_min}


# =============================================================================
# 7. SESSIONS (timezone aware, New York DST handled automatically)
# =============================================================================
SB_WINDOWS = ((3, 4, "LONDON_SB"), (10, 11, "NY_AM_SB"), (14, 15, "NY_PM_SB"))


def flags_at(ms: int) -> dict:
    dt = ny_dt(ms)
    h = dt.hour + dt.minute / 60
    f = {"h": h, "asian": h >= 20, "london": 2 <= h < 11, "ny": 7 <= h < 16, "lkz": 2 <= h < 5,
         "nkz": 7 <= h < 10, "overlap": 7 <= h < 11, "sb": None, "sb_end": None}
    for a, b, nm in SB_WINDOWS:
        if a <= h < b:
            f["sb"] = nm
            f["sb_end"] = int(dt.replace(hour=b, minute=0, second=0, microsecond=0).timestamp() * 1000)
    f["kz"] = f["lkz"] or f["nkz"]
    f["label"] = ("London Kill Zone" if f["lkz"] else "NY Kill Zone" if f["nkz"] else
                  "London/NY Overlap" if f["overlap"] else "London" if f["london"] else
                  "New York" if f["ny"] else "Asian" if f["asian"] else "Off-hours")
    return f


def window_range(c: list, tf: str, now: int, sh: float, eh: float):
    """High/low of the most recent *completed* NY-time window [sh, eh] (hours, eh may be 24)."""
    today = ny_dt(now).date()
    tfm = TF_MS[tf]
    for back in range(0, 5):
        d = today - timedelta(days=back)
        st, en = ny_midnight_ms(d, sh), ny_midnight_ms(d, eh)
        if en > now:
            continue
        sub = [x for x in c if x.t >= st and x.t + tfm <= en]
        if len(sub) >= 3:
            return max(x.h for x in sub), min(x.l for x in sub), en
    return None


def day_week_levels(h1: list, now: int):
    today = ny_dt(now).date()
    days, weeks = {}, {}
    for x in h1:
        d = ny_dt(x.t).date()
        w = d - timedelta(days=d.weekday())
        for store, key in ((days, d), (weeks, w)):
            r = store.setdefault(key, [x.h, x.l, 0])
            r[0], r[1], r[2] = max(r[0], x.h), min(r[1], x.l), r[2] + 1
    out = {}
    prev_days = [d for d in days if d < today and days[d][2] >= 6]
    if prev_days:
        d = max(prev_days)
        out["PD"] = (days[d][0], days[d][1], ny_midnight_ms(d + timedelta(days=1)))
    cur_w = today - timedelta(days=today.weekday())
    prev_w = [w for w in weeks if w < cur_w and weeks[w][2] >= 24]
    if prev_w:
        w = max(prev_w)
        out["PW"] = (weeks[w][0], weeks[w][1], ny_midnight_ms(w + timedelta(days=7)))
    return out


# =============================================================================
# 8. CONTEXT: LIQUIDITY MAP, BIAS, REGIME
# =============================================================================
def first_pierce(layers: list, ts: int, price: float, side: str):
    """Timestamp of the first candle (finest data available) that traded through a level."""
    for idx, (cl, tfm) in enumerate(layers):
        limit = layers[idx + 1][0][0].t if idx + 1 < len(layers) and layers[idx + 1][0] else None
        for x in cl:
            if x.t < ts:
                continue
            if limit is not None and x.t + tfm > limit:
                break
            if (side == "BSL" and x.h > price) or (side == "SSL" and x.l < price):
                return x.t
    return None


def build_levels(ctx: dict, D: dict, now: int) -> list:
    lv = []
    stf, htf, ttf = ctx["stf"], ctx["htf"], ctx["ttf"]

    def add(price, side, kind, scope, ts, pri):
        lv.append({"price": price, "side": side, "kind": kind, "scope": scope, "ts": ts, "pri": pri})

    h1 = D.get("1h")
    if h1:
        dw = day_week_levels(h1["c"], now)
        if "PD" in dw:
            add(dw["PD"][0], "BSL", "PDH", "external", dw["PD"][2], 5)
            add(dw["PD"][1], "SSL", "PDL", "external", dw["PD"][2], 5)
        if "PW" in dw:
            add(dw["PW"][0], "BSL", "PWH", "external", dw["PW"][2], 6)
            add(dw["PW"][1], "SSL", "PWL", "external", dw["PW"][2], 6)
    m15 = D.get("15m")
    if m15:
        for tag, sh, eh in (("ASIA", 20 - 24, 0), ("LON", 2, 7), ("NY", 7, 16)):
            r = window_range(m15["c"], "15m", now, sh, eh)
            if r:
                add(r[0], "BSL", f"{tag}_H", "external", r[2], 4)
                add(r[1], "SSL", f"{tag}_L", "external", r[2], 4)
    for A, scope_ext in ((htf, True), (stf, True)):
        for s in A["sw_x"][-24:]:
            add(s.price, "BSL" if s.kind == "H" else "SSL", "XSW", "external", A["c"][s.i].t + TF_MS[A["tf"]], 3)
    for A in (stf, ttf):
        for s in A["sw_i"][-30:]:
            add(s.price, "BSL" if s.kind == "H" else "SSL", "ISW", "internal", A["c"][s.i].t + TF_MS[A["tf"]], 1)
    tol = 0.12 * stf["a"]
    for kind, side, sel in (("EQH", "BSL", "H"), ("EQL", "SSL", "L")):
        pts = [s for s in stf["sw_x"][-40:] if s.kind == sel]
        for i, s in enumerate(pts):
            grp = [q for q in pts[i:] if abs(q.price - s.price) <= tol]
            if len(grp) >= 2:
                price = max(q.price for q in grp) if sel == "H" else min(q.price for q in grp)
                add(price, side, kind, "external", stf["c"][grp[-1].i].t + TF_MS[stf["tf"]], 4)
    layers = [(D[k]["c"], TF_MS[k]) for k in ("1h", "15m", "5m") if D.get(k)]
    for l in lv:
        l["fp"] = first_pierce(layers, l["ts"], l["price"], l["side"])
    lv.sort(key=lambda l: -l["pri"])
    out = []
    for l in lv:
        if not any(o["side"] == l["side"] and abs(o["price"] - l["price"]) <= 0.08 * stf["a"] for o in out):
            out.append(l)
    return out


def htf_bias(A: dict) -> dict:
    ev = A["ev_x"]
    if not ev:
        return {"dir": 0, "strong": False, "kind": None}
    d = ev[-1]["dir"]
    consec = 0
    for e in reversed(ev):
        if e["dir"] != d:
            break
        consec += 1
    hs = [s for s in A["sw_x"] if s.kind == "H"][-2:]
    ls = [s for s in A["sw_x"] if s.kind == "L"][-2:]
    if len(hs) == 2 and len(ls) == 2:
        if d == 1 and hs[1].price < hs[0].price and ls[1].price < ls[0].price:
            d = 0
        if d == -1 and hs[1].price > hs[0].price and ls[1].price > ls[0].price:
            d = 0
    return {"dir": d, "strong": d != 0 and consec >= 2 and ev[-1]["kind"] == "BOS", "kind": ev[-1]["kind"]}


def htf_position(A: dict, price: float):
    h = [s for s in A["sw_x"] if s.kind == "H"]
    l = [s for s in A["sw_x"] if s.kind == "L"]
    if not h or not l or h[-1].price <= l[-1].price:
        return None
    return (price - l[-1].price) / (h[-1].price - l[-1].price)


def regime_of(D: dict) -> str:
    h1 = D.get("1h")
    if not h1:
        return "UNKNOWN"
    ats = [x for x in h1["atr"][-100:] if x]
    if ats and h1["a"] / (sum(ats) / len(ats)) > 1.5:
        return "VOLATILE"
    ev = h1["ev_x"]
    if len(ev) >= 2 and ev[-1]["dir"] == ev[-2]["dir"] and ev[-1]["kind"] == "BOS":
        return "TRENDING"
    return "RANGING"


def build_ctx(pname: str, D: dict, prices: dict, now: int, regime: str):
    cfg = PROFILES[pname]
    htf, stf, ttf = D.get(cfg["htf"]), D.get(cfg["stf"]), D.get(cfg["ttf"])
    if not (htf and stf and ttf):
        return None
    ctx = {"profile": pname, "cfg": cfg, "htf": htf, "stf": stf, "ttf": ttf, "price": prices["price"],
           "spread": prices.get("spread"), "now": now, "flags": flags_at(now), "regime": regime,
           "rej": Counter(), "D": D}
    ctx["bias"] = htf_bias(htf)
    ctx["htf_pos"] = htf_position(htf, prices["price"])
    ctx["levels"] = build_levels(ctx, D, now)
    m15 = D.get("15m")
    ctx["daily_open"] = None
    if m15:
        t0 = ny_midnight_ms(ny_dt(now).date())
        op = [x for x in m15["c"] if x.t >= t0]
        if op:
            ctx["daily_open"] = op[0].o
    return ctx


def rej(ctx, msg):
    ctx["rej"][msg] += 1
    return None


# =============================================================================
# 9. SWEEPS, ENTRY LOGIC, TP SELECTION, SCORING
# =============================================================================
def find_sweeps(c, atr, levels, d, start, max_reclaim=2):
    """Liquidity raid + close back beyond the level (acceptance beyond the level is NOT a sweep)."""
    side = "SSL" if d == 1 else "BSL"
    out, n = [], len(c)
    for lv in levels:
        if lv["side"] != side:
            continue
        L = lv["price"]
        for j in range(start, n):
            x = c[j]
            if x.t < lv["ts"]:
                continue
            if lv["fp"] is not None and lv["fp"] < x.t:
                continue
            a = _a(atr, j)
            pierce = (L - x.l) if d == 1 else (x.h - L)
            if pierce < 0.03 * a:
                continue
            r = next((k for k in range(j, min(j + max_reclaim, n - 1) + 1)
                      if (c[k].c > L if d == 1 else c[k].c < L)), None)
            if r is None:
                continue
            ext = min(c[k].l for k in range(j, r + 1)) if d == 1 else max(c[k].h for k in range(j, r + 1))
            rng = (x.h - x.l) or 1e-9
            wick = ((min(x.o, x.c) - x.l) if d == 1 else (x.h - max(x.o, x.c))) / rng
            out.append({"dir": d, "j": j, "r": r, "level": L, "kind": lv["kind"], "scope": lv["scope"],
                        "extreme": ext, "wick": max(0.0, wick), "ts": x.t})
            break
    return out


def htf_rule(ctx, d, sw):
    b, pos = ctx["bias"], ctx["htf_pos"]
    if b["dir"] == d:
        return True, 15, "HTF aligned"
    if b["dir"] == 0:
        return True, 7, "HTF neutral"
    if b["strong"]:
        return False, 0, "strong HTF structure opposes"
    ext = sw is not None and sw["scope"] == "external"
    extreme = pos is not None and ((d == 1 and pos <= 0.30) or (d == -1 and pos >= 0.70))
    if ext and extreme:
        return True, 3, "counter-HTF reversal from HTF extreme after external sweep"
    return False, 0, "HTF opposes (no external sweep from HTF extreme)"


def ote_band(dealing, d):
    lo, hi = dealing
    R = hi - lo
    return (hi - 0.79 * R, hi - 0.62 * R) if d == 1 else (lo + 0.62 * R, lo + 0.79 * R)


def ttf_confirm(ctx, zone, d, since_ms):
    A = ctx["ttf"]
    c, n = A["c"], len(A["c"])
    for e in A["ev_i"]:
        if e["dir"] == d and e["i"] >= n - 4 and c[e["i"]].t >= since_ms and e["disp_i"] is not None:
            return True, f"TTF {e['kind']} confirmation"
    x = c[-1]
    rng = (x.h - x.l) or 1e-9
    if d == 1 and x.c > x.o and x.l <= zone["hi"] and x.c >= zone["ce"] and (min(x.o, x.c) - x.l) / rng >= 0.35:
        return True, "TTF bullish rejection from zone"
    if d == -1 and x.c < x.o and x.h >= zone["lo"] and x.c <= zone["ce"] and (x.h - max(x.o, x.c)) / rng >= 0.35:
        return True, "TTF bearish rejection from zone"
    return False, "awaiting trigger"


def entry_state(ctx, zone, d, entry):
    mid, a_t = ctx["price"], ctx["ttf"]["a"]
    if zone.get("inv_ms"):
        return None, "zone invalidated"
    if (d == 1 and mid < zone["lo"] - 0.1 * a_t) or (d == -1 and mid > zone["hi"] + 0.1 * a_t):
        return None, "price already beyond zone"
    ce_ms = zone.get("ce_ms")
    tfm = zone.get("tf_ms", TF_MS[ctx["stf"]["tf"]])
    recent = ce_ms is not None and ce_ms >= ctx["now"] - 3 * tfm
    if ce_ms is not None and not recent:
        return None, "zone already mitigated"
    behind = (mid - entry) * d > 0.1 * a_t
    if behind and not recent:
        return "LIMIT", entry
    ok, why = ttf_confirm(ctx, zone, d, ce_ms or ctx["now"] - 6 * TF_MS[ctx["ttf"]["tf"]])
    if not ok:
        return None, "in zone - " + why
    inside = (zone["lo"] - 0.1 * a_t <= mid <= zone["hi"] + 0.5 * a_t) if d == 1 else \
             (zone["lo"] - 0.5 * a_t <= mid <= zone["hi"] + 0.1 * a_t)
    if not inside:
        return None, "price left zone"
    return "MARKET", mid


def pick_tp(ctx, d, entry, risk, extra=()):
    a, cfg = ctx["stf"]["a"], ctx["cfg"]
    buf = 0.1 * ctx["ttf"]["a"] + (ctx["spread"] or 0) / 2
    cands = []
    for lv in list(ctx["levels"]) + list(extra):
        if lv.get("fp") is not None:
            continue
        p = lv["price"]
        if d == 1 and lv["side"] == "BSL" and p > entry:
            tp = p - buf
        elif d == -1 and lv["side"] == "SSL" and p < entry:
            tp = p + buf
        else:
            continue
        reward = (tp - entry) * d
        if 0 < reward <= cfg["max_tp_atr"] * a:
            cands.append((reward, tp, lv))
    cands.sort(key=lambda t: t[0])
    for pref in (PREF_RR, MIN_RR):
        for reward, tp, lv in cands:
            if reward / risk >= pref:
                return tp, lv, reward / risk
    return None


def refine_with_ttf(ctx, zone, d, entry):
    """Use a lower-timeframe FVG sitting inside the setup zone for a tighter execution price."""
    A = ctx["ttf"]
    if A["tf"] == zone.get("tf"):
        return entry, None
    best = None
    for z in A["fvgs"]:
        if z["dir"] != d or z["inv_i"] is not None or z["ce_i"] is not None:
            continue
        if z["lo"] >= zone["lo"] - 1e-9 and z["hi"] <= zone["hi"] + 1e-9 and A["c"][z["i"]].t >= ctx["now"] - 18 * TF_MS[A["tf"]]:
            if best is None or abs(z["ce"] - entry) < abs(best["ce"] - entry):
                best = z
    if best and (ctx["price"] - best["ce"]) * d > 0.1 * A["a"]:
        return best["ce"], f"entry refined to {A['tf']} FVG"
    return entry, None


def grade_of(score: float) -> str:
    return "A+" if score >= 88 else "A" if score >= 80 else "B" if score >= 70 else "C"


def required_score(state_adapt: dict, pname: str, model: str, regime: str) -> float:
    off = state_adapt.get("offsets", {})
    extra = off.get(f"profile:{pname}", 0) + off.get(f"model:{model}", 0) + off.get(f"regime:{regime}", 0)
    return BASE_MIN_SCORE + min(12, max(0, extra))


def regime_rule(regime: str, model: str) -> str:
    """#8: configured mode ("ok" | "penalty" | "block") for this regime/model. Unknown/bad config fails open to "ok"."""
    try:
        if not REGIME_GATE:
            return "ok"
        mode = REGIME_MODEL_RULES.get(regime, {}).get(model, "ok")
        return mode if mode in ("ok", "penalty", "block") else "ok"
    except Exception as e:
        log.error("Regime rule lookup failed (fail open): %s", e)
        return "ok"


def regime_adjustment(regime: str, model: str):
    """#8: (extra_score, blocked). A "penalty" rule becomes a hard block when REGIME_GATE_MODE == "block"."""
    mode = regime_rule(regime, model)
    if mode == "block" or (mode == "penalty" and REGIME_GATE_MODE == "block"):
        return 0.0, True
    if mode == "penalty":
        return float(REGIME_PENALTY), False
    return 0.0, False


# ---- #5 cost model ----
def swap_charges(start_ms: int, end_ms: int) -> int:
    """Number of swap charge times crossed while the position was open."""
    return max(0, int(end_ms // SWAP_INTERVAL_MS - start_ms // SWAP_INTERVAL_MS))


def trade_cost(o: dict, outcome: str, swaps: int) -> float:
    """Round-trip cost in price units. outcome: TP (maker exit), SL (taker + stop slippage), TIME (market exit)."""
    market = o.get("mode") == "MARKET"
    spread = o.get("spread")
    spread = COST_DEFAULT_SPREAD if spread is None else spread
    exit_px = o["tp"] if outcome == "TP" else o["sl"] if outcome == "SL" else o.get("exit_px") or o["entry"]
    fees = (o["entry"] * (FEE_TAKER_BPS if market else FEE_MAKER_BPS)
            + exit_px * (FEE_MAKER_BPS if outcome == "TP" else FEE_TAKER_BPS)) / 10_000
    slip = SLIPPAGE_ENTRY_MARKET if market else 0.0
    slip += SLIPPAGE_STOP if outcome == "SL" else SLIPPAGE_ENTRY_MARKET if outcome == "TIME" else 0.0
    swap = o["entry"] * SWAP_DAILY_BPS / 10_000 * SWAP_INTERVAL_MS / 86_400_000 * swaps
    return fees + spread / 2 + slip + swap


def planned_cost_r(o: dict) -> float:
    """Cost of the stop-out path divided by risk (used by the gate in assemble())."""
    swaps = 0
    if SWAP_IN_COST_GATE:
        swaps = math.ceil(PROFILES[o["profile"]]["max_hold_min"] * 60_000 / SWAP_INTERVAL_MS)
    return trade_cost(o, "SL", swaps) / abs(o["entry"] - o["sl"])


def net_r(o: dict, outcome: str, r_gross: float, ts: int) -> float:
    """r_gross minus realised costs. Unfilled outcomes cost nothing. Fails open to r_gross."""
    if not COST_MODEL_ENABLED or outcome not in ("TP", "SL", "TIME"):
        return round(r_gross, 3)
    try:
        start = o.get("filled_ms") or ts
        cost = trade_cost(o, outcome, swap_charges(start, ts))
        return round(r_gross - cost / abs(o["entry"] - o["sl"]), 3)
    except Exception as e:
        log.error("Cost calculation failed for %s: %s", o.get("id"), e)
        return round(r_gross, 3)


def assemble(ctx, model, d, zone, anchor, dealing, parts, key, notes, extra=(), tf_zone_vol=False):
    cfg, a_s, a_t = ctx["cfg"], ctx["stf"]["a"], ctx["ttf"]["a"]
    mid, sp = ctx["price"], ctx["spread"] or 0.0
    lo, hi = dealing
    if hi - lo <= 0:
        return rej(ctx, "invalid dealing range")
    eq = (lo + hi) / 2
    entry = zone.get("entry", zone["ce"])
    if d == 1 and entry > eq:
        if zone["lo"] > eq:
            return rej(ctx, "entry in premium (buy)")
        entry = (zone["lo"] + min(zone["hi"], eq)) / 2
    if d == -1 and entry < eq:
        if zone["hi"] < eq:
            return rej(ctx, "entry in discount (sell)")
        entry = (zone["hi"] + max(zone["lo"], eq)) / 2
    note_ref = None
    if "entry" not in zone:
        entry, note_ref = refine_with_ttf(ctx, zone, d, entry)
        if note_ref:
            notes = notes + [note_ref]
    retest = entry                      # #10: zone CE / refined entry, before entry_state may switch to market price
    mode, val = entry_state(ctx, zone, d, entry)
    if mode is None:
        return rej(ctx, val)
    entry = val
    if (d == 1 and entry > eq + 1e-9) or (d == -1 and entry < eq - 1e-9):
        return rej(ctx, "execution price outside discount/premium")
    market_blocked = False
    if mode == "MARKET" and MARKET_AS_LIMIT:   # #10: same distance rules a native limit must satisfy
        gap = (mid - retest) * d
        if (0.1 * a_t <= gap <= cfg["max_entry_dist_atr"] * a_s
                and not ((d == 1 and retest > eq + 1e-9) or (d == -1 and retest < eq - 1e-9))):
            mode, entry = "LIMIT", retest
            notes = notes + ["market setup converted to limit at retest"]
        else:
            market_blocked = True
    if mode == "LIMIT":
        dist = (mid - entry) * d
        if dist < 0.1 * a_t:
            return rej(ctx, "limit entry too close to market")
        if dist > cfg["max_entry_dist_atr"] * a_s:
            return rej(ctx, "entry too far from price")
    buf = 0.2 * a_s + sp
    base = min(anchor, zone["lo"]) if d == 1 else max(anchor, zone["hi"])
    sl = base - buf * d
    min_r = cfg["min_risk_atr"] * a_s
    if abs(entry - sl) < min_r:
        sl = entry - min_r * d
    risk = abs(entry - sl)
    if risk > cfg["max_risk_atr"] * a_s:
        return rej(ctx, "structural stop too wide")
    t = pick_tp(ctx, d, entry, risk, extra)
    if t is None:
        return rej(ctx, "no opposing-liquidity target with RR >= min")
    tp, tlv, _ = t
    entry, sl, tp = round(entry, 2), round(sl, 2), round(tp, 2)
    risk = abs(entry - sl)
    if risk <= 0 or (tp - entry) * d <= 0 or (entry - sl) * d <= 0:
        return rej(ctx, "directional validation failed")
    rr = abs(tp - entry) / risk
    if rr < MIN_RR:
        return rej(ctx, "RR below minimum after rounding")
    # ---- scoring (transparent) ----
    p = dict(parts)
    zk = {"FVG": 5, "OB": 6, "MB": 5, "BB": 7, "IFVG": 5, "UNICORN": 10, "RB": 3, "OTE": 4}.get(zone["kind"], 4)
    zs = zone["hi"] - zone["lo"]
    p["zone"] = zk + (3 if 0.2 * a_s <= zs <= 2.5 * a_s else 0) + (2 if zone.get("ce_ms") is None else 0)
    for A in (ctx["stf"], ctx["htf"]):
        if any(z["dir"] == d and z["inv_i"] is None and z["ce_i"] is None and z["lo"] <= zone["hi"] and z["hi"] >= zone["lo"]
               for z in A["fvgs"] + A["obs"]
               if not (z["lo"] == zone["lo"] and z["hi"] == zone["hi"] and z["dir"] == zone["dir"])):
            p["zone"] += 3 if A is ctx["stf"] else 2
            break
    pos = ((entry - lo) / (hi - lo)) if d == 1 else ((hi - entry) / (hi - lo))
    p["pd"] = 4 + (2 if pos <= 0.38 else 0)
    ob_lo, ob_hi = ote_band(dealing, d)
    if ob_lo <= entry <= ob_hi:
        p["ote"] = 6
    elif zone["lo"] <= ob_hi and zone["hi"] >= ob_lo:
        p["ote"] = 3
    f = flags_at(ctx["now"])
    p["session"] = (6 if f["kz"] else 0) + (3 if f["sb"] else 0) + (2 if f["overlap"] else 0) - (3 if f["asian"] else 0)
    p["rr"] = (5 if rr >= 2 else 2) + (3 if rr >= 3 else 0)
    p["data"] = (2 if (ctx["spread"] is None or ctx["spread"] <= 0.12 * a_s) else 0) + (2 if tf_zone_vol else 0)
    score = min(100.0, float(sum(p.values())))
    cand = {"model": model, "profile": ctx["profile"], "dir": "BUY" if d == 1 else "SELL", "d": d,
            "entry": entry, "sl": sl, "tp": tp, "rr": round(rr, 2), "risk": round(risk, 2), "mode": mode,
            "zone_kind": zone["kind"], "zone": [round(zone["lo"], 2), round(zone["hi"], 2)],
            "score": score, "grade": grade_of(score), "parts": p, "notes": notes, "event_key": key,
            "target": f"{tlv['kind']}@{px(tlv['price'])}", "regime": ctx["regime"], "session": f["label"],
            "atr_stf": round(a_s, 3), "spread": ctx["spread"]}
    if market_blocked:   # #10: no valid retest limit -> not sent, paper-tracked (as the MARKET it would have been)
        ctx.setdefault("gated", []).append((cand, "gate:market"))
        return rej(ctx, "market entry and no valid retest limit (MARKET_AS_LIMIT)")
    if COST_MODEL_ENABLED and COST_GATE_ENABLED:
        try:
            cost_r = planned_cost_r(cand)
            cand["cost_r"] = round(cost_r, 3)
            if cost_r > MAX_COST_R:
                ctx.setdefault("gated", []).append((cand, "gate:cost"))
                return rej(ctx, "round-trip cost above MAX_COST_R")
        except Exception as e:  # fail open
            log.error("Cost gate failed (allowing candidate): %s", e)
    return cand


def vol_support(A, idx) -> bool:
    c = A["c"]
    if idx is None or idx < 21 or idx >= len(c):
        return False
    avg = sum(x.v for x in c[idx - 20:idx]) / 20
    return avg > 0 and c[idx].v >= avg


def event_key(d, level, ts):
    return f"{'B' if d == 1 else 'S'}:{round(level)}:{ts // (6 * 3600_000)}"


# =============================================================================
# 10. TRADE MODELS
# =============================================================================
def gather_zones(ctx, A, spec, d, sw, ev):
    zones = []
    kinds = spec["zones"]
    c, n = A["c"], len(A["c"])
    if "FVG" in kinds or "UNICORN" in kinds:
        for z in A["fvgs"]:
            if z["dir"] == d and z["mid_i"] >= sw["j"] and z["i"] <= ev["i"] + 2 and z["inv_i"] is None:
                if "FVG" in kinds:
                    zones.append(dict(z))
    if "OB" in kinds:
        for z in A["obs"]:
            if z["dir"] == d and z["ev"] is ev and z["inv_i"] is None:
                zones.append(dict(z))
    if "BB" in kinds or "UNICORN" in kinds:
        for b in A["bbs"]:
            if b["dir"] != d or b["inv_i"] is not None or b["flip_i"] < sw["j"] or b["flip_ev"] is None:
                continue
            if "BB" in kinds:
                zones.append(dict(b))
            if "UNICORN" in kinds:
                for f in A["fvgs"]:
                    if f["dir"] == d and f["inv_i"] is None and f["i"] >= sw["j"] and f["lo"] < b["hi"] and f["hi"] > b["lo"]:
                        lo_, hi_ = max(f["lo"], b["lo"]), min(f["hi"], b["hi"])
                        if hi_ - lo_ > 0.05 * A["a"]:
                            u = {"kind": "UNICORN", "dir": d, "lo": lo_, "hi": hi_, "ce": (lo_ + hi_) / 2, "i": f["i"],
                                 "ce_ms": None, "inv_ms": None, "tf_ms": b["tf_ms"], "tf": b["tf"]}
                            tail = c[max(f["i"], b["i"]) + 1:]
                            for x in tail:
                                if (d == 1 and x.l <= u["ce"]) or (d == -1 and x.h >= u["ce"]):
                                    u["ce_ms"] = x.t
                                    break
                            zones.append(u)
    if "RB" in kinds and sw["wick"] >= 0.5:
        x = c[sw["j"]]
        if d == 1:
            lo_, hi_ = x.l, min(x.o, x.c)
        else:
            lo_, hi_ = max(x.o, x.c), x.h
        if hi_ - lo_ > 0.1 * A["a"]:
            z = {"kind": "RB", "dir": d, "lo": lo_, "hi": hi_, "ce": (lo_ + hi_) / 2, "i": sw["j"]}
            lifecycle(c, z, sw["j"] + 1, A["tf"])
            zones.append(z)
    return zones


def mss_disp_ok(A: dict, e: dict, d: int, sweep_j: int) -> bool:
    """#9: does a displacement candle of at least A['mss_disp_min'] x ATR exist between the sweep and the break?
    At the live default (<= DISP_ATR) the structure scan already guarantees it, so this is a no-op."""
    m = A.get("mss_disp_min", DISP_ATR)
    if m <= DISP_ATR:
        return True
    return any(is_disp(A["c"], A["atr"], j, d, m) for j in range(max(sweep_j, e["disp_i"]), e["i"] + 1))


def core_reversal(ctx, spec, d):
    cfg = ctx["cfg"]
    A = ctx[spec.get("tf", "stf")]
    c, n, atr = A["c"], len(A["c"]), A["atr"]
    lb, age, mw = spec.get("lb", cfg["sweep_lb"]), spec.get("age", cfg["setup_age"]), spec.get("mss_window", cfg["mss_window"])
    if spec.get("sweeper"):
        sweeps = spec["sweeper"](ctx, A, d)
    else:
        lv = [l for l in ctx["levels"] if spec["level_ok"](l)]
        sweeps = find_sweeps(c, atr, lv, d, max(1, n - lb), spec.get("reclaim", 2))
    if not sweeps:
        return rej(ctx, "no confirmed liquidity sweep")
    all_sweeps = find_sweeps(c, atr, [l for l in ctx["levels"] if l["scope"] == "internal"], d, max(1, n - lb))
    best = None
    for sw in sorted(sweeps, key=lambda s: -s["j"])[:4]:
        ev = next((e for e in A["ev_i"] if e["dir"] == d and sw["r"] <= e["i"] <= sw["j"] + mw
                   and e["disp_i"] is not None and e["disp_i"] >= sw["j"] and mss_disp_ok(A, e, d, sw["j"])), None)
        if ev is None:
            rej(ctx, "no displacement + structure break after sweep")
            continue
        if n - 1 - ev["i"] > age:
            rej(ctx, "setup stale")
            continue
        ok, hp, hn = htf_rule(ctx, d, sw)
        if not ok:
            rej(ctx, hn)
            continue
        if d == 1:
            dealing = (sw["extreme"], max(x.h for x in c[sw["j"]:]))
        else:
            dealing = (min(x.l for x in c[sw["j"]:]), sw["extreme"])
        if dealing[1] - dealing[0] < 1.2 * A["a"]:
            rej(ctx, "dealing range too small")
            continue
        notes = [hn, f"{sw['kind']} {sw['scope']} sweep @ {px(sw['level'])}", f"{ev['kind']} with displacement {ev['disp']:.1f}xATR"]
        parts = {"htf": hp,
                 "sweep": (12 if sw["scope"] == "external" else 6 if sw["scope"] == "internal" else 8) + min(4, round(4 * sw["wick"])),
                 "struct": (10 if ev["kind"] == "MSS" else 7) + min(8, round(4 * ev["disp"]))}
        if any(s2["scope"] == "internal" and 0 < sw["j"] - s2["j"] <= 8 for s2 in all_sweeps):
            parts["induce"] = 3
            notes.append("inducement taken")
        extra = []
        gate = spec.get("gate")
        gate_info = {}
        for z in gather_zones(ctx, A, spec, d, sw, ev):
            zz = z
            if gate:
                ok2, why, bonus, zo, ex = gate(ctx, d, sw, ev, z, dealing)
                if not ok2:
                    rej(ctx, why)
                    continue
                if zo:
                    zz = zo
                parts_z = dict(parts, gate=bonus)
                extra = ex
            else:
                parts_z = parts
            cand = assemble(ctx, spec["name"], d, zz, sw["extreme"], dealing, parts_z,
                            event_key(d, sw["level"], sw["ts"]), notes + [f"zone {zz['kind']}"], extra,
                            vol_support(A, ev["disp_i"]))
            if cand and (best is None or (cand["score"], cand["rr"]) > (best["score"], best["rr"])):
                best = cand
    return best


# ---- model gates / sweepers -------------------------------------------------
def gate_sb(ctx, d, sw, ev, z, dealing):
    if z["kind"] != "FVG":
        return False, "SB needs FVG", 0, None, []
    A = ctx["ttf"]
    f = flags_at(A["c"][z["i"]].t + TF_MS[A["tf"]])
    if not f["sb"]:
        return False, "FVG not formed inside a Silver Bullet window", 0, None, []
    if ctx["now"] > f["sb_end"] + 20 * 60_000:
        return False, "Silver Bullet window elapsed", 0, None, []
    return True, "", 5, None, []


def gate_2022(ctx, d, sw, ev, z, dealing):
    A = ctx["stf"]
    f = flags_at(A["c"][ev["i"]].t)
    if not f["kz"]:
        return False, "ICT2022: MSS outside kill zone", 0, None, []
    if sw["scope"] != "external":
        return False, "ICT2022 needs external liquidity raid", 0, None, []
    b_lo, b_hi = ote_band(dealing, d)
    lo_, hi_ = max(z["lo"], b_lo), min(z["hi"], b_hi)
    if hi_ <= lo_:
        return False, "ICT2022: zone outside OTE band", 0, None, []
    lvl = dealing[1] - 0.705 * (dealing[1] - dealing[0]) if d == 1 else dealing[0] + 0.705 * (dealing[1] - dealing[0])
    ent = min(max(lvl, lo_), hi_)
    zz = dict(z)
    zz["entry"] = ent
    return True, "", 6, zz, []


def gate_judas(ctx, d, sw, ev, z, dealing):
    h = flags_at(sw["ts"])["h"]
    asia = sw["kind"].startswith("ASIA") and 0 <= h < 8
    lon = sw["kind"].startswith("LON") and 7 <= h < 12
    if not (asia or lon):
        return False, "Judas: sweep outside session-open window", 0, None, []
    if ctx["bias"]["dir"] == -d:
        return False, "Judas against HTF bias", 0, None, []
    return True, "", 4, None, []


def gate_po3(ctx, d, sw, ev, z, dealing):
    if ctx["bias"]["dir"] != d:
        return False, "PO3 needs HTF alignment", 0, None, []
    h = flags_at(sw["ts"])["h"]
    if not (0 <= h < 12):
        return False, "PO3 manipulation outside London/NY open", 0, None, []
    op, hh = ctx["daily_open"], ctx["D"].get("1h")
    asia_h = next((l for l in ctx["levels"] if l["kind"] == "ASIA_H"), None)
    asia_l = next((l for l in ctx["levels"] if l["kind"] == "ASIA_L"), None)
    if not (op and hh and asia_h and asia_l):
        return False, "PO3 data missing", 0, None, []
    if asia_h["price"] - asia_l["price"] > 1.5 * hh["a"]:
        return False, "PO3: Asian accumulation range not tight", 0, None, []
    ent = z.get("entry", z["ce"])
    if (d == 1 and ent >= op) or (d == -1 and ent <= op):
        return False, "PO3: entry not beyond daily open", 0, None, []
    return True, "", 5, None, []


def gate_mm(ctx, d, sw, ev, z, dealing):
    A = ctx["stf"]
    pos = ctx["htf_pos"]
    if pos is None or (d == 1 and pos > 0.5) or (d == -1 and pos < 0.5):
        return False, "MM model: not at HTF discount/premium", 0, None, []
    if sw["scope"] != "external":
        return False, "MM model needs external liquidity raid", 0, None, []
    pre = [s for s in A["sw_x"] if s.i < sw["j"]]
    hs, ls = [s for s in pre if s.kind == "H"][-3:], [s for s in pre if s.kind == "L"][-3:]
    if len(hs) < 3 or len(ls) < 3:
        return False, "MM model: no prior price program", 0, None, []
    if d == 1:
        ok = hs[0].price > hs[1].price > hs[2].price and ls[0].price > ls[1].price > ls[2].price
        origin = {"price": hs[0].price, "side": "BSL", "kind": "MM_ORIGIN", "scope": "external"}
    else:
        ok = hs[0].price < hs[1].price < hs[2].price and ls[0].price < ls[1].price < ls[2].price
        origin = {"price": ls[0].price, "side": "SSL", "kind": "MM_ORIGIN", "scope": "external"}
    if not ok:
        return False, "MM model: no 3-leg sell/buy program", 0, None, []
    return True, "", 6, None, [origin]


def sweeper_turtle(ctx, A, d):
    c, n, atr = A["c"], len(A["c"]), A["atr"]
    out = []
    for j in range(max(25, n - ctx["cfg"]["sweep_lb"]), n):
        win = c[j - 20:j - 2]
        x = c[j]
        a = _a(atr, j)
        if d == 1:
            L = min(w.l for w in win)
            if x.l < L - 0.03 * a and x.c > L and (min(x.o, x.c) - x.l) / ((x.h - x.l) or 1e-9) >= 0.4 \
                    and min(range(len(win)), key=lambda q: win[q].l) <= len(win) - 3 \
                    and not any(w.l < L for w in c[j - 2:j]):
                out.append({"dir": 1, "j": j, "r": j, "level": L, "kind": "RNG_L", "scope": "range", "extreme": x.l,
                            "wick": (min(x.o, x.c) - x.l) / ((x.h - x.l) or 1e-9), "ts": x.t})
        else:
            L = max(w.h for w in win)
            if x.h > L + 0.03 * a and x.c < L and (x.h - max(x.o, x.c)) / ((x.h - x.l) or 1e-9) >= 0.4 \
                    and max(range(len(win)), key=lambda q: win[q].h) <= len(win) - 3 \
                    and not any(w.h > L for w in c[j - 2:j]):
                out.append({"dir": -1, "j": j, "r": j, "level": L, "kind": "RNG_H", "scope": "range", "extreme": x.h,
                            "wick": (x.h - max(x.o, x.c)) / ((x.h - x.l) or 1e-9), "ts": x.t})
    return out


ANY = lambda l: True
REVERSAL_SPECS = [
    {"name": "SILVER_BULLET", "tf": "ttf", "zones": ["FVG"], "level_ok": ANY, "gate": gate_sb,
     "lb": 24, "age": 12, "mss_window": 8},
    {"name": "ICT_2022", "zones": ["FVG"], "level_ok": lambda l: l["scope"] == "external", "gate": gate_2022},
    {"name": "JUDAS_SWING", "zones": ["FVG", "OB"], "profiles": {"SCALP", "INTRADAY"},
     "level_ok": lambda l: l["kind"] in ("ASIA_H", "ASIA_L", "LON_H", "LON_L"), "gate": gate_judas},
    {"name": "TURTLE_SOUP", "zones": ["FVG", "OB", "RB"], "level_ok": ANY, "sweeper": sweeper_turtle},
    {"name": "MARKET_MAKER_MODEL", "zones": ["FVG", "OB", "BB"], "level_ok": lambda l: l["scope"] == "external",
     "gate": gate_mm},
    {"name": "POWER_OF_THREE", "zones": ["FVG", "OB"], "profiles": {"SCALP", "INTRADAY"},
     "level_ok": lambda l: l["kind"] in ("ASIA_H", "ASIA_L"), "gate": gate_po3},
    {"name": "LIQ_SWEEP_MSS_FVG", "zones": ["FVG"], "level_ok": ANY},
    {"name": "BREAKER_BLOCK", "zones": ["BB"], "level_ok": ANY},
    {"name": "UNICORN", "zones": ["UNICORN"], "level_ok": ANY},
]


def model_fvg_continuation(ctx, d):
    A, cfg = ctx["stf"], ctx["cfg"]
    c, n = A["c"], len(A["c"])
    if ctx["bias"]["dir"] != d:
        return rej(ctx, "FVGC needs HTF alignment")
    if not A["ev_x"] or A["ev_x"][-1]["dir"] != d:
        return rej(ctx, "FVGC: external STF structure not aligned")
    best = None
    for ev in reversed(A["ev_i"][-6:]):
        if ev["dir"] != d or ev["kind"] != "BOS" or ev["disp_i"] is None or ev["prot"] is None:
            continue
        if n - 1 - ev["i"] > cfg["setup_age"]:
            continue
        for z in A["fvgs"]:
            if z["dir"] != d or z["inv_i"] is not None or z["mid_i"] < ev["disp_i"] - 1 or z["i"] > ev["i"] + 2:
                continue
            p = ev["prot"]
            if d == 1:
                dealing = (p.price, max(x.h for x in c[p.i:]))
            else:
                dealing = (min(x.l for x in c[p.i:]), p.price)
            if dealing[1] - dealing[0] < 1.5 * A["a"]:
                continue
            parts = {"htf": 15, "sweep": 0, "struct": 8 + min(8, round(4 * ev["disp"])), "cont": 8}
            cand = assemble(ctx, "FVG_CONTINUATION", d, dict(z), p.price, dealing, parts,
                            event_key(d, p.price, c[p.i].t), ["HTF aligned", f"BOS displacement {ev['disp']:.1f}xATR",
                                                              "continuation FVG"], (), vol_support(A, ev["disp_i"]))
            if cand and (best is None or cand["score"] > best["score"]):
                best = cand
    return best or rej(ctx, "FVGC: no valid continuation setup")


def model_ote(ctx, d):
    A, cfg = ctx["stf"], ctx["cfg"]
    c, n = A["c"], len(A["c"])
    best = None
    for ev in reversed(A["ev_i"][-5:]):
        if ev["dir"] != d or ev["disp_i"] is None or ev["prot"] is None or n - 1 - ev["i"] > cfg["setup_age"]:
            continue
        ok, hp, hn = htf_rule(ctx, d, None)
        if not ok:
            return rej(ctx, "OTE: " + hn)
        p = ev["prot"]
        dealing = (p.price, max(x.h for x in c[p.i:])) if d == 1 else (min(x.l for x in c[p.i:]), p.price)
        if dealing[1] - dealing[0] < 2.5 * A["a"]:
            continue
        b_lo, b_hi = ote_band(dealing, d)
        lvl = dealing[1] - 0.705 * (dealing[1] - dealing[0]) if d == 1 else dealing[0] + 0.705 * (dealing[1] - dealing[0])
        pois = [z for z in A["fvgs"] + A["obs"] + A["bbs"] if z["dir"] == d and z["inv_i"] is None
                and z["lo"] <= b_hi and z["hi"] >= b_lo]
        zone = {"kind": "OTE", "dir": d, "lo": b_lo, "hi": b_hi, "ce": lvl, "entry": lvl, "ce_ms": None,
                "inv_ms": None, "tf_ms": TF_MS[A["tf"]], "tf": A["tf"]}
        # retrace already through the band without a confirmed bounce => skip
        if any((x.l <= b_lo if d == 1 else x.h >= b_hi) for x in c[ev["i"] + 1:]):
            rej(ctx, "OTE band already violated")
            continue
        parts = {"htf": hp, "sweep": 0, "struct": (10 if ev["kind"] == "MSS" else 7) + min(8, round(4 * ev["disp"])),
                 "poi": 4 if pois else 0}
        cand = assemble(ctx, "OPTIMAL_TRADE_ENTRY", d, zone, p.price, dealing, parts,
                        event_key(d, p.price, c[p.i].t), [hn, f"{ev['kind']} leg {dealing[1]-dealing[0]:.1f} pts",
                                                         "OTE 0.705" + (" + POI overlap" if pois else "")],
                        (), vol_support(A, ev["disp_i"]))
        if cand and (best is None or cand["score"] > best["score"]):
            best = cand
    return best or rej(ctx, "OTE: no valid leg/retrace")


def evaluate_models(ctx) -> list:
    out = []
    pname = ctx["profile"]
    for d in (1, -1):
        runners = [(s["name"], (lambda s=s, d=d: core_reversal(ctx, s, d)))
                   for s in REVERSAL_SPECS if pname in s.get("profiles", set(PROFILES))]
        runners.append(("FVG_CONTINUATION", lambda d=d: model_fvg_continuation(ctx, d)))
        runners.append(("OPTIMAL_TRADE_ENTRY", lambda d=d: model_ote(ctx, d)))
        for name, fn in runners:
            try:
                r = fn()
            except Exception as e:  # a single model must never crash the scan
                log.error("Model %s/%s crashed: %s", pname, name, e)
                log.debug(traceback.format_exc())
                continue
            if r:
                out.append(r)
    return out


# =============================================================================
# 10b. VOLATILITY / NEWS FILTER (#6)
# =============================================================================
_blackout_logged = False


def load_blackouts() -> list:
    """[(from_ms, to_ms, label)]. Whole lines starting with // are ignored. Missing/invalid = none."""
    global _blackout_logged
    out, problem = [], None
    try:
        text = BLACKOUT_PATH.read_text(encoding="utf-8-sig")
        items = json.loads("\n".join(l for l in text.splitlines() if not l.lstrip().startswith("//")))
        if not isinstance(items, list):
            raise ValueError("root is not a list")
        for it in items:
            try:
                start = datetime.fromisoformat(it["start_utc"].replace("Z", "+00:00"))
                if start.tzinfo is None:
                    start = start.replace(tzinfo=timezone.utc)
                ms = int(start.timestamp() * 1000)
                out.append((ms - int(float(it.get("before_min", BLACKOUT_DEFAULT_BEFORE_MIN)) * 60_000),
                            ms + int(float(it.get("after_min", BLACKOUT_DEFAULT_AFTER_MIN)) * 60_000),
                            str(it.get("label", "news"))))
            except Exception as e:
                problem = f"bad entry skipped ({type(e).__name__}: {e})"
    except FileNotFoundError:
        problem = "file not found"
    except Exception as e:
        problem = f"unreadable ({type(e).__name__}: {e})"
    if problem and not _blackout_logged:
        _blackout_logged = True
        log.warning("Blackout calendar %s: %s", BLACKOUT_PATH, problem)
    return out


def spike_reason(c: list, tf: str, lookback: int, now: int):
    """Reason string if a recent closed candle of `c` is a volatility spike, else None."""
    tf_ms = TF_MS[tf]
    c = [x for x in c if x.t + tf_ms <= now]
    atr = atr_series(c)
    for i in range(len(c) - 1, 14, -1):
        recent = len(c) - i <= lookback
        cooling = now < c[i].t + tf_ms + VOL_SPIKE_COOLDOWN_MIN * 60_000
        if not (recent or cooling):
            break
        prior = atr[i - 1]
        if prior and c[i].h - c[i].l > VOL_SPIKE_ATR * prior:
            return f"{tf} range {(c[i].h - c[i].l) / prior:.1f}x ATR"
    return None


def news_vol_block(D_raw: dict, now: int):
    """(shadow_reason, detail) if new signals are blocked, else None. Each check fails open."""
    if BLACKOUT_GATE:
        try:
            for lo, hi, label in load_blackouts():
                if lo <= now <= hi:
                    return "gate:blackout", f"news blackout: {label}"
        except Exception as e:
            log.error("Blackout check failed (fail open): %s", e)
    if VOL_SPIKE_GATE:
        for tf, lookback in (("5m", VOL_SPIKE_LOOKBACK_5M), ("15m", VOL_SPIKE_LOOKBACK_15M)):
            try:
                why = spike_reason(D_raw.get(tf, ([],))[0], tf, lookback, now)
                if why:
                    return "gate:volatility", why
            except Exception as e:
                log.error("Volatility check failed on %s (fail open): %s", tf, e)
    return None


def blackout_invalidations(st: dict, inval: dict, now: int):
    """Add unfilled LIMITs that overlap a blackout to the #4 invalidation map."""
    if not (BLACKOUT_GATE and BLACKOUT_CANCEL_PENDING):
        return
    windows = load_blackouts()
    for o in [x for x in st["active"] if x.get("delivered")] + st["shadow"]["open"]:
        # a shadow created BY the blackout gate must live on, or the gate could never be measured
        if o.get("filled") or o.get("mode") != "LIMIT" or o.get("reason") == "gate:blackout":
            continue
        for lo, hi, label in windows:
            ms = max(lo, o["created_ms"])
            if lo <= now and hi > o["created_ms"] and ms < o["expires_ms"]:
                if o["id"] not in inval or ms < inval[o["id"]][0]:
                    inval[o["id"]] = (ms, f"news blackout: {label}")


# =============================================================================
# 10c. MARKET-CLOSED / ILLIQUID WINDOWS (#7)
# =============================================================================
_hours_logged = False


def ny_wall_ms(d: date, hhmm: str) -> int:
    """UTC ms of New York wall-clock `hhmm` on date `d` (DST safe; compared as timestamps, never as aware datetimes)."""
    h, m = hhmm.split(":")
    return int(datetime.combine(d, dtime(int(h), int(m)), TZ_NY).timestamp() * 1000)


def market_hours_windows(now: int) -> list:
    """[(start_ms, end_ms, label)] of configured no-signal windows that start within the last 8 NY days."""
    global _hours_logged
    base = ny_dt(now).date()
    out = []
    for rule in NO_SIGNAL_WINDOWS_NY:
        try:
            days, off = tuple(rule["days"]), int(rule.get("end_day_offset", 0))
            for k in range(0, 8):
                d = base - timedelta(days=k)
                if d.weekday() not in days:
                    continue
                lo, hi = ny_wall_ms(d, rule["start"]), ny_wall_ms(d + timedelta(days=off), rule["end"])
                if hi <= lo:
                    raise ValueError("window ends before it starts")
                out.append((lo, hi, str(rule.get("label", "closed"))))
        except Exception as e:
            if not _hours_logged:
                _hours_logged = True
                log.warning("Bad NO_SIGNAL_WINDOWS_NY rule %r skipped (%s: %s)", rule, type(e).__name__, e)
    return out


def market_hours_block(now: int):
    """(shadow_reason, detail) if `now` is inside a no-signal window or its reopen quiet period, else None. Fails open."""
    if not MARKET_HOURS_GATE:
        return None
    try:
        quiet = max(0, REOPEN_QUIET_MIN) * 60_000
        for lo, hi, label in market_hours_windows(now):
            if lo <= now < hi:
                return "gate:hours", f"market closed ({label}, reopens {ny_dt(hi):%a %H:%M} NY)"
            if quiet and hi <= now < hi + quiet:
                return "gate:hours", f"reopen quiet period after {label} (until {ny_dt(hi + quiet):%a %H:%M} NY)"
    except Exception as e:
        log.error("Market-hours check failed (fail open): %s", e)
    return None


def diagnose_hours(c5: list) -> str:
    """Per New York weekday+hour: avg volume, avg range and 5m gap rate (missing candles / expected). Pure, read-only."""
    step = TF_MS["5m"]
    if len(c5) < 50:
        return "Not enough 5m candles for a diagnosis."
    have = {x.t: x for x in c5}
    cells = {}                                  # (dow, hour) -> [expected, present, vol, rng, gated]
    for t in range(c5[0].t, c5[-1].t + 1, step):
        n = ny_dt(t)
        cell = cells.setdefault((n.weekday(), n.hour), [0, 0, 0.0, 0.0, 0])
        cell[0] += 1
        cell[4] += 1 if market_hours_block(t) else 0
        x = have.get(t)
        if x:
            cell[1] += 1
            cell[2] += x.v
            cell[3] += x.h - x.l
    allv = [v[2] / v[1] for v in cells.values() if v[1]]
    mean_v = sum(allv) / len(allv) if allv else 0.0
    names = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
    out = [f"{ENGINE_NAME} - market-hours diagnosis ({HL_COIN_HINT}, {len(c5)} x 5m candles, "
           f"{iso(c5[0].t)} .. {iso(c5[-1].t + step)})",
           "NY time. avg vol / avg range use candles that exist; gap% = missing 5m candles (no trades) / expected;",
           "vol x = avg vol relative to the average hour; G = whole hour gated, g = part of the hour gated (NO_SIGNAL_WINDOWS_NY / reopen quiet).",
           "", "day hour |  n  | avg vol   | vol x | avg range | gap%  | G"]
    for (dow, hr) in sorted(cells):
        e, p, v, r, g = cells[(dow, hr)]
        av = v / p if p else 0.0
        out.append(f"{names[dow]}  {hr:02d}:00 | {p:3d} | {av:9.1f} | {av / mean_v if mean_v else 0:5.2f} | "
                   f"{(r / p if p else 0):9.2f} | {100 * (e - p) / e:5.1f} | {'G' if g == e else ('g' if g else '')}")
    return "\n".join(out)


def diagnose_hours_cli() -> int:
    """python midas_ict_engine.py --diagnose-hours : read-only (Hyperliquid info API only, no Telegram, no state)."""
    setup_logging()
    try:
        hl = HLClient()
        mkt = discover_market(hl)
        if not mkt["ok"]:
            print(f"GOLD market unavailable: {mkt['reason']}")
            return 1
        now = now_ms()
        c5 = fetch_tf(hl, mkt["coin"], "5m", DIAG_HOURS_DAYS * 288 + 12, now)
    except (HLError, DataError) as e:
        print(f"Data fetch failed: {scrub(e)}")
        return 1
    print(diagnose_hours(c5))
    return 0


# =============================================================================
# 11. SIGNAL GATING, DISPATCH
# =============================================================================
def guards(state: dict, s: dict, prices: dict, now: int):
    d = s["d"]
    cd = state["cooldowns"].get(f"{s['profile']}:{s['dir']}", 0)
    if now < cd:
        return f"cooldown {int((cd - now) / 60000)} min"
    a = s["atr_stf"]
    for r in state["recent"]:
        if now - r["ts"] < 12 * 3600_000 and r["k"] == s["event_key"]:
            return "same liquidity event already signalled"
        if now - r["ts"] < 6 * 3600_000 and r["d"] == s["dir"] and abs(r["e"] - s["entry"]) < 0.5 * a:
            return "duplicate zone already signalled"
    act = [x for x in state["active"] if x["status"] in ("PENDING", "OPEN")]
    if len(act) >= MAX_ACTIVE_SIGNALS:
        return "max active signals reached"
    for x in act:
        if x["profile"] == s["profile"]:
            return "profile already has an active signal"
        if x["dir"] != s["dir"]:
            return "opposite-direction signal active"
        if abs(x["entry"] - s["entry"]) < 0.75 * a or x["event_key"] == s["event_key"]:
            return "overlaps an active signal"
    return None


def create_signal(s: dict, now: int) -> dict:
    code = PROFILE_CODE[s["profile"]]
    stamp = datetime.fromtimestamp(now / 1000, timezone.utc).strftime("%Y%m%d-%H%M")
    digest = hashlib.sha1(f"{now}{s['entry']}{s['model']}".encode()).hexdigest()[:4]
    sid = f"{stamp}-{code}-{s['dir'][0]}{digest}"
    return {"id": sid, "dir": s["dir"], "profile": s["profile"], "model": s["model"], "entry": s["entry"],
            "sl": s["sl"], "tp": s["tp"], "rr": s["rr"], "risk": s["risk"], "mode": s["mode"],
            "score": s["score"], "grade": s["grade"], "regime": s["regime"], "event_key": s["event_key"],
            "created_ms": now, "created_iso": iso(now), "expires_ms": now + PROFILES[s["profile"]]["pending_expiry_min"] * 60_000,
            "first_monitor_t": (now // TF_MS["5m"] + 1) * TF_MS["5m"], "last_candle_t": now // TF_MS["5m"] * TF_MS["5m"],
            "status": "PENDING", "filled": False, "filled_ms": None, "delivered": False, "tg_msg_id": None,
            "atr_stf": s["atr_stf"], "notes": s["notes"][:8], "target": s["target"], "session": s["session"],
            "parts": s.get("parts", {}), "spread": s.get("spread"), "cost_r": s.get("cost_r")}


# =============================================================================
# 12a. PENDING-LIMIT INVALIDATION (#4) - shared by real signals and shadows
# =============================================================================
def pending_progress(o: dict, x: Candle) -> float:
    """Fraction of the entry->TP distance reached by candle x (favourable extreme). 0 if undefined."""
    E, T = o["entry"], o["tp"]
    if o["dir"] == "BUY":
        dist, moved = T - E, x.h - E
    else:
        dist, moved = E - T, E - x.l
    return moved / dist if dist > 0 else 0.0


def pending_cancel_reason(o: dict, x: Candle, inval):
    """Reason string if the unfilled LIMIT `o` must be cancelled before candle x is evaluated, else None.

    inval = (ms, text) from pending_invalidations(): close time of the first opposing ttf MSS/BOS.
    Fill wins over the progress rule when the candle touches the entry. A candle that also trades the
    TP is left to eval_candle (legacy 'target traded before entry' path)."""
    if not PENDING_CANCEL_ENABLED or o.get("filled") or o.get("mode") != "LIMIT":
        return None
    if inval and x.t >= inval[0]:
        return inval[1]
    d = 1 if o["dir"] == "BUY" else -1
    touched = (x.l <= o["entry"]) if d == 1 else (x.h >= o["entry"])
    tp_hit = (x.h >= o["tp"]) if d == 1 else (x.l <= o["tp"])
    if touched or tp_hit:
        return None
    prog = pending_progress(o, x)
    if prog >= PENDING_CANCEL_PROGRESS:
        return f"price moved {int(prog * 100)}% to target without filling"
    return None


def opposing_break_ms(an: dict, o: dict):
    """Close time (ms) of the first opposing MSS/BOS with displacement on analysed ttf candles
    that closed after `o` was created, else None."""
    c, tf_ms = an["c"], TF_MS[an["tf"]]
    opp = -1 if o["dir"] == "BUY" else 1
    for ev in an["ev_i"]:
        if ev["dir"] != opp or ev.get("disp_i") is None:
            continue
        close = c[ev["i"]].t + tf_ms
        if close > o["created_ms"]:
            return close
    return None


def pending_invalidations(st: dict, D_raw: dict, now: int) -> dict:
    """{id: (cancel_ms, reason)} for unfilled LIMIT signals + shadows whose ttf structure flipped.
    Independent of the generation gates (own analyze() call); fails open on any error."""
    out = {}
    if not (PENDING_CANCEL_ENABLED and PENDING_CANCEL_ON_STRUCTURE):
        return out
    pend = [o for o in st["active"] if o.get("delivered")] + list(st["shadow"]["open"])
    cache = {}
    for o in pend:
        if o.get("filled") or o.get("mode") != "LIMIT":
            continue
        try:
            ttf = PROFILES[o["profile"]]["ttf"]
            if ttf not in cache:
                c, ok, _ = D_raw.get(ttf, ([], False, ""))
                cache[ttf] = analyze(c, ttf) if ok and c else None
            an = cache[ttf]
            if an is None:
                continue
            ms = opposing_break_ms(an, o)
            if ms is not None and ms <= now:
                kind = "bearish" if o["dir"] == "BUY" else "bullish"
                out[o["id"]] = (ms, f"opposing {kind} MSS/BOS on {ttf} after signal")
        except Exception as e:  # never crash a scan
            log.error("Pending invalidation check failed for %s: %s", o.get("id"), e)
    return out


# =============================================================================
# 12. ACTIVE SIGNAL MONITORING
# =============================================================================
def eval_candle(sig: dict, x: Candle, fine, depth: int = 0) -> list:
    d = 1 if sig["dir"] == "BUY" else -1
    E, S, T = sig["entry"], sig["sl"], sig["tp"]
    sl_hit = (x.l <= S) if d == 1 else (x.h >= S)
    tp_hit = (x.h >= T) if d == 1 else (x.l <= T)
    touched = (x.l <= E) if d == 1 else (x.h >= E)

    def replay():
        if depth != 0 or fine is None:
            return None
        m1 = fine(x.t)
        if not m1:
            return None
        evs = []
        for m in m1:
            r = eval_candle(sig, m, None, 1)
            evs += r
            if any(k in ("TP", "SL", "CANCEL") for k, _ in r):
                break
        return evs

    if not sig["filled"]:
        if not touched:
            if tp_hit:                      # target traded before the entry was ever reached
                return [("CANCEL", x.t)]
            return []
        if tp_hit:
            r = replay()
            if r:
                return r
        sig["filled"], sig["filled_ms"] = True, x.t
        evs = [("FILLED", x.t)]
        if sl_hit:
            evs.append(("SL", x.t))          # conservative: fill then stop-out
        elif tp_hit:
            # Entry and TP both traded in this candle and no 1m data is available to order them.
            # Typical candle path: bullish = O-L-H-C (entry dip first, then TP), bearish = O-H-L-C
            # (TP first, then the entry fills afterwards, so the trade stays open).
            if (x.c > x.o) == (d == 1):
                evs.append(("TP", x.t))
        return evs
    if sl_hit and tp_hit:
        r = replay()
        return r if r else [("SL", x.t)]   # conservative: SL first
    if sl_hit:
        return [("SL", x.t)]
    if tp_hit:
        return [("TP", x.t)]
    return []


def update_bucket(st: dict, sig: dict, outcome: str, r: float):
    for fam, key in (("profile", sig["profile"]), ("model", sig["model"]), ("regime", sig["regime"]),
                     ("grade", sig["grade"]), ("direction", sig["dir"])):
        b = st["buckets"][fam].setdefault(key, {"w": 0, "l": 0, "r": 0.0})
        if outcome == "TP" or (outcome == "TIME" and r > 0):
            b["w"] += 1
        else:
            b["l"] += 1
        b["r"] = round(b["r"] + r, 3)


def resolve(st: dict, sig: dict, outcome: str, ts: int, reason: str = "", exit_px=None, cancelled: bool = False):
    """Resolve a signal exactly once, record statistics and queue the Telegram notification."""
    if sig["status"] in ("TP", "SL", "EXPIRED", "TIME"):
        return
    sig["status"], sig["resolved_ms"], sig["resolved_iso"] = outcome, ts, iso(ts)
    t = st["totals"]
    emoji = {"TP": "✅", "SL": "❌", "EXPIRED": "⌛", "TIME": "⏱"}[outcome]
    head = f"GOLD {sig['dir']}"
    if outcome == "TP":
        r = round(sig["rr"], 2)
        sig["r_gross"] = r
        t["tp"] += 1
        text = f"{emoji} {head} TP hit\nTP: <code>{px(sig['tp'])}</code>\nResult: +{r:.2f}R"
    elif outcome == "SL":
        sig["r_gross"] = -1.0
        t["sl"] += 1
        text = f"{emoji} {head} SL hit\nSL: <code>{px(sig['sl'])}</code>\nResult: -1.00R"
    elif outcome == "TIME":
        d_ = 1 if sig["dir"] == "BUY" else -1
        risk_ = abs(sig["entry"] - sig["sl"]) or 1e-9
        r = round(max(-1.0, min(sig["rr"], (exit_px - sig["entry"]) * d_ / risk_)), 2)
        sig["r_gross"], sig["exit_px"] = r, exit_px
        t["timed"] = t.get("timed", 0) + 1
        text = f"{emoji} {head} closed at time limit\nExit: <code>{px(exit_px)}</code>\nResult: {r:+.2f}R"
    else:
        sig["r_gross"] = 0.0
        t["expired"] += 1
        if cancelled:   # invalidation (#4): same EXPIRED status + reply-to-signal, different wording
            t["cancelled"] = t.get("cancelled", 0) + 1
            text = f"{emoji} {head} entry cancelled\nEntry: <code>{px(sig['entry'])}</code>\nReason: {html.escape(reason)}"
        else:
            text = f"{emoji} {head} entry expired (never filled)\nEntry: <code>{px(sig['entry'])}</code>\nReason: {html.escape(reason or 'time limit')}"
    # "r" is kept as an alias of r_net so every existing statistic is after costs
    sig["r"] = sig["r_net"] = net_r(sig, outcome, sig["r_gross"], ts)
    if outcome in ("TP", "SL", "TIME"):
        if sig["r"] > 0:
            t["gross_win_r"] = round(t["gross_win_r"] + sig["r"], 3)
        else:
            t["gross_loss_r"] = round(t["gross_loss_r"] - sig["r"], 3)
        t["net_r"] = round(t["net_r"] + sig["r"], 3)
        bump_daily(st, ts, "timed" if outcome == "TIME" else outcome.lower())
        bump_daily(st, ts, "net_r", sig["r"])
        update_bucket(st, sig, outcome, sig["r"])
        if outcome == "SL":   # extra cooldown for the losing direction
            st["cooldowns"][f"{sig['profile']}:{sig['dir']}"] = ts + 2 * PROFILES[sig["profile"]]["cooldown_min"] * 60_000
    else:
        bump_daily(st, ts, "expired")
    enqueue(st, f"{sig['id']}:{outcome}", "status", text, sig["id"])
    st["history"].append({"id": sig["id"], "profile": sig["profile"], "model": sig["model"], "dir": sig["dir"],
                          "grade": sig["grade"], "regime": sig["regime"], "outcome": outcome, "r": sig["r"],
                          "r_gross": sig["r_gross"], "r_net": sig["r_net"], "cost_r": sig.get("cost_r"),
                          "entry": sig["entry"], "sl": sig["sl"], "tp": sig["tp"], "created": sig["created_iso"],
                          "resolved": sig["resolved_iso"], "score": sig["score"], "reason": reason,
                          "session": sig.get("session"), "mode": sig.get("mode"), "parts": sig.get("parts", {}),
                          "cancelled": bool(cancelled)})
    if sig in st["active"]:
        st["active"].remove(sig)
    log.info("SIGNAL %s -> %s (%s) R=%.2f", sig["id"], outcome, reason, sig["r"])


def monitor_signals(st: dict, c5: list, fine, now: int, inval=None):
    inval = inval or {}
    closed = [x for x in c5 if x.t + TF_MS["5m"] <= now]
    for sig in list(st["active"]):
        if not sig["delivered"]:
            continue
        done = False
        for x in closed:
            if x.t < sig["first_monitor_t"] or x.t <= sig["last_candle_t"]:
                continue
            if not sig["filled"] and x.t >= sig["expires_ms"]:
                resolve(st, sig, "EXPIRED", sig["expires_ms"], "entry not reached before expiry")
                done = True
                break
            why = pending_cancel_reason(sig, x, inval.get(sig["id"]))
            if why:
                resolve(st, sig, "EXPIRED", x.t, why, cancelled=True)
                done = True
                break
            for kind, ts in eval_candle(sig, x, fine):
                if kind == "FILLED":
                    sig["status"] = "OPEN"
                    st["totals"]["filled"] += 1
                    bump_daily(st, ts, "filled")
                    enqueue(st, f"{sig['id']}:FILLED", "status",
                            f"🔔 GOLD {sig['dir']} entry filled\nEntry: <code>{px(sig['entry'])}</code>", sig["id"])
                    log.info("SIGNAL %s entry FILLED", sig["id"])
                elif kind in ("TP", "SL"):
                    resolve(st, sig, kind, ts + TF_MS["5m"] - 1, "confirmed on closed candle")
                    done = True
                elif kind == "CANCEL":
                    resolve(st, sig, "EXPIRED", ts, "target traded before entry was reached")
                    done = True
            if done:
                break
            sig["last_candle_t"] = x.t
        iv = inval.get(sig["id"])
        if not done and not sig["filled"] and iv and PENDING_CANCEL_ENABLED and now >= iv[0]:
            resolve(st, sig, "EXPIRED", iv[0], iv[1], cancelled=True)
        elif not done and not sig["filled"] and now >= sig["expires_ms"]:
            resolve(st, sig, "EXPIRED", now, "entry not reached before expiry")
        elif (not done and sig["filled"] and closed and sig["filled_ms"]
              and now >= sig["filled_ms"] + PROFILES[sig["profile"]]["max_hold_min"] * 60_000):
            resolve(st, sig, "TIME", now, "max hold time reached", exit_px=closed[-1].c)
    if closed:
        st["monitor"]["last_candle_t"] = max(st["monitor"]["last_candle_t"], closed[-1].t)


# =============================================================================
# 12b. SHADOW TRACKING (paper-trades every candidate that was NOT sent) + CALIBRATION
# =============================================================================
def shadow_key(s: dict) -> str:
    base = f"{s['profile']}:{s['model']}:{s['dir']}:{s['event_key']}"
    return f"{base}:v={s['variant']}" if s.get("variant") else base   # #9: variants never collide with live keys


def add_shadow(st: dict, s: dict, reason: str, now: int, budget=None, need=None):
    """Record a candidate that was not sent so its outcome can be measured later (no Telegram)."""
    sh = st["shadow"]
    key = shadow_key(s)
    if now - sh["keys"].get(key, 0) < SHADOW_DEDUP_MS:
        return
    nvar = sum(1 for x in sh["open"] if str(x.get("reason", "")).startswith("variant:"))
    if str(reason).startswith("variant:"):          # #9: variants have their own pool
        if nvar >= SHADOW_VARIANT_MAX_OPEN:
            return
    elif len(sh["open"]) - nvar >= SHADOW_MAX_OPEN:
        return
    if budget is not None and budget[0] <= 0:
        return
    if budget is not None:
        budget[0] -= 1
    sh["keys"][key] = now
    first = (now // TF_MS["5m"] + 1) * TF_MS["5m"]
    o = {"id": f"SH-{iso(now)}-{PROFILE_CODE[s['profile']]}-{s['dir'][0]}{hashlib.sha1(key.encode()).hexdigest()[:4]}",
         "key": key, "reason": reason, "variant": s.get("variant"), "need": need, "created_ms": now, "created_iso": iso(now),
         "profile": s["profile"], "model": s["model"], "dir": s["dir"], "entry": s["entry"], "sl": s["sl"],
         "tp": s["tp"], "rr": s["rr"], "mode": s["mode"], "score": s["score"], "grade": s["grade"],
         "regime": s["regime"], "session": s["session"], "parts": s.get("parts", {}),
         "spread": s.get("spread"), "cost_r": s.get("cost_r"),
         "status": "PENDING", "filled": False, "filled_ms": None, "first_monitor_t": first,
         "last_candle_t": first - TF_MS["5m"],
         "expires_ms": now + PROFILES[s["profile"]]["pending_expiry_min"] * 60_000}
    if s["mode"] == "MARKET":
        o["filled"], o["filled_ms"], o["status"] = True, now, "OPEN"
    sh["open"].append(o)
    log.info("SHADOW tracked %s %s %s (%s) score=%.0f", o["id"], s["model"], s["dir"], reason, s["score"])


def drop_open_shadow(st: dict, key: str):
    """A candidate that later became a real signal must not also be paper-tracked."""
    sh = st["shadow"]
    sh["keys"][key] = now_ms()
    sh["open"] = [o for o in sh["open"] if o["key"] != key or o["filled"]]


def _finish_shadow(st: dict, o: dict, outcome: str, r: float, ts: int):
    net = net_r(o, outcome, r, ts)
    o.update(status=outcome, outcome=outcome, r=net, r_net=net, r_gross=round(r, 2),
             resolved_ms=ts, resolved_iso=iso(ts))
    st["shadow"]["closed"].append(o)


def monitor_shadow(st: dict, c5: list, now: int, inval=None):
    inval = inval or {}
    """Same fill / TP / SL / expiry / time-stop rules as real signals, using closed M5 candles only
    (no 1m replay: a same-candle SL+TP is scored as a loss, so shadow results are conservative)."""
    closed = [x for x in c5 if x.t + TF_MS["5m"] <= now]
    keep = []
    for o in st["shadow"]["open"]:
        done = None
        for x in closed:
            if x.t < o["first_monitor_t"] or x.t <= o["last_candle_t"]:
                continue
            if not o["filled"] and x.t >= o["expires_ms"]:
                done = ("EXPIRED", 0.0, o["expires_ms"])
                break
            why = pending_cancel_reason(o, x, inval.get(o["id"]))
            if why:
                o["cancel_reason"] = why
                done = ("EXPIRED", 0.0, x.t)
                break
            for kind, ts in eval_candle(o, x, None):
                if kind == "FILLED":
                    o["status"], o["filled_ms"] = "OPEN", ts
                elif kind == "TP":
                    done = ("TP", o["rr"], ts + TF_MS["5m"] - 1)
                elif kind == "SL":
                    done = ("SL", -1.0, ts + TF_MS["5m"] - 1)
                elif kind == "CANCEL":
                    done = ("EXPIRED", 0.0, ts)
                if done:
                    break
            if done:
                break
            o["last_candle_t"] = x.t
        if not done:
            iv = inval.get(o["id"])
            if not o["filled"] and iv and PENDING_CANCEL_ENABLED and now >= iv[0]:
                o["cancel_reason"] = iv[1]
                done = ("EXPIRED", 0.0, iv[0])
            elif not o["filled"] and now >= o["expires_ms"]:
                done = ("EXPIRED", 0.0, now)
            elif o["filled"] and closed and o["filled_ms"] and \
                    now >= o["filled_ms"] + PROFILES[o["profile"]]["max_hold_min"] * 60_000:
                d_ = 1 if o["dir"] == "BUY" else -1
                risk_ = abs(o["entry"] - o["sl"]) or 1e-9
                o["exit_px"] = closed[-1].c
                done = ("TIME", max(-1.0, min(o["rr"], (closed[-1].c - o["entry"]) * d_ / risk_)), now)
        if done:
            _finish_shadow(st, o, *done)
        else:
            keep.append(o)
    st["shadow"]["open"] = keep


SCORE_BANDS = ((0, 60, "<60"), (60, 65, "60-64"), (65, 70, "65-69"), (70, 75, "70-74"), (75, 80, "75-79"),
               (80, 88, "80-87"), (88, 101, "88+"))


def score_band(sc) -> str:
    return next((lbl for lo, hi, lbl in SCORE_BANDS if lo <= (sc or 0) < hi), "?")


def resolved_pool(st: dict) -> list:
    """All filled & resolved outcomes: real (sent) signals plus paper-tracked candidates."""
    pool = [dict(h, src="sent") for h in resolved_trades(st)]
    pool += [dict(o, src="shadow") for o in st["shadow"]["closed"] if o.get("outcome") in ("TP", "SL", "TIME")]
    return pool


def _agg(rows: list):
    n = len(rows)
    if not n:
        return 0, 0.0, 0.0
    return n, 100 * sum(1 for x in rows if x["r"] > 0) / n, sum(x["r"] for x in rows) / n


def _table(pool, keyfn, min_n, order=None):
    groups = {}
    for x in pool:
        k = keyfn(x)
        if k is not None:
            groups.setdefault(k, []).append(x)
    rows = [(k,) + _agg(v) for k, v in groups.items() if len(v) >= min_n]
    rows.sort(key=order or (lambda r: -r[3]))
    return rows


def _fmt_rows(rows):
    return [f"{html.escape(str(k))}: n={n} | WR {wr:.0f}% | {ex:+.2f}R" for k, n, wr, ex in rows]


def build_calibration(st: dict, full: bool = False, ds: str = "") -> str:
    """Calibration text. Compact (Telegram, HTML) by default; full=True for the CLI report."""
    allp = resolved_pool(st)
    isvar = lambda x: str(x.get("reason", "")).startswith("variant:")
    pool = [x for x in allp if not isvar(x)]        # #9: variant paper trades are reported separately (never mixed in)
    sent = [x for x in pool if x["src"] == "sent"]
    shad = [x for x in pool if x["src"] == "shadow"]
    mn = 5 if not full else 3
    out = [f"<b>{ENGINE_NAME}</b>", "", "📈 <b>Weekly Calibration</b>" + (f" — {ds} (Asia/Manila)" if ds else ""), "",
           f"Resolved: {len(sent)} sent, {len(shad)} shadow (paper) | open shadow: {len(st['shadow']['open'])}"]
    out += ["", "<b>Score threshold sweep</b> (sent + shadow, score ≥ T)"]
    for t in (60, 65, 70, 75, 80, 85):
        n, wr, ex = _agg([x for x in pool if (x.get("score") or 0) >= t])
        out.append(f"≥{t}: n={n} | WR {wr:.0f}% | {ex:+.2f}R" if n else f"≥{t}: n=0")
    band_order = [b[2] for b in SCORE_BANDS]
    out += ["", "<b>By score band</b>"] + _fmt_rows(
        _table(pool, lambda x: score_band(x.get("score")), mn, order=lambda r: band_order.index(r[0])))
    mrows = _table(pool, lambda x: x["model"], mn)
    top = mrows[:5]
    out += ["", f"<b>By model</b> (n≥{mn})"] + _fmt_rows(mrows if full else top + [r for r in mrows[-3:] if r not in top])
    out += ["", "<b>By session</b>"] + _fmt_rows(_table(pool, lambda x: x.get("session"), mn))
    out += ["", "<b>Why candidates were not sent (shadow only)</b>"] + (
        _fmt_rows(_table(shad, lambda x: x.get("reason"), mn)) or ["not enough data yet"])
    grows = _table([x for x in allp if x["src"] == "shadow"],
                   lambda x: x.get("reason") if str(x.get("reason")).startswith(("gate:", "variant:")) else None, 1)
    out += ["", "<b>By gate / variant</b> (after costs)"] + (_fmt_rows(grows) or ["not enough data yet"])
    vorder = ["live"] + list(VARIANTS)
    vrows = _table(allp, lambda x: "live" if x["src"] == "sent" else (x["reason"].split(":", 1)[1] if isvar(x) else None),
                   1, order=lambda r: vorder.index(r[0]) if r[0] in vorder else len(vorder))
    out += ["", "<b>By variant</b> (live = sent signals; B/C/D paper only; R after costs)"] + (
        _fmt_rows(vrows) or ["not enough data yet"])
    if full:
        out += ["", "<b>Regime x model</b> (all resolved; tests the #8 REGIME_MODEL_RULES hypothesis)"] + (
            _fmt_rows(_table(pool, lambda x: f"{x.get('regime')}/{x.get('model')}", mn)) or ["not enough data yet"])
        for title, fn in (("By profile", lambda x: x["profile"]), ("By regime", lambda x: x["regime"]),
                          ("By grade", lambda x: x["grade"]), ("By direction", lambda x: x["dir"]),
                          ("By entry mode", lambda x: x.get("mode"))):
            out += ["", f"<b>{title}</b>"] + _fmt_rows(_table(pool, fn, mn))
        out += ["", "<b>Score components: average value, winners vs losers</b> (n≥8 each)"]
        for k in sorted({k for x in pool for k in (x.get("parts") or {})}):
            w = [x["parts"][k] for x in pool if x["r"] > 0 and k in (x.get("parts") or {})]
            l = [x["parts"][k] for x in pool if x["r"] <= 0 and k in (x.get("parts") or {})]
            if len(w) >= 8 and len(l) >= 8:
                out.append(f"{k}: winners {sum(w) / len(w):.1f} | losers {sum(l) / len(l):.1f}")
        exp = sum(1 for o in st["shadow"]["closed"] if o.get("outcome") == "EXPIRED")
        out += ["", f"Unfilled/expired shadow candidates: {exp}",
                "Note: shadow results use closed M5 candles only (same-candle SL+TP counts as a loss) and R is after modelled costs (older records are gross)."]
    elif len(pool) < 30:
        out += ["", "Small sample - treat as directional only."]
    text = "\n".join(out)
    return text if full else text[:3900]


def maybe_weekly_report(st: dict, now: int):
    if not WEEKLY_REPORT:
        return
    hh, mm = (int(x) for x in SUMMARY_TIME_MNL.split(":"))
    nm = datetime.fromtimestamp(now / 1000, TZ_MNL)
    sunday = nm.date() - timedelta(days=(nm.weekday() + 1) % 7)       # most recent Sunday (Mon=0)
    at = datetime.combine(sunday, dtime(hh, mm), TZ_MNL) + timedelta(minutes=5)
    ds = sunday.isoformat()
    if nm < at or nm - at > timedelta(hours=36) or st["last_report_date"] >= ds:
        return
    if len(resolved_pool(st)) < 10:
        return
    enqueue(st, f"REPORT:{ds}", "report", build_calibration(st, False, ds))
    st["last_report_date"] = ds


# =============================================================================
# 13. PERFORMANCE, ADAPTATION, CIRCUIT BREAKER, SUMMARY
# =============================================================================
def resolved_trades(st: dict) -> list:
    return [h for h in st["history"] if h["outcome"] in ("TP", "SL", "TIME")]


def update_adaptive(st: dict):
    """Gradual, bounded, raise-only threshold offsets driven by resolved GOLD trades.

    A bucket is only re-evaluated when it has NEW resolved trades since its last evaluation, and
    raised offsets relax by 1 point per day so a blocked model/profile/regime can be re-tested."""
    ad = st["adaptive"]
    ad.setdefault("seen", {})
    ad.setdefault("stamp", {})
    now = now_ms()
    for k in list(ad["offsets"]):                      # time decay (works even without new trades)
        if ad["offsets"][k] > 0 and now - ad["stamp"].get(k, now) >= ADAPT_DECAY_MS:
            old = ad["offsets"][k]
            ad["offsets"][k] = old - 1
            ad["stamp"][k] = now
            ad["history"].append({"ts": iso(now), "key": k, "from": old, "to": old - 1, "n": 0,
                                  "expectancy_r": None, "why": "time decay"})
            log.info("Adaptive: %s offset %s -> %s (time decay)", k, old, old - 1)
        if ad["offsets"][k] <= 0:
            ad["offsets"].pop(k, None)
            ad["stamp"].pop(k, None)
    rt = resolved_trades(st)
    if len(rt) <= ad["adapt_n"]:
        return
    ad["adapt_n"] = len(rt)
    mins = {"profile": 20, "model": 12, "regime": 15}
    for fam, field in (("profile", "profile"), ("model", "model"), ("regime", "regime")):
        for key in {h[field] for h in rt}:
            all_k = [h for h in rt if h[field] == key]
            k = f"{fam}:{key}"
            if len(all_k) == ad["seen"].get(k):        # no new trades in this bucket -> nothing to learn
                continue
            sub = all_k[-30:]
            if len(sub) < mins[fam]:
                continue
            ad["seen"][k] = len(all_k)
            exp = sum(h["r"] for h in sub) / len(sub)
            cur = ad["offsets"].get(k, 0)
            new = min(8, cur + 2) if exp < -0.2 else max(0, cur - 1) if exp > 0 else cur
            if new != cur:
                ad["offsets"][k] = new
                ad["stamp"][k] = now
                ad["history"].append({"ts": iso(now), "key": k, "from": cur, "to": new, "n": len(sub),
                                      "expectancy_r": round(exp, 3)})
                log.info("Adaptive: %s offset %s -> %s (n=%d, expectancy %.2fR)", k, cur, new, len(sub), exp)


def check_breaker(st: dict, now: int):
    b = st["breaker"]
    rt = resolved_trades(st)
    if now < b["until_ms"]:
        return f"circuit breaker active until {iso(b['until_ms'])} ({b['reason']})"
    if len(rt) <= b["resolved_at_trigger"]:
        return None
    streak = 0
    for h in reversed(rt):
        if h["outcome"] == "SL":
            streak += 1
        else:
            break
    last = rt[-BREAKER_WINDOW:]
    reason = None
    if streak >= BREAKER_LOSS_STREAK:
        reason = f"{streak} consecutive losses"
    elif len(last) >= 10:
        wr = sum(1 for h in last if h["outcome"] == "TP") / len(last)
        net = sum(h["r"] for h in last)
        if wr < 0.25 or net <= -6:
            reason = f"last {len(last)} trades: win rate {wr:.0%}, net {net:+.1f}R"
    if reason:
        b.update({"until_ms": now + BREAKER_HOURS * 3600_000, "reason": reason, "resolved_at_trigger": len(rt)})
        log.warning("CIRCUIT BREAKER triggered: %s - new signals suppressed for %dh.", reason, BREAKER_HOURS)
        return f"circuit breaker triggered ({reason})"
    return None


def wl_rate(w, l):
    return f"{100 * w / (w + l):.1f}%" if (w + l) else "N/A"


def build_summary(st: dict, ds: str) -> str:
    d = st["daily"].get(ds, {})
    t = st["totals"]
    dw, dl = d.get("tp", 0), d.get("sl", 0)
    pf = f"{t['gross_win_r'] / t['gross_loss_r']:.2f}" if t["gross_loss_r"] > 0 else "N/A"
    pend = sum(1 for s in st["active"] if s["status"] == "PENDING")
    opn = sum(1 for s in st["active"] if s["status"] == "OPEN")
    d_timed, t_timed = int(d.get("timed", 0)), int(t.get("timed", 0))
    lines = [f"<b>{ENGINE_NAME}</b>", "",
             f"📊 <b>GOLD Daily Summary</b> — {ds} (Asia/Manila)", "",
             "<b>Daily Performance</b>",
             f"Signals generated: {d.get('generated', 0)}", f"Filled entries: {d.get('filled', 0)}",
             f"TP hits: {dw}", f"SL hits: {dl}", f"Expired (unfilled): {d.get('expired', 0)}"]
    if d_timed:
        lines.append(f"Time-stopped: {d_timed}")
    lines += [f"Wins / Losses: {dw} / {dl}", f"Win rate: {wl_rate(dw, dl)}",
              f"Net realized R (after costs): {d.get('net_r', 0.0):+.2f}R", "",
              "<b>Overall Performance</b>",
              f"Total signals: {t['generated']}", f"Wins / Losses: {t['tp']} / {t['sl']}",
              f"Win rate: {wl_rate(t['tp'], t['sl'])}", f"Expired (unfilled): {t['expired']}"]
    if t_timed:
        lines.append(f"Time-stopped: {t_timed}")
    lines += [f"Net realized R (after costs): {t['net_r']:+.2f}R", f"Profit factor: {pf}",
              f"Active signals: {pend + opn} (pending {pend}, open {opn})"]
    if time.time() * 1000 < st["breaker"]["until_ms"]:
        lines.append(f"⚠️ Circuit breaker active: {html.escape(st['breaker']['reason'])}")
    return "\n".join(lines)


def maybe_summary(st: dict, now: int):
    hh, mm = (int(x) for x in SUMMARY_TIME_MNL.split(":"))
    nm = datetime.fromtimestamp(now / 1000, TZ_MNL)
    today = nm.date()
    for dte in (today - timedelta(days=1), today):
        ds = dte.isoformat()
        if st["last_summary_date"] >= ds:
            continue
        if nm < datetime.combine(dte, dtime(hh, mm), TZ_MNL):
            continue
        if dte != today and ds not in st["daily"]:
            continue
        enqueue(st, f"SUMMARY:{ds}", "summary", build_summary(st, ds), extra={"date": ds})
        return


# =============================================================================
# 14. SCAN ORCHESTRATION
# =============================================================================
def health_alert(st: dict, text: str, now: int):
    if now - st["health"]["last_alert_ms"] > 6 * 3600_000:
        st["health"]["last_alert_ms"] = now
        enqueue(st, f"HEALTH:{now // (6 * 3600_000)}", "status", "⚠️ " + html.escape(text), None, ttl=3 * 3600_000)


def variant_analysis(D_raw: dict, D_live: dict, n_int: int, mss_disp_min: float, cache: dict) -> dict:
    """#9: per-timeframe analyses for one variant, re-using the fetched candles. Analyses depend only on n_int, so they are
    cached per n_int (n_int == N_INT reuses the live analyses); mss_disp_min is applied on a shallow copy."""
    base = cache.get(n_int)
    if base is None:
        base = D_live if n_int == N_INT else {
            tf: (analyze(c, tf, n_int=n_int) if ok else None) for tf, (c, ok, _) in D_raw.items()}
        cache[n_int] = base
    return {tf: (dict(A, mss_disp_min=mss_disp_min) if A else None) for tf, A in base.items()}


def run_variants(st: dict, D_raw: dict, D_live: dict, prices: dict, regime: str, now: int, block=None):
    """#9: re-run analysis + evaluate_models per variant and paper-track the candidates ONLY (never sent).
    Candidates must clear the same score threshold and regime gate a live signal would, so the comparison with live is
    like for like. Skipped while a #6/#7 block is active (live could not send either). Never raises."""
    if not (SHADOW_VARIANTS and VARIANTS) or block:
        return
    t0, tracked, cache = time.perf_counter(), 0, {}
    for name, v in VARIANTS.items():
        if time.perf_counter() - t0 > SHADOW_VARIANT_MAX_SECONDS:
            log.warning("Variant pass exceeded %.0fs - remaining variants skipped this scan.", SHADOW_VARIANT_MAX_SECONDS)
            break
        try:
            Dv = variant_analysis(D_raw, D_live, int(v["n_int"]), float(v["mss_disp_min"]), cache)
            if not (Dv.get("1h") and Dv.get("15m") and Dv.get("5m")):
                continue
            best = []
            for pname, cfg in PROFILES.items():
                if not cfg["enabled"]:
                    continue
                ctx = build_ctx(pname, Dv, prices, now, regime)
                if ctx is None:
                    continue
                good = []
                for s in evaluate_models(ctx):
                    need = required_score(st["adaptive"], pname, s["model"], regime)
                    extra, blocked = regime_adjustment(regime, s["model"])
                    if blocked or s["score"] < need + extra:
                        continue
                    s["variant"], s["need_v"] = name, need + extra
                    good.append(s)
                if good:
                    best.append(max(good, key=lambda s: (s["score"], s["rr"])))
            budget = [SHADOW_VARIANT_MAX_PER_SCAN]
            for s in sorted(best, key=lambda s: (-s["score"], -s["rr"])):
                before = budget[0]
                add_shadow(st, s, f"variant:{name}", now, budget, s["need_v"])
                tracked += before - budget[0]
        except Exception as e:   # a variant must never crash the scan
            log.error("Variant %s failed (skipped): %s", name, e)
            log.debug(traceback.format_exc())
    log.info("Variants: %d new shadow(s) in %.2fs", tracked, time.perf_counter() - t0)


def run_scan(st: dict, now: int):
    hl = HLClient()
    st["scan"]["last_scan_ms"] = now
    st["scan"]["runs"] += 1
    token, chat = tg_creds()
    if not token or not chat:
        log.error("Telegram credentials missing - NO alerts can be delivered; new signal generation suspended.")

    # ---- market validation ----
    try:
        mkt = discover_market(hl)
    except (HLError, DataError) as e:
        log.error("Hyperliquid market validation failed: %s - scan aborted (no signals generated).", e)
        flush_outbox(st, None, now)
        return
    if not mkt["ok"]:
        log.error("GOLD market unavailable: %s - signal generation stopped.", mkt["reason"])
        health_alert(st, f"GOLD signal engine halted: {mkt['reason']}", now)
        flush_outbox(st, None, now)
        return
    coin = mkt["coin"]
    log.info("Market validated: %s (mark=%s oracle=%s funding=%s)", coin, mkt["ctx"].get("markPx"),
             mkt["ctx"].get("oraclePx"), mkt["ctx"].get("funding"))

    # ---- candles (closed only) ----
    D_raw, errs = {}, []
    act = [s for s in st["active"] if s["delivered"]]
    m5_count = TF_FETCH["5m"]
    tracked = [s["last_candle_t"] for s in act] + [o["last_candle_t"] for o in st["shadow"]["open"]]
    if tracked:
        oldest = min(tracked)
        m5_count = min(4900, max(m5_count, int((now - oldest) / TF_MS["5m"]) + 6))
    for tf in ("5m", "15m", "1h", "4h", "1d"):
        try:
            c = fetch_tf(hl, coin, tf, m5_count if tf == "5m" else TF_FETCH[tf], now)
            ok, why = quality_check(c, tf, now)
            D_raw[tf] = (c, ok, why)
            if not ok:
                log.warning("Data quality: %s", why)
        except (HLError, DataError) as e:
            D_raw[tf] = ([], False, str(e))
            log.error("Candle fetch failed for %s: %s", tf, e)

    c5 = D_raw["5m"][0]

    def fine(t):
        """M1 candles inside one M5 candle - resolves same-candle TP/SL ordering when possible."""
        try:
            m1 = parse_candles(hl.candles(coin, "1m", t, t + TF_MS["5m"] - 1), "1m", now)
            return [x for x in m1 if t <= x.t < t + TF_MS["5m"]] or None
        except (HLError, DataError):
            return None

    # ---- pending-limit invalidation (#4): independent of generation gates, fails open ----
    inval = {}
    try:
        inval = pending_invalidations(st, D_raw, now)
    except Exception as e:
        log.error("pending_invalidations failed (fail open): %s", e)
    try:
        blackout_invalidations(st, inval, now)
    except Exception as e:
        log.error("blackout_invalidations failed (fail open): %s", e)

    # ---- monitor active signals (first, so slots free up) ----
    if act:
        if c5:
            monitor_signals(st, c5, fine, now, inval)
        else:
            log.error("No M5 data - active signals cannot be monitored this scan.")
    if c5 and st["shadow"]["open"]:
        monitor_shadow(st, c5, now, inval)
    price_now = None
    prices = None
    try:
        prices = gather_prices(hl, mkt, c5[-1].c if c5 else None)
        price_now = prices["price"]
    except (HLError, DataError) as e:
        log.error("Price validation failed: %s", e)
    block = market_hours_block(now) or news_vol_block(D_raw, now)   # #7 hours first, then #6 news / volatility
    if block:
        for sig in [x for x in st["active"] if not x["delivered"]]:
            log.warning("Undelivered signal %s held back: %s", sig["id"], block[1])
            add_shadow(st, sig, block[0], now)
            st["active"].remove(sig)
    flush_outbox(st, price_now, now)
    save_state(st)
    update_adaptive(st)

    # ---- generation gates ----
    if not token or not chat:
        return
    if prices is None:
        log.warning("No validated price - signal generation skipped.")
        return
    brk = check_breaker(st, now)
    if brk:
        log.warning("Signal generation suppressed: %s", brk)
        return
    for tf in ("5m", "15m", "1h"):
        if not D_raw[tf][1]:
            log.warning("Signal generation skipped: %s", D_raw[tf][2])
            return
    a5 = atr_series(c5)[-1] if len(c5) > 20 else None
    if prices["spread"] is not None and (prices["spread"] > 0.002 * prices["price"]
                                          or (a5 and prices["spread"] > 0.5 * a5)):
        log.warning("Spread %.2f too wide for execution - skipped.", prices["spread"])
        return
    if prices["depth"] is not None and prices["depth"] <= 0:
        log.warning("Order book empty - skipped.")
        return

    # ---- analysis ----
    D = {}
    for tf, (c, ok, _) in D_raw.items():
        D[tf] = analyze(c, tf) if ok else None
    if not D.get("1h") or not D.get("15m") or not D.get("5m"):
        log.warning("Analysis unavailable for core timeframes - skipped.")
        return
    regime = regime_of(D)
    log.info("Price %.2f | regime %s | session %s | spread %s", prices["price"], regime, flags_at(now)["label"],
             f"{prices['spread']:.2f}" if prices["spread"] is not None else "n/a")

    qualified = []
    shadow_budget = [SHADOW_MAX_PER_SCAN]
    for pname, cfg in PROFILES.items():
        if not cfg["enabled"]:
            continue
        ctx = build_ctx(pname, D, prices, now, regime)
        if ctx is None:
            log.info("[%s] required timeframe data unavailable - skipped.", pname)
            continue
        cands = evaluate_models(ctx)
        good = []
        for s in cands:
            need = required_score(st["adaptive"], pname, s["model"], regime)
            if s["score"] < need:
                log.info("[%s] %s %s rejected: score %.0f < %.0f", pname, s["model"], s["dir"], s["score"], need)
                add_shadow(st, s, "score", now, shadow_budget, need)
                continue
            try:   # #8: passes the normal threshold; does the regime/model mapping object? (fails open)
                extra, blocked = regime_adjustment(regime, s["model"])
            except Exception as e:
                log.error("Regime gate failed (allowing candidate): %s", e)
                extra, blocked = 0.0, False
            if blocked or s["score"] < need + extra:
                log.info("[%s] %s %s gate:regime (%s is %s in %s%s)", pname, s["model"], s["dir"], s["model"],
                         "blocked" if blocked else "penalised", regime, "" if blocked else f", needs {need + extra:.0f}")
                add_shadow(st, s, "gate:regime", now, shadow_budget, need + extra)
                continue
            s["regime_extra"] = extra
            good.append(s)
        for s, why in sorted(ctx.get("gated", []), key=lambda g: -g[0]["score"]):
            log.info("[%s] %s %s %s cost_r=%.2f", pname, s["model"], s["dir"], why, s.get("cost_r", 0))
            add_shadow(st, s, why, now, shadow_budget)
        if good:
            best = max(good, key=lambda s: (s["score"], s["rr"]))
            for s in good:
                if s is not best:
                    add_shadow(st, s, "not_best", now, shadow_budget,
                               required_score(st["adaptive"], pname, s["model"], regime) + s.get("regime_extra", 0.0))
            log.info("[%s] QUALIFIED %s %s score=%.0f (%s) RR=%.2f %s | %s", pname, best["model"], best["dir"],
                     best["score"], best["grade"], best["rr"], best["mode"], "; ".join(best["notes"]))
            qualified.append(best)
        else:
            top = ", ".join(f"{k} x{v}" for k, v in ctx["rej"].most_common(3)) or "no model produced a candidate"
            log.info("[%s] WAIT - %s", pname, top)

    sent = 0
    for s in sorted(qualified, key=lambda s: (-s["score"], -s["rr"])):
        if sent >= MAX_NEW_PER_SCAN:
            add_shadow(st, s, "scan_cap", now, shadow_budget)
            continue
        why = guards(st, s, prices, now)
        if why:
            log.info("[%s] %s %s blocked: %s", s["profile"], s["model"], s["dir"], why)
            # duplicates of an already-sent setup are not paper-tracked (they would double count it)
            if not why.startswith(("same liquidity", "duplicate zone", "overlaps")):
                add_shadow(st, s, "guard:" + ("cooldown" if why.startswith("cooldown") else why.split(" signal")[0]),
                           now, shadow_budget)
            continue
        if block:   # #6: no budget limit, so a gated signal is never dropped by earlier shadows
            log.info("[%s] %s %s %s (%s)", s["profile"], s["model"], s["dir"], block[0], block[1])
            add_shadow(st, s, block[0], now)
            continue
        drop_open_shadow(st, shadow_key(s))
        sig = create_signal(s, now)
        st["active"].append(sig)
        enqueue(st, f"SIG:{sig['id']}", "signal", fmt_signal(sig), sig["id"], ttl=SIGNAL_DELIVERY_TTL_MS)
        flush_outbox(st, price_now, now)
        save_state(st)
        sent += 1
    if not sent and not qualified:
        log.info("No actionable setup this scan (WAIT).")
    try:   # #9: after live evaluation and dispatch, so it can never delay or alter a live signal
        run_variants(st, D_raw, D, prices, regime, now, block)
    except Exception as e:
        log.error("Variant pass failed (ignored): %s", e)


def main() -> int:
    if "--diagnose-hours" in sys.argv:   # read-only: python midas_ict_engine.py --diagnose-hours
        return diagnose_hours_cli()
    if "--report" in sys.argv:        # offline: python midas_ict_engine.py --report  (no Telegram, no network)
        txt = build_calibration(load_state(), full=True)
        print(txt.replace("<b>", "").replace("</b>", ""))
        return 0
    setup_logging()
    lock = RunLock()
    if not lock.acquire():
        log.warning("Another engine instance is running - exiting without scanning.")
        return 0
    rc = 0
    st = load_state()
    now = now_ms()
    log.info("MIDAS ICT/SMC engine v%s | %s | active=%d", VERSION, iso(now), len(st["active"]))
    try:
        run_scan(st, now)
        st["scan"]["last_ok_ms"] = now_ms()
        maybe_summary(st, now_ms())
        maybe_weekly_report(st, now_ms())
        flush_outbox(st, None, now_ms())
    except Exception as e:
        log.error("Unexpected scan error: %s", scrub(e))
        log.error(scrub(traceback.format_exc()))
    finally:
        try:
            save_state(st)
            log.info("State saved: active=%d history=%d net_r=%+.2f", len(st["active"]), len(st["history"]),
                     st["totals"]["net_r"])
        except Exception as e:
            log.error("FAILED to save state: %s", e)
            rc = 1
        lock.release()
    return rc


if __name__ == "__main__":
    sys.exit(main())
