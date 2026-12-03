#!/usr/bin/env python3
import hashlib
import html
import json
import logging
import math
import os
import random
import re
import shutil
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

# ============================================================================
# CONFIGURATION
# ============================================================================
SCHEMA_VERSION = 1
COIN = "xyz:GOLD"
DEX = "xyz"
HL_URL = "https://api.hyperliquid.xyz/info"
STATE_FILE = "state.json"
CACHE_FILE = "candle_cache.json"

TF_MS = {"5m": 300000, "15m": 900000, "1h": 3600000, "4h": 14400000}
CACHE_LEN = {"5m": 720, "15m": 600, "1h": 500, "4h": 420}
MIN_BARS = {"5m": 200, "15m": 200, "1h": 220, "4h": 215}
DAY_MS = 86400000
ASIA_MS = 8 * 3600000
SWING_N = 3
DISP_BODY = 0.9
DISP_RATIO = 0.55

FEE_BPS_ROUND_TRIP = 4.0
FRONT_RUN_ATR = 0.10
MIN_ENTRY_TP_ATR = 0.3

MAX_OPEN_TOTAL = 3
DAILY_LOSS_R = 4.0
SIGNAL_ZONE_TTL_MS = 6 * 3600000
MIN_N_PROFILE = 30
MIN_N_BUCKET = 15
MIN_N_CALIB = 30
SUMMARY_HOUR_UTC = 21

PROFILES = {
    "SCALP": dict(
        htf="1h", mtf="15m", ltf="5m", sweep_window=50, mss_max_age=30, touch_bars=4,
        max_dist=0.8, sl_buf=0.25, sl_buf_mtf=0.0, risk_min=0.8, risk_max=5.0,
        min_rr=2.0, max_tp=16.0, tp_ltf=True, pend_min=30, hold_min=240,
        cd_min=15, loss_cd_min=60, base_thr=63, leg_min=1.8, max_open=2),
    "INTRADAY": dict(
        htf="4h", mtf="1h", ltf="15m", sweep_window=40, mss_max_age=16, touch_bars=2,
        max_dist=0.8, sl_buf=0.30, sl_buf_mtf=0.15, risk_min=0.9, risk_max=6.0,
        min_rr=2.0, max_tp=22.0, tp_ltf=False, pend_min=120, hold_min=1440,
        cd_min=90, loss_cd_min=180, base_thr=66, leg_min=1.8, max_open=2),
}
CLS_W = {"PD": 1.0, "AS": 0.9, "EQ": 0.95, "HTF": 0.9, "MTF": 0.75, "LTF": 0.5}
MAJOR = {"PD", "AS", "EQ", "HTF", "MTF"}

CT, CO, CH, CL, CC, CV = range(6)

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gold")


# ============================================================================
# UTILITIES
# ============================================================================
def utc_date(ms):
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def utc_hm(ms):
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%H:%M")


def clamp(x, lo, hi):
    return max(lo, min(hi, x))


def fp(x):
    return f"{x:.2f}"


def mirror(c):
    return [[x[CT], -x[CO], -x[CL], -x[CH], -x[CC], x[CV]] for x in c]


def is_market_closed_window(ms):
    dt = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
    wd, h = dt.weekday(), dt.hour
    return wd == 5 or (wd == 4 and h >= 22) or (wd == 6 and h < 22)


# ============================================================================
# INDICATORS
# ============================================================================
def ema(v, n):
    out = [None] * len(v)
    if len(v) < n:
        return out
    s = sum(v[:n]) / n
    out[n - 1] = s
    k = 2.0 / (n + 1)
    for i in range(n, len(v)):
        s = v[i] * k + s * (1 - k)
        out[i] = s
    return out


def calc_atr(c, n=14):
    out = [None] * len(c)
    if len(c) < n:
        return out
    tr = [c[0][CH] - c[0][CL]]
    for i in range(1, len(c)):
        pc = c[i - 1][CC]
        tr.append(max(c[i][CH] - c[i][CL], abs(c[i][CH] - pc), abs(c[i][CL] - pc)))
    a = sum(tr[:n]) / n
    out[n - 1] = a
    for i in range(n, len(c)):
        a = (a * (n - 1) + tr[i]) / n
        out[i] = a
    return out


def calc_rsi(cl, n=14):
    out = [None] * len(cl)
    if len(cl) <= n:
        return out
    g = l = 0.0
    for i in range(1, n + 1):
        d = cl[i] - cl[i - 1]
        g += max(d, 0)
        l += max(-d, 0)
    ag, al = g / n, l / n
    out[n] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    for i in range(n + 1, len(cl)):
        d = cl[i] - cl[i - 1]
        ag = (ag * (n - 1) + max(d, 0)) / n
        al = (al * (n - 1) + max(-d, 0)) / n
        out[i] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    return out


def calc_adx(c, n=14):
    N = len(c)
    out = [None] * N
    if N < 2 * n + 1:
        return out
    tr = [0.0] * N
    pdm = [0.0] * N
    ndm = [0.0] * N
    for i in range(1, N):
        up = c[i][CH] - c[i - 1][CH]
        dn = c[i - 1][CL] - c[i][CL]
        pdm[i] = up if (up > dn and up > 0) else 0.0
        ndm[i] = dn if (dn > up and dn > 0) else 0.0
        pc = c[i - 1][CC]
        tr[i] = max(c[i][CH] - c[i][CL], abs(c[i][CH] - pc), abs(c[i][CL] - pc))
    st, sp, sn = sum(tr[1:n + 1]), sum(pdm[1:n + 1]), sum(ndm[1:n + 1])
    dx = [None] * N

    def dxv():
        if st <= 0:
            return 0.0
        pdi, ndi = 100 * sp / st, 100 * sn / st
        return 0.0 if pdi + ndi == 0 else 100 * abs(pdi - ndi) / (pdi + ndi)

    dx[n] = dxv()
    for i in range(n + 1, N):
        st = st - st / n + tr[i]
        sp = sp - sp / n + pdm[i]
        sn = sn - sn / n + ndm[i]
        dx[i] = dxv()
    a = sum(dx[n:2 * n]) / n
    out[2 * n - 1] = a
    for i in range(2 * n, N):
        a = (a * (n - 1) + dx[i]) / n
        out[i] = a
    return out


def calc_vwap(c):
    if not c:
        return None
    day = c[-1][CT] // DAY_MS * DAY_MS
    pv = v = 0.0
    for x in c:
        if x[CT] >= day:
            pv += (x[CH] + x[CL] + x[CC]) / 3.0 * x[CV]
            v += x[CV]
    return pv / v if v > 0 else None


def rvol_at(c, i, n=20):
    if i < n or i >= len(c):
        return None
    m = sum(x[CV] for x in c[i - n:i]) / n
    return c[i][CV] / m if m > 0 else None


def indicators(c):
    cl = [x[CC] for x in c]
    e21, e50, e200 = ema(cl, 21), ema(cl, 50), ema(cl, 200)
    at, rs, ad = calc_atr(c), calc_rsi(cl), calc_adx(c)
    vals = [a for a in at[-50:] if a]
    ratio = at[-1] / (sum(vals) / len(vals)) if at[-1] and vals else None
    rng20 = (max(x[CH] for x in c[-20:]) - min(x[CL] for x in c[-20:])) / at[-1] if at[-1] else None
    return dict(close=cl[-1], e21=e21[-1], e50=e50[-1], e200=e200[-1], atr=at[-1],
                rsi=rs[-1], adx=ad[-1], atr_ratio=ratio, rng20=rng20, vwap=calc_vwap(c))


# ============================================================================
# SMC STRUCTURE
# ============================================================================
class TFS:
    def __init__(self, name, c):
        self.name, self.c, self.n, self.ms = name, c, SWING_N, TF_MS[name]
        self.T = [x[CT] for x in c]
        self.O = [x[CO] for x in c]
        self.H = [x[CH] for x in c]
        self.L = [x[CL] for x in c]
        self.C = [x[CC] for x in c]
        self.V = [x[CV] for x in c]
        self.atr = calc_atr(c)
        self.sh, self.sl, self.events, self.trend = [], [], [], 0
        self._scan()

    def disp(self, j, d=1):
        a = self.atr[j] if 0 <= j < len(self.atr) else None
        if not a:
            return False
        body = (self.C[j] - self.O[j]) * d
        rng = self.H[j] - self.L[j]
        return rng > 0 and body >= DISP_BODY * a and body >= DISP_RATIO * rng

    def _scan(self):
        n, N, H, L, C = self.n, len(self.c), self.H, self.L, self.C
        ph, pl = set(), set()
        for i in range(n, N - n):
            if all(H[i] >= H[j] for j in range(i - n, i)) and all(H[i] > H[j] for j in range(i + 1, i + n + 1)):
                ph.add(i)
            if all(L[i] <= L[j] for j in range(i - n, i)) and all(L[i] < L[j] for j in range(i + 1, i + n + 1)):
                pl.add(i)
        hi = lo = None
        hb = lb = True
        trend = 0
        for j in range(N):
            p = j - n
            if p in ph:
                self.sh.append((p, H[p]))
                hi, hb = (p, H[p]), False
            if p in pl:
                self.sl.append((p, L[p]))
                lo, lb = (p, L[p]), False
            if hi and not hb and C[j] > hi[1]:
                typ = "BOS" if trend >= 0 else "CHOCH"
                dsp = self.disp(j, 1) or self.disp(j - 1, 1)
                if typ == "CHOCH" and dsp:
                    typ = "MSS"
                self.events.append(dict(idx=j, dir=1, type=typ, level=hi[1], lvl_idx=hi[0], disp=dsp))
                trend, hb = 1, True
            elif lo and not lb and C[j] < lo[1]:
                typ = "BOS" if trend <= 0 else "CHOCH"
                dsp = self.disp(j, -1) or self.disp(j - 1, -1)
                if typ == "CHOCH" and dsp:
                    typ = "MSS"
                self.events.append(dict(idx=j, dir=-1, type=typ, level=lo[1], lvl_idx=lo[0], disp=dsp))
                trend, lb = -1, True
        self.trend = trend

    def label(self):
        if len(self.sh) >= 2 and len(self.sl) >= 2:
            hh = self.sh[-1][1] > self.sh[-2][1]
            hl = self.sl[-1][1] > self.sl[-2][1]
            if hh and hl:
                return 1
            if not hh and not hl:
                return -1
        return 0

    def swept_hi(self, price, since_ts):
        for k in range(len(self.T) - 1, -1, -1):
            if self.T[k] < since_ts:
                break
            if self.H[k] >= price:
                return True
        return False

    def swept_lo(self, price, since_ts):
        for k in range(len(self.T) - 1, -1, -1):
            if self.T[k] < since_ts:
                break
            if self.L[k] <= price:
                return True
        return False


def detect_zones(t, a, b):
    a, b = max(a, 3), min(b, len(t.c) - 1)
    H, L, O, C = t.H, t.L, t.O, t.C
    zs = []
    for i in range(max(a, 2), b + 1):
        at = t.atr[i]
        if at and L[i] > H[i - 2] and C[i - 1] > O[i - 1] and (L[i] - H[i - 2]) >= 0.15 * at:
            zs.append(dict(type="FVG", lo=H[i - 2], hi=L[i], idx=i))
    for d in range(a, b + 1):
        if t.disp(d, 1):
            for k in range(d - 1, max(d - 7, 0), -1):
                if C[k] < O[k]:
                    zs.append(dict(type="OB", lo=L[k], hi=H[k], idx=d))
                    break
            base, k = [], d - 1
            while k >= max(d - 3, 0) and t.atr[k] and (H[k] - L[k]) <= 0.9 * t.atr[k]:
                base.append(k)
                k -= 1
            if len(base) >= 2:
                zs.append(dict(type="SD", lo=min(L[q] for q in base), hi=max(H[q] for q in base), idx=d))
        if t.disp(d, -1):
            for k in range(d - 1, max(d - 7, 0), -1):
                if C[k] > O[k]:
                    for q in range(d + 1, b + 1):
                        if C[q] > H[k]:
                            zs.append(dict(type="BRK", lo=L[k], hi=H[k], idx=q))
                            break
                    break
    return zs


def merge_zones(zs, atr):
    out = list(zs)
    for i in range(len(zs)):
        for j in range(i + 1, len(zs)):
            x, y = zs[i], zs[j]
            if x["type"] == y["type"]:
                continue
            lo, hi = max(x["lo"], y["lo"]), min(x["hi"], y["hi"])
            if hi - lo >= 0.1 * atr:
                types = sorted({*x["type"].split("+"), *y["type"].split("+")})
                out.append(dict(type="+".join(types), lo=lo, hi=hi, idx=max(x["idx"], y["idx"])))
    return out


def session_levels(c, now_ms):
    day = now_ms // DAY_MS * DAY_MS
    prev = day - DAY_MS

    def rng(a, b):
        xs = [x for x in c if a <= x[CT] < b]
        return (min(x[CL] for x in xs), max(x[CH] for x in xs), len(xs)) if xs else None

    out = {"lo": [], "hi": []}
    pdr = rng(prev, day)
    if pdr and pdr[2] >= 80:
        out["lo"].append(dict(price=pdr[0], avail=day, cls="PD"))
        out["hi"].append(dict(price=pdr[1], avail=day, cls="PD"))
    asr, av = rng(day, day + ASIA_MS), day + ASIA_MS
    if not (now_ms >= av and asr and asr[2] >= 28):
        asr, av = rng(prev, prev + ASIA_MS), prev + ASIA_MS
    if asr and asr[2] >= 28:
        out["lo"].append(dict(price=asr[0], avail=av, cls="AS"))
        out["hi"].append(dict(price=asr[1], avail=av, cls="AS"))
    return out


def zone_overlap(a_lo, a_hi, b_lo, b_hi):
    ov = min(a_hi, b_hi) - max(a_lo, b_lo)
    if ov <= 0:
        return False
    return ov >= 0.5 * min(max(a_hi - a_lo, 1e-9), max(b_hi - b_lo, 1e-9))


# ============================================================================
# ANALYZER (SMC state machine evaluated deterministically on closed candles)
# ============================================================================
class Analyzer:
    def __init__(self, raw, now_ms, spread):
        self.raw, self.now, self.spread = raw, now_ms, spread
        self.ctx = {1: {tf: TFS(tf, raw[tf]) for tf in raw},
                    -1: {tf: TFS(tf, mirror(raw[tf])) for tf in raw}}
        self.ind = {tf: indicators(raw[tf]) for tf in raw}
        self.sess = {1: session_levels(raw["15m"], now_ms), -1: session_levels(mirror(raw["15m"]), now_ms)}
        self.vwap = {tf: self.ind[tf]["vwap"] for tf in raw}

    def bias(self, tf):
        t, i = self.ctx[1][tf], self.ind[tf]
        s = 2 * t.trend + t.label()

        def sg(a, b):
            return 0 if a is None or b is None else (1 if a > b else -1 if a < b else 0)
        s += sg(i["close"], i["e50"]) + sg(i["e21"], i["e50"]) + sg(i["e50"], i["e200"])
        return 1 if s >= 3 else -1 if s <= -3 else 0

    def regime(self, prof):
        P = PROFILES[prof]
        i, st = self.ind[P["mtf"]], self.ctx[1][P["mtf"]]
        adx, ar, rg = i["adx"] or 0, i["atr_ratio"] or 1.0, i["rng20"] or 9.0
        N = len(st.c)
        up = i["e21"] is not None and i["e50"] is not None and i["e21"] > i["e50"] and i["close"] > i["e50"]
        dn = i["e21"] is not None and i["e50"] is not None and i["e21"] < i["e50"] and i["close"] < i["e50"]
        if any(e["idx"] >= N - 9 and e["type"] in ("CHOCH", "MSS") for e in st.events):
            return "REVERSAL"
        if adx >= 22 and up and st.trend >= 0:
            return "BULL_TREND"
        if adx >= 22 and dn and st.trend <= 0:
            return "BEAR_TREND"
        if ar >= 1.4:
            return "VOL_EXPANSION"
        if rg <= 4.0 and adx < 20:
            return "CONSOLIDATION"
        if ar <= 0.7:
            return "VOL_CONTRACTION"
        if adx < 20:
            return "SIDEWAYS"
        return "BULL_TREND" if up else "BEAR_TREND" if dn else "SIDEWAYS"

    @staticmethod
    def regime_adj(reg, d, stype):
        cont = stype == "CONTINUATION"
        td = {"BULL_TREND": 1, "BEAR_TREND": -1}.get(reg, 0)
        if td:
            if td == d:
                return (-2, 7) if cont else (0, 5)
            return 6, 1
        if reg in ("SIDEWAYS", "CONSOLIDATION"):
            return (8, 1) if cont else (3, 5)
        if reg == "VOL_EXPANSION":
            return 4, 2
        if reg == "VOL_CONTRACTION":
            return 3, 3
        if reg == "REVERSAL":
            return (4, 3) if cont else (-1, 6)
        return 3, 2

    def cost(self, atr, price):
        sp = 0.08 * atr if self.spread is None else max(self.spread, 0.03 * atr)
        return sp + price * FEE_BPS_ROUND_TRIP / 1e4 + 0.02 * atr

    def sweep_levels(self, d, P):
        cx, out = self.ctx[d], []
        for key, cls, lim in ((P["ltf"], "LTF", 40), (P["mtf"], "MTF", 25), (P["htf"], "HTF", 15)):
            t = cx[key]
            sw = t.sl[-lim:]
            a = t.atr[-1] or 0
            for idx, pr in sw:
                out.append(dict(price=pr, avail=t.T[idx + t.n] + t.ms, cls=cls))
            for i in range(len(sw)):
                for j in range(i + 1, len(sw)):
                    if abs(sw[i][1] - sw[j][1]) <= 0.15 * a and sw[j][0] - sw[i][0] <= 60:
                        av = max(t.T[sw[i][0] + t.n], t.T[sw[j][0] + t.n]) + t.ms
                        out.append(dict(price=min(sw[i][1], sw[j][1]), avail=av, cls="EQ"))
        return out + self.sess[d]["lo"]

    def target_levels(self, d, P, entry):
        cx, out = self.ctx[d], []
        lt = cx[P["ltf"]]
        for key, cls, lim in ((P["ltf"], "LTF", 40), (P["mtf"], "MTF", 25), (P["htf"], "HTF", 15)):
            if cls == "LTF" and not P["tp_ltf"]:
                continue
            t = cx[key]
            sw = t.sh[-lim:]
            a = t.atr[-1] or 0
            for idx, pr in sw:
                if pr > entry and max(t.H[idx + 1:]) < pr:
                    out.append(dict(price=pr, avail=t.T[idx + t.n] + t.ms, cls=cls))
            for i in range(len(sw)):
                for j in range(i + 1, len(sw)):
                    if abs(sw[i][1] - sw[j][1]) <= 0.15 * a and sw[j][0] - sw[i][0] <= 60:
                        pr = max(sw[i][1], sw[j][1])
                        if pr > entry and max(t.H[sw[j][0] + 1:]) < pr:
                            av = max(t.T[sw[i][0] + t.n], t.T[sw[j][0] + t.n]) + t.ms
                            out.append(dict(price=pr, avail=av, cls="EQ"))
        out += [x for x in self.sess[d]["hi"] if x["price"] > entry]
        return sorted([x for x in out if not lt.swept_hi(x["price"], x["avail"])], key=lambda x: x["price"])

    def poi_hit(self, d, P, ext, s_ts):
        cx = self.ctx[d]
        for key in (P["mtf"], P["htf"]):
            t = cx[key]
            a = t.atr[-1]
            if not a:
                continue
            for z in detect_zones(t, len(t.c) - 80, len(t.c) - 1):
                if t.T[z["idx"]] + t.ms > s_ts:
                    continue
                if any(t.C[k] < z["lo"] - 0.02 * a for k in range(z["idx"] + 1, len(t.c))):
                    continue
                if z["lo"] - 0.3 * a <= ext <= z["hi"] + 0.3 * a:
                    return f"{key} {z['type']}"
        return None

    def find(self, prof, d):
        P = PROFILES[prof]
        cx, real = self.ctx[d], self.ctx[1]
        t, mt, ht = cx[P["ltf"]], cx[P["mtf"]], cx[P["htf"]]
        N = len(t.c)
        Lx = N - 1
        atr = t.atr[Lx]
        if not atr or N < 60:
            return None, "no_atr"
        bias = self.bias(P["htf"]) * d
        mtrend = real[P["mtf"]].trend * d
        reg = self.regime(prof)
        levels = self.sweep_levels(d, P)
        cands = []
        for s in range(max(3, Lx - P["sweep_window"]), Lx - 1):
            a_s = t.atr[s]
            if not a_s:
                continue
            for lv in levels:
                if lv["avail"] > t.T[s]:
                    continue
                depth = lv["price"] - t.L[s]
                if depth < 0.05 * a_s or depth > 2.5 * a_s:
                    continue
                if t.C[s] > lv["price"]:
                    rb = s
                elif t.C[s + 1] > lv["price"]:
                    rb = s + 1
                else:
                    continue
                ok, k = True, s - 1
                while k >= 0 and t.T[k] >= lv["avail"]:
                    if t.L[k] < lv["price"]:
                        ok = False
                        break
                    k -= 1
                if not ok:
                    continue
                rng = t.H[s] - t.L[s]
                rr = (t.C[s] - t.L[s]) / rng if rng > 0 else 0.0
                dn = depth / a_s
                q = CLS_W[lv["cls"]] * 7 + 3 * min(1.0, rr / 0.6) + (2 if 0.1 <= dn <= 1.2 else 1)
                cands.append(dict(s=s, lv=lv, depth=dn, rej=rr, rb=rb, q=q))
        if not cands:
            return None, "no_sweep"
        cands.sort(key=lambda x: (x["q"], x["s"]), reverse=True)
        best, reason = None, "no_chain"
        px_now = self.raw["5m"][-1][CC] * d
        for cd in cands[:8]:
            res, why = self._chain(prof, d, P, cd, t, mt, ht, atr, bias, mtrend, reg, px_now)
            if res and (best is None or res["score"] > best["score"]):
                best = res
            elif not res:
                reason = why
        return (best, "ok") if best else (None, reason)

    def _chain(self, prof, d, P, cd, t, mt, ht, atr, bias, mtrend, reg, px_now):
        Lx, s = len(t.c) - 1, cd["s"]
        ev = None
        for e in t.events:
            if e["idx"] > s and e["idx"] >= cd["rb"]:
                ev = e
                break
        if ev is None:
            return None, "no_mss"
        if ev["dir"] != 1:
            return None, "bear_break_first"
        m = ev["idx"]
        ext_idx = min(range(s, Lx + 1), key=lambda k: t.L[k])
        ext = t.L[ext_idx]
        if ext_idx > m:
            return None, "failed_mss"
        if Lx - m > P["mss_max_age"]:
            return None, "stale_mss"
        dl = [k for k in range(ext_idx + 1, m + 1) if t.disp(k, 1)]
        if not dl:
            return None, "no_displacement"
        dsp = max(dl, key=lambda k: (t.C[k] - t.O[k]) / t.atr[k])
        peak_idx = max(range(ext_idx, Lx + 1), key=lambda k: t.H[k])
        peak = t.H[peak_idx]
        leg = peak - ext
        if leg < P["leg_min"] * atr:
            return None, "small_leg"
        stype = "REVERSAL" if ev["type"] in ("CHOCH", "MSS") else "CONTINUATION"
        major = cd["lv"]["cls"] in MAJOR
        thr_bias = 0
        if bias == -1:
            if not (stype == "REVERSAL" and ev["type"] == "MSS" and major and mtrend == 1):
                return None, "htf_conflict"
            thr_bias = 8
        elif bias == 0:
            if not (mtrend == 1 or (stype == "REVERSAL" and ev["type"] == "MSS" and major)):
                return None, "htf_neutral_weak"
            thr_bias = 3
        else:
            if stype == "CONTINUATION" and mtrend == -1:
                return None, "mtf_conflict"
        zs = [z for z in detect_zones(t, s, peak_idx) if z["idx"] > s and z["lo"] >= ext]
        zs = merge_zones(zs, atr)
        if not zs:
            return None, "no_poi"
        a_mtf = mt.atr[-1] or atr
        hh = max(mt.H[-60:])
        ll = min(mt.L[-60:])
        ote_hi, ote_lo = peak - 0.62 * leg, peak - 0.79 * leg
        poi_ctx = self.poi_hit(d, P, ext, t.T[s])
        best, last_reason = None, "no_retest"
        for z in zs:
            ft, bad = None, False
            for k in range(z["idx"] + 1, Lx + 1):
                if t.C[k] < z["lo"] - 0.02 * atr:
                    bad = True
                    break
                if ft is None and t.L[k] <= z["hi"]:
                    ft = k
            if bad or ft is None or ft < Lx - P["touch_bars"] + 1:
                continue
            if not (t.C[Lx] > t.O[Lx] and t.C[Lx] > z["lo"]):
                last_reason = "no_confirm_candle"
                continue
            entry = min(t.C[Lx], z["hi"])
            if t.C[Lx] - entry > P["max_dist"] * atr or abs(px_now - entry) > P["max_dist"] * atr:
                last_reason = "entry_too_far"
                continue
            buf = max(P["sl_buf"] * atr, P["sl_buf_mtf"] * a_mtf)
            sl = min(ext, z["lo"]) - buf
            risk = entry - sl
            if not (P["risk_min"] * atr <= risk <= P["risk_max"] * atr) or px_now <= sl:
                last_reason = "risk_bounds"
                continue
            pos = (entry - ll) / (hh - ll) if hh - ll > 1e-9 else 0.5
            if pos > 0.70:
                last_reason = "premium_entry"
                continue
            cost = self.cost(atr, abs(entry))
            tgt = None
            for lv in self.target_levels(d, P, entry):
                if lv["price"] - entry < MIN_ENTRY_TP_ATR * atr:
                    continue
                tp = lv["price"] - FRONT_RUN_ATR * atr
                reward = tp - entry
                if reward <= 0:
                    continue
                if reward > P["max_tp"] * atr:
                    break
                rr = (reward - cost) / (risk + cost)
                if rr >= P["min_rr"]:
                    tgt = (lv, tp, reward, rr)
                    break
                if lv["cls"] in MAJOR:
                    break
            if tgt is None:
                last_reason = "target_space"
                continue
            lv_t, tp, reward, rr = tgt
            if px_now >= tp:
                continue
            sc, comps = self._score(prof, d, P, dict(
                bias=bias, mtrend=mtrend, ev=ev, t=t, mt=mt, m=m, cd=cd, z=z, pos=pos,
                ote=(z["lo"] <= ote_hi and z["hi"] >= ote_lo), dsp=dsp, leg=leg, atr=atr,
                rr=rr, reg=reg, stype=stype, ft=ft, Lx=Lx, poi_ctx=poi_ctx, entry=entry))
            cand = dict(score=sc, comps=comps, entry=entry, zlo=z["lo"], zhi=z["hi"], sl=sl, tp=tp,
                        risk=risk, reward=reward, cost=cost, rr=rr, stype=stype, regime=reg,
                        poi=z["type"], liq=cd["lv"]["cls"], ev=ev["type"], bias=bias, mtrend=mtrend,
                        sweep_ts=t.T[s], mss_ts=t.T[m], track_ts=t.T[Lx] + t.ms, thr_bias=thr_bias,
                        ote=(z["lo"] <= ote_hi and z["hi"] >= ote_lo), poi_ctx=poi_ctx,
                        tp_cls=lv_t["cls"], atr=atr, rvol=rvol_at(self.raw[P["ltf"]], dsp),
                        scope="internal" if cd["lv"]["cls"] == "LTF" else "external")
            if best is None or sc > best["score"]:
                best = cand
        return (best, "ok") if best else (None, last_reason)

    def _score(self, prof, d, P, x):
        t, atr, ev, cd, z = x["t"], x["atr"], x["ev"], x["cd"], x["z"]
        S = {}
        mtf_ev = any(e["dir"] == 1 and e["idx"] >= len(x["mt"].c) - 20 for e in x["mt"].events)
        S["alignment"] = {1: 6, 0: 3, -1: 0}[x["bias"]] + {1: 4, 0: 2, -1: 0}[x["mtrend"]] + (2 if mtf_ev else 0)
        base = {"MSS": 8, "CHOCH": 6, "BOS": 6}[ev["type"]]
        S["structure"] = base + (2 if t.C[x["m"]] - ev["level"] >= 0.2 * atr else 0)
        S["sweep"] = min(12.0, cd["q"])
        ty = z["type"].split("+")
        pb = 6 if ("FVG" in ty and "OB" in ty) else 5 if len(ty) > 1 else 3 if ty[0] == "SD" else 4
        S["poi"] = pb + (2 if x["ote"] else 0) + (2 if x["pos"] <= 0.5 else 1 if x["pos"] <= 0.7 else 0) + (2 if x["poi_ctx"] else 0)
        bd = (t.C[x["dsp"]] - t.O[x["dsp"]]) / t.atr[x["dsp"]]
        lg = x["leg"] / atr
        S["displacement"] = (5 if bd >= 1.6 else 4 if bd >= 1.2 else 3) + (3 if lg >= 3 else 2 if lg >= 2 else 1)
        Lx = x["Lx"]
        rng = t.H[Lx] - t.L[Lx]
        wick = (min(t.O[Lx], t.C[Lx]) - t.L[Lx]) / rng if rng > 0 else 0
        S["entry_confirm"] = (3 if wick >= 0.5 else 2) + (2 if t.C[Lx] > (z["lo"] + z["hi"]) / 2 else 0) + \
                             (1 if t.C[Lx] - x["entry"] <= 0.25 * atr else 0)
        i_m, i_l = self.ind[P["mtf"]], self.ind[P["ltf"]]

        def sg(a, b):
            return 0 if a is None or b is None else (1 if d * (a - b) > 0 else 0)
        S["ema"] = 2 * (sg(i_m["e21"], i_m["e50"]) + sg(i_m["close"], i_m["e50"]) + sg(i_m["e50"], i_m["e200"]))
        vw = self.vwap[P["ltf"]]
        px = self.raw[P["ltf"]][-1][CC]
        S["vwap"] = 0 if vw is None else 4 if d * (px - vw) > 0 else 2 if abs(px - vw) <= 0.5 * atr else 0
        rs = i_l["rsi"]
        rs = None if rs is None else (rs if d == 1 else 100 - rs)
        S["rsi"] = 0 if rs is None else 4 if 38 <= rs <= 68 else 2 if (28 <= rs < 38 or 68 < rs <= 75) else 0
        adx = i_m["adx"] or 0
        if x["stype"] == "CONTINUATION":
            S["adx"] = 3 if adx >= 22 else 1 if adx >= 16 else 0
        else:
            S["adx"] = 3 if adx <= 25 else 1
        rv = rvol_at(self.raw[P["ltf"]], x["dsp"])
        S["rvol"] = 1 if rv is None else 3 if rv >= 1.3 else 2 if rv >= 1.0 else 1 if rv >= 0.7 else 0
        S["rr"] = clamp(3 + (x["rr"] - 2.0) * 3.5, 0, 8)
        _, rsc = self.regime_adj(x["reg"], d, x["stype"])
        S["regime"] = rsc
        age_m = Lx - x["m"]
        S["timing"] = (3 if age_m <= 6 else 1) + (2 if x["ft"] == Lx else 1)
        total = int(round(sum(S.values())))
        return clamp(total, 0, 100), {k: round(v, 1) for k, v in S.items()}


# ============================================================================
# STATS / LEARNING HELPERS
# ============================================================================
def blank():
    return {"n": 0, "w": 0, "l": 0, "r": 0.0, "gp": 0.0, "gl": 0.0}


def upd(b, R):
    b["n"] += 1
    b["r"] += R
    if R > 0:
        b["w"] += 1
        b["gp"] += R
    else:
        b["l"] += 1
        b["gl"] += -R


def pf(b):
    return b["gp"] / b["gl"] if b["gl"] > 0 else None


def wr(b):
    return 100.0 * b["w"] / b["n"] if b["n"] else 0.0


def fmt_pf(b):
    v = pf(b)
    return "n/a" if v is None else f"{v:.2f}"


# ============================================================================
# ENGINE
# ============================================================================
class Engine:
    def __init__(self):
        self.now = int(time.time() * 1000)
        self.last_req = 0.0
        self.s = None
        self.cache = {}
        self.cache_dirty = False
        self.spread = None
        self.fatal_notes = []

    # ---------------- state ----------------
    def new_state(self):
        return dict(schema=SCHEMA_VERSION, created=self.now, signals=[], history=[], seen=[],
                    zones=[], outbox=[], sent=[], cooldowns={}, daily_sent="", ver=0,
                    risk=dict(streak=0, pause_until=0, breaker_until=0, breaker_reset=0, pbreaker={}, last_loss_ts=0),
                    stats=dict(total=blank(), profiles={p: blank() for p in PROFILES}, setups={}, regimes={},
                               pois={}, liqs={}, bands={}, daily={},
                               funnel=dict(signals=0, filled=0, expired=0, invalidated=0, timeouts=0, by_profile={})),
                    recent=[], health=dict(bad_since=0, last_alert={}), run=dict(started=0, completed=0))

    def migrate(self, st):
        base = self.new_state()
        for k, v in base.items():
            st.setdefault(k, v)
        for k, v in base["risk"].items():
            st["risk"].setdefault(k, v)
        for k, v in base["stats"].items():
            st["stats"].setdefault(k, v)
        for p in PROFILES:
            st["stats"]["profiles"].setdefault(p, blank())
        st["schema"] = SCHEMA_VERSION
        return st

    def load_state(self):
        for path in (STATE_FILE, STATE_FILE + ".bak"):
            if not os.path.exists(path):
                continue
            try:
                with open(path, "r") as f:
                    st = json.load(f)
                if not isinstance(st, dict) or "schema" not in st:
                    raise ValueError("bad structure")
                if st["schema"] > SCHEMA_VERSION:
                    raise ValueError("newer schema")
                self.s = self.migrate(st)
                if path.endswith(".bak"):
                    self.fatal_notes.append("State file was corrupt; restored from backup.")
                return
            except Exception as e:
                log.error("State load failed (%s): %s", path, e)
        if os.path.exists(STATE_FILE) or os.path.exists(STATE_FILE + ".bak"):
            self.fatal_notes.append("State corrupt and unrecoverable; started with fresh state.")
        self.s = self.new_state()

    @staticmethod
    def dump(obj):
        data = json.dumps(obj, indent=2)
        return re.sub(r"\[\n\s*(-?[\d.eE+-]+(?:,\n\s*-?[\d.eE+-]+)*)\n\s*\]",
                      lambda m: "[" + re.sub(r",\n\s*", ", ", m.group(1)) + "]", data)

    @staticmethod
    def atomic_write(path, data, backup=False):
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        if backup and os.path.exists(path):
            try:
                shutil.copyfile(path, path + ".bak")
            except Exception as e:
                log.warning("Backup failed: %s", e)
        os.replace(tmp, path)

    def save_state(self):
        self.s["ver"] += 1
        self.atomic_write(STATE_FILE, self.dump(self.s), backup=True)
        if self.cache_dirty:
            self.atomic_write(CACHE_FILE, self.dump(dict(schema=SCHEMA_VERSION, cache=self.cache)))
            self.cache_dirty = False

    def load_cache(self):
        legacy = self.s.pop("cache", None)
        try:
            if os.path.exists(CACHE_FILE):
                with open(CACHE_FILE, "r") as f:
                    c = json.load(f)
                if isinstance(c, dict) and isinstance(c.get("cache"), dict):
                    self.cache = {k: v for k, v in c["cache"].items() if k in TF_MS and isinstance(v, list)}
                    return
                raise ValueError("bad structure")
        except Exception as e:
            log.error("Candle cache unreadable (%s); will refetch from Hyperliquid", e)
        if isinstance(legacy, dict):
            self.cache = {k: v for k, v in legacy.items() if k in TF_MS and isinstance(v, list)}
            self.cache_dirty = True

    # ---------------- hyperliquid ----------------
    def hl_post(self, payload, tries=4):
        last = None
        for a in range(tries):
            gap = 0.3 - (time.time() - self.last_req)
            if gap > 0:
                time.sleep(gap)
            try:
                req = urllib.request.Request(HL_URL, data=json.dumps(payload).encode(),
                                             headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=20) as r:
                    body = r.read()
                self.last_req = time.time()
                return json.loads(body)
            except urllib.error.HTTPError as e:
                self.last_req = time.time()
                last = f"HTTP {e.code}"
                if e.code not in (429, 500, 502, 503, 504):
                    break
            except Exception as e:
                self.last_req = time.time()
                last = repr(e)
            time.sleep(min(30, 2.0 * (1.8 ** a) + random.random()))
        raise RuntimeError(f"Hyperliquid request failed: {last}")

    def validate_instrument(self):
        meta = self.hl_post({"type": "meta", "dex": DEX})
        for u in meta.get("universe", []):
            name = str(u.get("name", "")).upper()
            if name in (COIN.upper(), "GOLD") and not u.get("isDelisted"):
                return True
        return False

    @staticmethod
    def valid_row(r):
        try:
            o, h, l, c, v = r[CO], r[CH], r[CL], r[CC], r[CV]
            if not all(math.isfinite(z) for z in (o, h, l, c, v)):
                return False
            return min(o, h, l, c) > 0 and v >= 0 and h >= max(o, c, l) and l <= min(o, c, h)
        except Exception:
            return False

    def fetch_tf(self, tf):
        ms = TF_MS[tf]
        rows = self.cache.get(tf, [])
        need = CACHE_LEN[tf]
        if rows and self.now - rows[-1][0] <= need * ms:
            start = rows[-1][0]
        else:
            start, rows = self.now - need * ms, []
        data = self.hl_post({"type": "candleSnapshot",
                             "req": {"coin": COIN, "interval": tf, "startTime": int(start), "endTime": int(self.now)}})
        if not isinstance(data, list):
            raise RuntimeError("unexpected candle payload")
        merged = {r[0]: r for r in rows}
        bad = 0
        for x in data:
            try:
                r = [int(x["t"]), float(x["o"]), float(x["h"]), float(x["l"]), float(x["c"]), float(x["v"])]
            except Exception:
                bad += 1
                continue
            if r[0] + ms > self.now:
                continue
            if not self.valid_row(r):
                bad += 1
                continue
            merged[r[0]] = r
        out = [merged[k] for k in sorted(merged)][-need:]
        if data and bad / max(len(data), 1) > 0.05:
            raise RuntimeError(f"{tf}: {bad} invalid candles of {len(data)}")
        self.cache[tf] = out
        self.cache_dirty = True
        return out

    def check_quality(self, tf, rows):
        ms = TF_MS[tf]
        if len(rows) < MIN_BARS[tf]:
            return f"{tf}: insufficient history ({len(rows)})"
        age = self.now - (rows[-1][0] + ms)
        if age > 2 * ms + 600000:
            return f"{tf}: stale ({age // 60000} min old)"
        w = rows[-100:]
        span = (w[-1][0] - w[0][0]) // ms + 1
        if (span - len(w)) / span > 0.15:
            return f"{tf}: too many gaps"
        w12 = rows[-12:]
        if (w12[-1][0] - w12[0][0]) // ms + 1 - len(w12) > 2:
            return f"{tf}: recent gaps"
        for i in range(1, len(w)):
            if abs(w[i][CC] / w[i - 1][CC] - 1) > 0.10:
                return f"{tf}: abnormal price jump"
        return None

    def update_data(self):
        reasons, raw = [], {}
        try:
            if not self.validate_instrument():
                reasons.append(f"{COIN} not available on Hyperliquid")
        except Exception as e:
            reasons.append(f"instrument validation failed: {e}")
        for tf in TF_MS:
            try:
                rows = self.fetch_tf(tf)
            except Exception as e:
                rows = self.cache.get(tf, [])
                reasons.append(f"{tf}: fetch failed ({e})")
            raw[tf] = rows
            q = self.check_quality(tf, rows)
            if q:
                reasons.append(q)
        try:
            bk = self.hl_post({"type": "l2Book", "coin": COIN}, tries=2)
            bids, asks = bk["levels"][0], bk["levels"][1]
            self.spread = max(0.0, float(asks[0]["px"]) - float(bids[0]["px"]))
        except Exception:
            self.spread = None
        return raw, reasons

    # ---------------- telegram ----------------
    def tg_send(self, text):
        tok, chat = os.environ.get("TG_BOT_TOKEN"), os.environ.get("TG_CHAT_ID")
        if not tok or not chat:
            log.warning("Telegram credentials missing; message dropped")
            return "nocfg"
        url = f"https://api.telegram.org/bot{tok}/sendMessage"
        for mode in ("HTML", None):
            payload = {"chat_id": chat, "disable_web_page_preview": True}
            if mode:
                payload["parse_mode"] = mode
                payload["text"] = text[:4000]
            else:
                payload["text"] = re.sub(r"<[^>]+>", "", html.unescape(text))[:4000]
            fallback = False
            for a in range(4):
                try:
                    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                                 headers={"Content-Type": "application/json"})
                    with urllib.request.urlopen(req, timeout=20) as r:
                        if json.loads(r.read()).get("ok"):
                            return "ok"
                except urllib.error.HTTPError as e:
                    body = ""
                    try:
                        body = e.read().decode()
                    except Exception:
                        pass
                    if e.code == 429:
                        ra = 3
                        try:
                            ra = int(json.loads(body)["parameters"]["retry_after"])
                        except Exception:
                            pass
                        time.sleep(min(ra, 30) + 1)
                        continue
                    if e.code == 400 and mode == "HTML":
                        fallback = True
                        break
                    if 400 <= e.code < 500:
                        log.error("Telegram fatal %s: %s", e.code, body[:200])
                        return "fatal"
                except Exception as e:
                    log.warning("Telegram error: %r", e)
                time.sleep(2 ** a)
            if not fallback:
                break
        return "fail"

    def enqueue(self, mid, text):
        if mid in self.s["sent"] or any(o["id"] == mid for o in self.s["outbox"]):
            return
        self.s["outbox"].append(dict(id=mid, text=text, ts=self.now, tries=0))
        self.s["outbox"] = self.s["outbox"][-100:]

    def flush(self):
        for o in list(self.s["outbox"]):
            if self.now - o["ts"] > 24 * 3600000 or o["tries"] >= 8:
                self.s["outbox"].remove(o)
                continue
            res = self.tg_send(o["text"])
            if res in ("ok", "fatal", "nocfg"):
                self.s["outbox"].remove(o)
                self.s["sent"] = (self.s["sent"] + [o["id"]])[-600:]
                self.save_state()
            else:
                o["tries"] += 1
                self.save_state()
                break
        self.save_state()

    def alert(self, key, text, cooldown_ms=6 * 3600000):
        la = self.s["health"]["last_alert"]
        if self.now - la.get(key, 0) < cooldown_ms:
            return
        la[key] = self.now
        self.enqueue(f"health:{key}:{self.now // cooldown_ms}", "⚠️ <b>GOLD ENGINE ALERT</b>\n" + html.escape(text))

    # ---------------- risk / learning ----------------
    def today(self):
        return utc_date(self.now)

    def day_stats(self, date):
        return self.s["stats"]["daily"].setdefault(date, dict(n=0, w=0, l=0, r=0.0, sig=0))

    def learning_delta(self, prof, stype, reg, poi, liq):
        st = self.s["stats"]
        d = 0.0
        p = st["profiles"][prof]
        if p["n"] >= MIN_N_PROFILE:
            d += clamp(-(p["r"] / p["n"]) * 6, -3, 5)
        for grp, key in (("setups", stype), ("regimes", reg), ("pois", poi), ("liqs", liq)):
            b = st[grp].get(f"{prof}|{key}")
            if b and b["n"] >= MIN_N_BUCKET:
                d += clamp(-(b["r"] / (b["n"] + MIN_N_BUCKET)) * 5, -1.5, 2.5)
        return clamp(d, -4, 8)

    def calibration_text(self, prof, score):
        b = self.s["stats"]["bands"].get(f"{prof}|{int(score // 10) * 10}")
        if b and b["n"] >= MIN_N_CALIB:
            return f"Calibration: {wr(b):.0f}% hit rate in this score band (n={b['n']}, {b['r'] / b['n']:+.2f}R avg)"
        n = b["n"] if b else 0
        return f"Calibration: building history (n={n}/{MIN_N_CALIB}); score is not a win probability"

    def gate(self, prof):
        rk = self.s["risk"]
        if self.now < rk["breaker_until"]:
            return False, "global breaker"
        if self.now < rk["pause_until"]:
            return False, "loss-streak pause"
        if self.now < rk["pbreaker"].get(prof, 0):
            return False, "profile breaker"
        if self.now < self.s["cooldowns"].get(prof, 0):
            return False, "cooldown"
        if self.day_stats(self.today())["r"] <= -DAILY_LOSS_R:
            return False, "daily loss limit"
        return True, ""

    def check_breakers(self, close_ts):
        rk = self.s["risk"]
        rec = [r for r in self.s["recent"] if r["ts"] > rk["breaker_reset"]]
        last = rec[-20:]
        if len(last) >= 10:
            tot = sum(r["R"] for r in last)
            gp = sum(r["R"] for r in last if r["R"] > 0)
            gl = -sum(r["R"] for r in last if r["R"] <= 0)
            if tot <= -8 or (len(last) >= 12 and gl > 0 and gp / gl < 0.5):
                rk["breaker_until"] = close_ts + 24 * 3600000
                rk["breaker_reset"] = close_ts
                self.enqueue(f"breaker:global:{close_ts}",
                             f"🛑 <b>GOLD circuit breaker</b>\nNew signals paused 24h (last {len(last)} trades: {tot:+.1f}R).")
        for prof in PROFILES:
            pr = [r for r in rec if r["profile"] == prof][-15:]
            if len(pr) >= 8 and sum(r["R"] for r in pr) <= -7 and close_ts >= rk["pbreaker"].get(prof, 0):
                rk["pbreaker"][prof] = close_ts + 24 * 3600000
                self.s["recent"] = [r for r in self.s["recent"] if r["profile"] != prof or r["ts"] > close_ts]
                self.enqueue(f"breaker:{prof}:{close_ts}",
                             f"🛑 <b>GOLD {prof} breaker</b>\n{prof} paused 24h ({sum(r['R'] for r in pr):+.1f}R over last {len(pr)}).")

    # ---------------- signal lifecycle ----------------
    def resolve(self, sg, result, R, ts):
        sg["status"], sg["close_ts"], sg["R"] = result, ts, (round(R, 3) if R is not None else None)
        st, P = self.s["stats"], PROFILES[sg["profile"]]
        fn = st["funnel"]
        if result in ("TP", "SL", "TIMEOUT"):
            if result == "TIMEOUT":
                fn["timeouts"] += 1
            upd(st["total"], R)
            upd(st["profiles"][sg["profile"]], R)
            for grp, key in (("setups", sg["setup"]), ("regimes", sg["regime"]), ("pois", sg["poi"]), ("liqs", sg["liq"])):
                upd(st[grp].setdefault(f"{sg['profile']}|{key}", blank()), R)
            upd(st["bands"].setdefault(f"{sg['profile']}|{int(sg['score'] // 10) * 10}", blank()), R)
            dd = self.day_stats(utc_date(ts))
            dd["n"] += 1
            dd["r"] += R
            dd["w" if R > 0 else "l"] += 1
            self.s["recent"] = (self.s["recent"] + [dict(ts=ts, R=R, profile=sg["profile"])])[-100:]
            rk = self.s["risk"]
            if R > 0:
                rk["streak"] = 0
            else:
                rk["streak"] += 1
                rk["last_loss_ts"] = ts
                self.s["cooldowns"][sg["profile"]] = max(self.s["cooldowns"].get(sg["profile"], 0),
                                                         ts + P["loss_cd_min"] * 60000)
                if rk["streak"] >= 5:
                    rk["pause_until"] = max(rk["pause_until"], ts + 12 * 3600000)
                elif rk["streak"] >= 3:
                    rk["pause_until"] = max(rk["pause_until"], ts + 3 * 3600000)
            self.check_breakers(ts)
        elif result == "EXPIRED":
            fn["expired"] += 1
        elif result == "INVALIDATED":
            fn["invalidated"] += 1
        self.enqueue(f"sig:{sg['id']}:{result}", self.fmt_close(sg))
        self.s["history"] = (self.s["history"] + [sg])[-400:]
        self.s["signals"] = [x for x in self.s["signals"] if x["id"] != sg["id"]]

    def step(self, sg, x):
        d, t = sg["d"], x[CT]
        end = t + TF_MS["5m"]
        hi, lo, cl = x[CH], x[CL], x[CC]
        entry, sl, tp, risk, cost = sg["entry"], sg["sl"], sg["tp"], sg["risk"], sg["cost"]
        P = PROFILES[sg["profile"]]
        if sg["status"] == "PENDING":
            if t >= sg["expires_ts"]:
                self.resolve(sg, "EXPIRED", None, t)
                return True
            filled = lo <= entry if d == 1 else hi >= entry
            if filled:
                sg["status"], sg["fill_ts"], sg["last_ts"] = "ACTIVE", t, t
                self.s["stats"]["funnel"]["filled"] += 1
                fb = self.s["stats"]["funnel"]["by_profile"].setdefault(sg["profile"], dict(signals=0, filled=0))
                fb["filled"] += 1
                if (lo <= sl) if d == 1 else (hi >= sl):
                    self.resolve(sg, "SL", -(1 + cost / risk), end)
                    return True
                return False
            fav = hi >= tp if d == 1 else lo <= tp
            prog = ((hi - entry) if d == 1 else (entry - lo)) / abs(tp - entry)
            if fav or prog >= 0.6:
                self.resolve(sg, "INVALIDATED", None, t)
                return True
            sg["last_ts"] = t
            return False
        sl_hit = lo <= sl if d == 1 else hi >= sl
        tp_hit = hi >= tp if d == 1 else lo <= tp
        if sl_hit:
            self.resolve(sg, "SL", -(1 + cost / risk), end)
            return True
        if tp_hit:
            self.resolve(sg, "TP", (sg["reward"] - cost) / risk, end)
            return True
        if end - sg["fill_ts"] >= P["hold_min"] * 60000:
            self.resolve(sg, "TIMEOUT", (d * (cl - entry) - cost) / risk, end)
            return True
        sg["last_ts"] = t
        return False

    def monitor(self, c5):
        for sg in list(self.s["signals"]):
            if sg["status"] not in ("PENDING", "ACTIVE"):
                continue
            start = max(sg["track_ts"], sg["last_ts"] + 1) if sg["last_ts"] else sg["track_ts"]
            for x in c5:
                if x[CT] < start:
                    continue
                if self.step(sg, x):
                    break

    # ---------------- generation ----------------
    def open_signals(self):
        return [x for x in self.s["signals"] if x["status"] in ("PENDING", "ACTIVE")]

    def generate(self, an):
        cands = []
        for prof in PROFILES:
            ok, why = self.gate(prof)
            if not ok:
                log.info("%s gated: %s", prof, why)
                continue
            for d in (1, -1):
                try:
                    res, reason = an.find(prof, d)
                except Exception as e:
                    log.exception("analysis error %s %s", prof, d)
                    self.alert(f"analysis:{prof}", f"Analysis error ({prof}): {e!r}")
                    continue
                if not res:
                    log.info("%s %s: no setup (%s)", prof, "LONG" if d == 1 else "SHORT", reason)
                    continue
                reg_d, _ = an.regime_adj(res["regime"], d, res["stype"])
                ld = self.learning_delta(prof, res["stype"], res["regime"], res["poi"], res["liq"])
                thr = PROFILES[prof]["base_thr"] + reg_d + res["thr_bias"] + ld
                res.update(d=d, prof=prof, thr=thr, learn=ld)
                if res["score"] < thr:
                    log.info("%s %s rejected: score %s < thr %.1f", prof, d, res["score"], thr)
                    continue
                cands.append(res)
        cands.sort(key=lambda r: r["score"], reverse=True)
        created = []
        for r in cands:
            sg = self.try_create(r, an)
            if sg:
                created.append(sg)
        return created

    def try_create(self, r, an):
        prof, d = r["prof"], r["d"]
        P = PROFILES[prof]
        entry, zlo, zhi, sl, tp = (d * r["entry"], d * r["zlo"], d * r["zhi"], d * r["sl"], d * r["tp"])
        if d == -1:
            zlo, zhi = zhi, zlo
        key = f"{prof}|{d}|{r['sweep_ts']}|{r['mss_ts']}"
        if key in self.s["seen"]:
            return None
        opens = self.open_signals()
        if len(opens) >= MAX_OPEN_TOTAL or len([o for o in opens if o["profile"] == prof]) >= P["max_open"]:
            log.info("%s skipped: concurrency cap", prof)
            return None
        if any(o["d"] != d for o in opens):
            log.info("%s skipped: conflicting open signal", prof)
            return None
        for o in opens:
            if zone_overlap(zlo, zhi, o["zlo"], o["zhi"]) or abs(entry - o["entry"]) <= 0.5 * r["atr"]:
                log.info("%s skipped: duplicate of open signal", prof)
                return None
        self.s["zones"] = [z for z in self.s["zones"] if self.now - z["ts"] <= SIGNAL_ZONE_TTL_MS]
        if any(z["d"] == d and zone_overlap(zlo, zhi, z["lo"], z["hi"]) for z in self.s["zones"]):
            log.info("%s skipped: zone recently signaled", prof)
            return None
        sid = hashlib.sha1(f"{key}|{round(entry, 2)}".encode()).hexdigest()[:10]
        sg = dict(id=sid, profile=prof, d=d, dir="LONG" if d == 1 else "SHORT", setup=r["stype"],
                  entry=round(entry, 4), zlo=round(zlo, 4), zhi=round(zhi, 4), sl=round(sl, 4), tp=round(tp, 4),
                  risk=round(r["risk"], 4), reward=round(r["reward"], 4), cost=round(r["cost"], 4),
                  rr=round(r["rr"], 2), score=r["score"], comps=r["comps"], regime=r["regime"], poi=r["poi"],
                  liq=r["liq"], ev=r["ev"], scope=r["scope"], ote=r["ote"], poi_ctx=r["poi_ctx"],
                  bias=r["bias"], mtrend=r["mtrend"], tp_cls=r["tp_cls"], rvol=r["rvol"],
                  status="PENDING", created_ts=self.now, track_ts=r["track_ts"],
                  expires_ts=r["track_ts"] + P["pend_min"] * 60000, fill_ts=None, close_ts=None,
                  R=None, last_ts=0, thr=round(r["thr"], 1), cal=self.calibration_text(prof, r["score"]))
        self.s["signals"].append(sg)
        self.s["seen"] = (self.s["seen"] + [key])[-400:]
        self.s["zones"].append(dict(ts=self.now, d=d, lo=zlo, hi=zhi))
        self.s["cooldowns"][prof] = max(self.s["cooldowns"].get(prof, 0), self.now + P["cd_min"] * 60000)
        fn = self.s["stats"]["funnel"]
        fn["signals"] += 1
        fb = fn["by_profile"].setdefault(prof, dict(signals=0, filled=0))
        fb["signals"] += 1
        self.enqueue(f"sig:{sid}:NEW", self.fmt_new(sg))
        log.info("SIGNAL %s %s %s entry=%s sl=%s tp=%s rr=%s score=%s", prof, sg["dir"], sid,
                 sg["entry"], sg["sl"], sg["tp"], sg["rr"], sg["score"])
        return sg

    # ---------------- formatting ----------------
    @staticmethod
    def liq_name(sg):
        hi = sg["d"] == -1
        n = {"PD": "PDH" if hi else "PDL", "AS": "Asian high" if hi else "Asian low",
             "EQ": "equal highs" if hi else "equal lows", "HTF": "HTF swing", "MTF": "MTF swing", "LTF": "LTF swing"}[sg["liq"]]
        return ("buy-side" if hi else "sell-side") + f" sweep ({n}, {sg['scope']})"

    def fmt_new(self, sg):
        e = "🟢" if sg["d"] == 1 else "🔴"
        return "\n".join([
            f"{e} <b>GOLD {sg['dir']}</b> | {sg['profile']}",
            f"Confidence: <b>{sg['score']}/100</b> | Net R:R: <b>{sg['rr']:.2f}</b>",
            "",
            f"<pre>Entry {fp(sg['entry'])}\nTP    {fp(sg['tp'])}\nSL    {fp(sg['sl'])}</pre>",
            f"Regime: {sg['regime']}",
        ])

    def fmt_close(self, sg):
        names = {"TP": "✅ TP HIT", "SL": "❌ SL HIT", "EXPIRED": "⌛ SIGNAL EXPIRED (not filled)",
                 "INVALIDATED": "🚫 SIGNAL INVALIDATED (target space consumed before fill)",
                 "TIMEOUT": "⏱ TIME STOP"}
        t = f"{names[sg['status']]}\nGOLD {sg['dir']} | {sg['profile']} | id {sg['id']}\n" \
            f"Entry {fp(sg['entry'])} | TP {fp(sg['tp'])} | SL {fp(sg['sl'])}"
        if sg["R"] is not None:
            t += f"\nResult: {sg['R']:+.2f}R (net of costs)"
        return t

    def fmt_summary(self, date):
        st = self.s["stats"]
        dd = st["daily"].get(date, dict(n=0, w=0, l=0, r=0.0))
        tot = st["total"]
        fn = st["funnel"]
        opens = self.open_signals()
        lines = [f"📊 <b>GOLD daily summary {date} (UTC)</b>",
                 f"Today: {dd['n']} closed | {dd['w']}W/{dd['l']}L | {dd['r']:+.2f}R",
                 f"Open: {len([o for o in opens if o['status'] == 'PENDING'])} pending, "
                 f"{len([o for o in opens if o['status'] == 'ACTIVE'])} active"]
        if tot["n"]:
            lines.append(f"Overall: {tot['n']} resolved | WR {wr(tot):.0f}% | Net {tot['r']:+.2f}R | "
                         f"PF {fmt_pf(tot)} | Avg {tot['r'] / tot['n']:+.2f}R")
        else:
            lines.append("Overall: no resolved signals yet")
        for p in PROFILES:
            b = st["profiles"][p]
            fb = fn["by_profile"].get(p, dict(signals=0, filled=0))
            fr = f"{100 * fb['filled'] / fb['signals']:.0f}%" if fb["signals"] else "n/a"
            if b["n"]:
                lines.append(f"{p}: {b['n']} resolved | WR {wr(b):.0f}% | {b['r']:+.2f}R | PF {fmt_pf(b)} | fill {fr}")
            else:
                lines.append(f"{p}: {fb['signals']} signals | none resolved | fill {fr}")
        lines.append(f"Signals {fn['signals']} | filled {fn['filled']} | expired {fn['expired']} | "
                     f"invalidated {fn['invalidated']} | time stops {fn['timeouts']}")
        top = sorted([(k, b) for k, b in st["setups"].items() if b["n"] >= 5], key=lambda kb: kb[1]["r"], reverse=True)[:3]
        if top:
            lines.append("Setups: " + "; ".join(f"{k.replace('|', ' ')} {b['r']:+.1f}R/{b['n']}" for k, b in top))
        rk = self.s["risk"]
        paused = [n for n, u in (("global", rk["breaker_until"]), ("streak", rk["pause_until"])) if self.now < u]
        lines.append("Safety: " + ("paused (" + ", ".join(paused) + ")" if paused else "all clear") +
                     f" | loss streak {rk['streak']}")
        return "\n".join(lines)

    def maybe_summary(self):
        dt = datetime.fromtimestamp(self.now / 1000.0, tz=timezone.utc)
        target = self.today() if dt.hour >= SUMMARY_HOUR_UTC else utc_date(self.now - DAY_MS)
        if self.s["daily_sent"] >= target or target < utc_date(self.s["created"]):
            return
        self.enqueue(f"daily:{target}", self.fmt_summary(target))
        self.s["daily_sent"] = target

    # ---------------- run ----------------
    def run(self):
        self.load_state()
        self.load_cache()
        if self.s["run"]["started"] and not self.s["run"]["completed"]:
            log.warning("Previous run did not complete; continuing safely")
        self.s["run"] = dict(started=self.now, completed=0)
        for n in self.fatal_notes:
            self.alert("state", n, 3600000)
        self.flush()
        raw, reasons = self.update_data()
        self.save_state()
        c5 = self.cache.get("5m", [])
        if c5:
            self.monitor(c5)
        self.save_state()
        h = self.s["health"]
        if reasons:
            log.warning("Data issues: %s", "; ".join(reasons))
            if not h["bad_since"]:
                h["bad_since"] = self.now
            if self.now - h["bad_since"] > 2 * 3600000 and not is_market_closed_window(self.now):
                self.alert("data", "Market data unavailable/unreliable; new signals suppressed.\n" + "\n".join(reasons[:6]))
        else:
            h["bad_since"] = 0
            try:
                an = Analyzer(raw, self.now, self.spread)
                self.generate(an)
            except Exception as e:
                log.exception("generation failed")
                self.alert("generate", f"Signal generation failed: {e!r}")
        self.maybe_summary()
        self.save_state()
        self.flush()
        self.s["run"]["completed"] = self.now
        self.save_state()


def main():
    eng = Engine()
    try:
        eng.run()
    except Exception as e:
        log.exception("Fatal engine error")
        try:
            if eng.s is None:
                eng.load_state()
            eng.alert("fatal", f"Engine error: {e!r}", 3600000)
            eng.save_state()
            eng.flush()
        except Exception:
            log.exception("Failed to report fatal error")
    return 0


if __name__ == "__main__":
    sys.exit(main())
