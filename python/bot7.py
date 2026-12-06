#!/usr/bin/env python3
"""
bot7.py: bot6 with all-or-nothing entries and a shadow that closes only what the exchange would let it close.
  * the entry order is FOK (fill-or-kill) by default: it buys every share it asks for (at least the 5-share
    market minimum) or nothing. A FAK entry could take a scrap such as 1.19 shares, too small to close, and
    leave it riding to settlement. --entry-type fak restores the old behaviour. Closing orders stay FAK.
  * the shadow entry follows the same rule: under FOK it counts as filled only if the whole order fits
    at the limit; otherwise it is a miss, as the live order would be
  * the shadow close obeys the live rules: whole shares, at least the market minimum (5) and $1. When that
    order would cost more than the $1/share it locks in, the shadow lets the shares ride to settlement, as
    live does. Extra shares bought to reach the minimum count in full against the locked figure and pay
    out at settlement if they win
  * shadow closing limits are whole cents, as live sends them (a half-cent limit made 5 shares an invalid
    amount and bought a 6th share for nothing)
  * the summary shows how many shadow shares rode to settlement instead of being closed
  * the connection to Polymarket is pinged every 3 s (was 20 s): the SDK's HTTP client closes connections
    idle for 5 s, so most orders were opening a fresh connection first
  * live budget follows the wallet: every 30 s while nothing is open, the bot reads its real cash and frees
    the budget of trades whose windows have paid out (bot6 kept every finished trade booked for the whole
    run, so a $6 wallet allowed about one trade per run). A trade stays booked until its window ends + 2 min
    and the cash is really back; if winnings must be claimed by hand, the budget stays used (safe)
  * every live order logs where its time went: how old the Binance price was when the signal fired
    (needs a synced clock), the wait before the order started, signing, and the HTTP call to Polymarket;
    the LIVE summary line shows the medians
bot6: bot5 with every live order sized so Polymarket accepts it.
  Polymarket rejects a FAK buy whose dollar amount (price x shares) has more than 2 decimals, or
  that is under the market minimum (5 shares). bot5 sent fractional share counts (default sizing,
  $1 top-ups, partial fills), read the rejection as "too small", and gave up closing.
  * live orders are whole shares: whole shares x a cent price is always a valid amount
  * closing orders are at least the market minimum and $1; if such an order would cost more than
    the $1/share it locks in (a small partial fill), the leftover rides instead
  * a rejected amount counts as a real order failure, not a harmless "too small"
  * the budget after a partial fill covers the minimum-size closing order
  * startup refuses to trade when the wallet reports $0, the account is close-only, or the balance
    cannot be read; --live-check shows signer, funder, signature type, cash and SDK version
  * a POLY_FUNDER / POLY_SIGNATURE_TYPE mismatch (every order would be refused) stops it at startup
  * an unclear order is checked against the account for up to --reconcile-s (20 s), counting shares
    the account already held, and no new position opens until it is settled
  * a fill reply with impossible sizes is checked against the account instead of trusted
  * an order the exchange left resting ('live') is cancelled; an unclear order that the reply names is
    looked up on the exchange, so one that finished with nothing bought is a plain miss, not a halt
  * no entry whose closing order, if the trade works, would fall under the $1 minimum (5 shares above
    ~0.76): that close must buy extra shares and costs more than the edge; early closes count them too
  * startup stops when the allowance for the exchange contract the orders go to is 0 (every order would
    be refused); --live-check lists the allowance of each exchange contract
  * orders and account checks run on their own threads; a crashed order task halts the bot loudly
    and makes one emergency attempt to close what it bought
  * the trades file is written off the event loop (it froze the bot ~350 ms a minute in long runs)
  * the budget holds a trade's worst case until its closing order is done, then books what both legs
    really cost, so a run never commits more than the wallet had
  * the account check after an unclear order refreshes the exchange's cached balance first
  * order prices stay on whole cents even if a market switches to a 0.001 tick near 0 or 1
  * --entry-slip lets the entry order pay a few cents above the ask seen (only while the expected edge
    stays above --min-edge); the shadow order uses the same limit
  * a buy that fills below its limit spends the full amount and brings extra shares (seen live): that
    reply is accepted as it is, and a closing order covers only the shares the entry asked for; the
    extra shares ride to settlement
bot5:
  * live orders are SHARE-SIZED (OrderArgs + OrderType.FAK), NOT dollar-sized
  * dynamic per-side reconciliation lock fixes the L11 race so another trade's closing shares are
    never mistaken for a lost order's fill
  * tighter default feed-hiccup guards (--max-feed-gap-ms 150 --max-feed-late-ms 100)
  * startup wallet check caps --bankroll if Polymarket reports a smaller real USDC balance
  * loud crash tracebacks if any background task ever fails unexpectedly
"""
import argparse
import asyncio
import csv
import heapq
import json
import math
import os
import random
import statistics
import sys
import threading
import time
import urllib.request
from collections import deque
from pathlib import Path

GAMMA = "https://gamma-api.polymarket.com"
CLOB_HOST = "https://clob.polymarket.com"
CLOB_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
RTDS_WS = "wss://ws-live-data.polymarket.com"
BINANCE_FUT_WS = "wss://fstream.binance.com/ws/btcusdt@bookTicker"
GEOBLOCK = "https://polymarket.com/api/geoblock"
WINDOW = 300
INF = float("inf")
_SAVE_LOCK = threading.Lock()


def ncdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def http_json(url, timeout=10):
    req = urllib.request.Request(url, headers={"User-Agent": "polylag-bot/2.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def jl(v):
    return json.loads(v) if isinstance(v, str) else v


def hms(t_ms):
    return time.strftime("%H:%M:%S", time.localtime(t_ms / 1000)) + f".{int(t_ms % 1000):03d}"


# ------------------------------------------------------------------ order book (O(1) top-of-book)
class Book:
    """One outcome's book with cached best bid/ask so deep 1c updates stay O(1)."""

    def __init__(self):
        self.bids, self.asks = {}, {}
        self._bb, self._ba = None, None
        self.t, self.ask_moved = None, -INF

    def _finish(self, before, t):
        if self._ba != before:
            self.ask_moved = t
        self.t = t

    def set_full(self, bids, asks, t):
        before = self._ba
        self.bids = {px: sz for px, sz in bids.items() if sz > 0}
        self.asks = {px: sz for px, sz in asks.items() if sz > 0}
        self._bb = max(self.bids) if self.bids else None
        self._ba = min(self.asks) if self.asks else None
        self._finish(before, t)

    def apply(self, side, px, sz, t):
        before = self._ba
        if side == "BUY":
            if sz <= 0:
                self.bids.pop(px, None)
                if self._bb == px:
                    self._bb = max(self.bids) if self.bids else None
            else:
                self.bids[px] = sz
                if self._bb is None or px > self._bb:
                    self._bb = px
        else:
            if sz <= 0:
                self.asks.pop(px, None)
                if self._ba == px:
                    self._ba = min(self.asks) if self.asks else None
            else:
                self.asks[px] = sz
                if self._ba is None or px < self._ba:
                    self._ba = px
        self._finish(before, t)

    def set_top(self, bb, ba, bsz, asz, t):
        before = self._ba
        if bb == bb and bb > 0:
            bs = bsz if (bsz == bsz and bsz > 0) else 0.0
            self.bids, self._bb = ({bb: bs} if bs > 0 else {bb: 0.0}), bb
        else:
            self.bids, self._bb = {}, None
        if ba == ba and ba > 0:
            az = asz if (asz == asz and asz > 0) else 0.0
            self.asks, self._ba = ({ba: az} if az > 0 else {ba: 0.0}), ba
        else:
            self.asks, self._ba = {}, None
        self._finish(before, t)

    def best_bid(self):
        return self._bb

    def best_ask(self):
        return self._ba

    def spread(self):
        if self._bb is None or self._ba is None:
            return INF
        return self._ba - self._bb

    def mid(self, max_spread):
        if self._bb is None or self._ba is None or (self._ba - self._bb) > max_spread:
            return None
        return (self._ba + self._bb) / 2.0

    def take(self, limit_px, shares, already=0.0):
        """Shares fillable at or below limit_px and their average price, walking the asks.
        `already` = shares this bot has already taken from the current resting quote."""
        if self._ba is None or self._ba > limit_px + 1e-9 or shares <= 0:
            return 0.0, None
        got, cost = 0.0, 0.0
        for px in sorted(self.asks):
            if px > limit_px + 1e-9 or got >= shares:
                break
            there = max(self.asks[px] - already, 0.0)
            already = max(already - self.asks[px], 0.0)
            if there <= 0:
                continue
            q = min(there, shares - got)
            got += q
            cost += q * px
        return got, (cost / got if got > 0 else None)


class Window:
    def __init__(self, start, tokens, slug="", min_size=0.0, tick="0.01", fee_rate=0.07, neg_risk=False, ptb=None):
        self.start, self.end = start, start + WINDOW
        self.tokens, self.slug = tokens, slug          # {"Up": token_id, "Down": token_id}
        self.books = {"Up": Book(), "Down": Book()}
        self.min_size, self.tick, self.fee_rate, self.neg_risk = min_size, tick, fee_rate, neg_risk
        self.K = float(ptb) if ptb is not None else None
        self.A, self.lastD, self.lastT = 0.0, None, None
        self.hist = deque()                                # (t, fair_up, mid_up, mid_down)
        self.last_fire = {"Up": -INF, "Down": -INF}
        self.spent = {"Up": 0.0, "Down": 0.0}
        self.took = {"Up": (None, 0.0, -INF), "Down": (None, 0.0, -INF)}
        self.open_lots = {"Up": deque(), "Down": deque()}  # unhedged shadow trades with open shares
        self.live_lots = {"Up": deque(), "Down": deque()}  # live fills with shares still open
        self.live_pos = {"Up": 0.0, "Down": 0.0}           # shares the bot believes the account holds
        self.live_buying = {"Up": 0, "Down": 0}            # in-flight buy count per side (for clean reconcile)
        self.live_base = {"Up": 0.0, "Down": 0.0}          # shares the account held before the bot traded here
        self.feed_t = None                                 # when this window's book feed last said anything
        self.winner = None


# ------------------------------------------------------------------ the engine
class Bot:
    def __init__(self, p, executor=None, out_dir=None, quiet=False):
        self.p, self.exec, self.quiet = p, executor, quiet
        self.bin = None                     # (t_ms, mid)
        self.cl_spot = deque(maxlen=600)    # (t_ms, value)
        self.cl_twap = deque(maxlen=600)    # (value timestamp ms, value)
        self.sec = deque(maxlen=400)        # per-second (sec, binance mid, chainlink spot)
        self._cached_basis = None
        self._cached_sigma = None
        self._last_good_basis = None
        self.last_cl_ms = -INF
        self.lag_max = self.lag_sum = 0.0
        self.lag_n = 0
        self.windows = {}
        self.trades = []
        self.pending = []                   # heap (due_ms, seq, kind, trade)
        self.seq = 0
        self.halted = None
        self.order_times = deque()
        self.day_spend = 0.0
        self.last_summary = None
        self.last_rec = -INF
        self.last_basis = (None, -INF)
        self.bin_seen = None             # time of the last Binance message of any kind
        self.bin_base = None             # typical (arrival - Binance timestamp), to spot late data
        self.traffic_t = -INF            # when Binance traffic was last seen (for gap detection)
        self.feed_block_until = -INF     # no signals until this time after a feed stall
        self.out_path = None
        if out_dir:
            out_dir.mkdir(parents=True, exist_ok=True)
            self.out_path = out_dir / "trades.csv"

    # ---------- inputs
    def on_binance(self, t, bid, ask):
        if not (bid > 0 and ask > 0):
            return
        if t > self.traffic_t:                           # the live feed reports every message itself;
            self.note_binance(t)                         # for any other driver a price tick is the traffic
        self._integrate(t)
        self._sample(t - 1000)
        self.bin = (t, (bid + ask) / 2.0)
        self._sample(t)
        self._evaluate(t)

    def on_chainlink(self, t, ts, kind, value):
        self.last_cl_ms = t
        if kind == "spot":
            self.cl_spot.append((t, value))
        elif ts is not None:
            self.cl_twap.append((ts, value))

    def on_window(self, w):
        self.windows.setdefault(w.start, w)

    def on_outcome(self, start, winner):
        w = self.windows.get(start)
        if w and w.winner is None:
            w.winner = winner
            for tr in self.trades:
                if tr["window"] == start and tr.get("fill_sh"):
                    pay = 1.0 if winner == tr["side"] else 0.0
                    cost = tr["fill_px"] + self.fee(tr["fill_px"], w)
                    tr["hold_usd"] = tr["fill_sh"] * (pay - cost)
                    rest = max(0.0, tr["fill_sh"] - tr.get("hedge_sh", 0.0))
                    tr["settled_usd"] = (tr.get("lock_usd", 0.0) + rest * (pay - cost)
                                         + tr.get("hedge_extra_sh", 0.0) * (1.0 - pay))
                if tr["window"] == start and tr.get("live_sh"):
                    pay = 1.0 if winner == tr["side"] else 0.0
                    tr["live_settled_usd"] = (
                        tr["live_sh"] * pay
                        + tr.get("live_close_sh", 0.0) * (1.0 - pay)
                        - tr["live_usd"]
                        - tr.get("live_close_usd", 0.0)
                    )

    # ---------- state
    def fee(self, px, w):
        return w.fee_rate * px * (1.0 - px)

    def _sample(self, t):
        if self.bin is None:
            return
        s = int(t // 1000)
        if self.sec and self.sec[-1][0] >= s:
            return
        cl = self.cl_spot[-1][1] if self.cl_spot and t - self.cl_spot[-1][0] < 5000 else None
        if self.sec and s - self.sec[-1][0] <= 600:
            for ss in range(self.sec[-1][0] + 1, s):
                self.sec.append((ss, self.sec[-1][1], self.sec[-1][2]))
        self.sec.append((s, self.bin[1], cl))
        # Recompute basis & sigma once per second (O(1) reads on millisecond ticks -> ~25x faster)
        sec_list = list(self.sec)
        r = [c / b for _, b, c in sec_list[-60:] if c]
        if len(r) >= 10:
            val = statistics.median(r)
            self._cached_basis = val
            self.last_basis = (val, s * 1000.0)
        else:
            self._cached_basis = None
        if len(sec_list) >= 61:
            xs = [b for _, b, _ in sec_list[-301:]]
            rets = [math.log(xs[i] / xs[i - 1]) for i in range(1, len(xs))]
            self._cached_sigma = statistics.pstdev(rets) or None
        else:
            self._cached_sigma = None

    def basis(self, t=None):
        if self._cached_basis is not None:
            return self._cached_basis
        val, bt = self.last_basis
        if val is not None and (t is None or t - bt <= 900_000):
            return val
        return None

    def sigma(self):
        return self._cached_sigma

    def _integrate(self, t):
        for w in self.windows.values():
            if w.K is None or w.lastT is None or w.lastD is None:
                continue
            a, b = max(w.lastT, w.end * 1000 - 60000), min(t, w.end * 1000)
            if b > a:
                w.A += w.lastD * (b - a) / 1000.0
            w.lastT = max(w.lastT, t)

    def _set_K(self, w, now):
        s = w.start * 1000
        cand = [(ts, v) for ts, v in self.cl_twap if s - 3000 <= ts <= s]
        if cand:
            w.K = max(cand)[1]
        elif now > s + 5000:
            spot = [v for ts, v in self.cl_spot if s - 60000 <= ts <= s]
            if spot:
                w.K = sum(spot) / len(spot)
            elif now > s + 8000:
                bas = self.basis(now)
                b_win = [b * bas for sec_s, b, _ in self.sec if bas and (w.start - 60) <= sec_s <= w.start]
                if len(b_win) >= 15:
                    w.K = sum(b_win) / len(b_win)

    def fair_up(self, w, t, S):
        tau = (w.end * 1000 - t) / 1000.0
        sig = self.sigma()
        if tau <= 0 or sig is None:
            return None
        D = S - w.K
        if tau > 60:
            mean, var = D, max(tau - 40.0, 1e-9)
        else:
            mean, var = (w.A + D * tau) / 60.0, tau ** 3 / 10800.0
        sd = max(sig * S * math.sqrt(var), 1e-9)
        return ncdf(mean / sd)

    # ---------- decisions
    def _evaluate(self, t, trade=True):
        p = self.p
        bas = self.basis(t)
        if self.bin is None or bas is None:
            return
        S = self.bin[1] * bas
        for w in list(self.windows.values()):
            if not (w.start * 1000 <= t < w.end * 1000) or w.K is None:
                continue
            w.lastD, w.lastT = S - w.K, t
            f = self.fair_up(w, t, S)
            if f is None:
                continue
            mu, md = w.books["Up"].mid(p.max_spread), w.books["Down"].mid(p.max_spread)
            if not w.hist or t - w.hist[-1][0] >= 25:
                w.hist.append((t, f, mu, md))
            if not getattr(p, "replay", None) and not getattr(p, "no_feed_guard", False):
                if t < self.feed_block_until:                  # Binance feed just stalled or is running late:
                    continue                                   # a "jump" across the gap is not a real signal
                seen = max(w.feed_t or -INF, w.books["Up"].t or -INF, w.books["Down"].t or -INF)
                if t - seen > getattr(p, "max_book_age_ms", 500):
                    continue                                   # Polymarket book feed is silent: prices are stale
            if not trade:
                continue
            while len(w.hist) > 2 and w.hist[1][0] <= t - p.lookback_ms:
                w.hist.popleft()
            then = w.hist[0]
            if then[0] > t - p.lookback_ms + 1 or then[0] < t - p.lookback_ms - 200:
                continue
            # Recent 150 ms peak fair_up check: avoid firing if Binance already reversed off its spike
            recent_f = [h[1] for h in list(w.hist)[-6:]]
            tau = (w.end * 1000 - t) / 1000.0
            for side, fn, f0, m_now, m_then in (("Up", f, then[1], mu, then[2]),
                                               ("Down", 1.0 - f, 1.0 - then[1], md, then[3])):
                if m_then is None or t < w.start * 1000 + p.skip_start_s * 1000:
                    continue
                if recent_f:
                    peak_fn = max(recent_f) if side == "Up" else max(1.0 - x for x in recent_f)
                    if peak_fn - fn > 0.015:
                        continue                    # Binance already retraced >=1.5c before order even fires
                book = w.books[side]
                ask = book.best_ask()
                if ask is None or not (p.min_px <= ask <= p.max_px) or tau <= p.min_tau:
                    continue
                if book.spread() > p.max_spread:
                    continue                        # don't enter into a broken/one-sided book
                jump = fn - f0
                left = m_then + jump - ask - self.fee(ask, w)
                if jump < p.min_jump or left < p.min_edge:
                    continue
                if t - w.last_fire[side] < p.cooldown_s * 1000:
                    continue
                w.last_fire[side] = t
                self._fire(w, side, t, ask, book, fn, jump, left, tau)

    def _risk_block(self, w, side, usd, t):
        p = self.p
        if self.halted:
            return self.halted
        if Path(p.stop_file).exists():
            return f"stop file {p.stop_file} present"
        seen = self.bin_seen if self.bin_seen is not None else (self.bin[0] if self.bin else None)
        if seen is None or t - seen > self.p.stale_ms:
            return "stale Binance data"
        if self.exec and getattr(self.exec, "unresolved", 0) > 0:
            return "an earlier order's outcome is still being checked"
        while self.order_times and t - self.order_times[0] > 60000:
            self.order_times.popleft()
        if len(self.order_times) >= p.max_orders_per_min:
            return "order rate limit"
        if w.spent[side] + usd > p.max_window_usd + 1e-9:
            return "window limit"
        if self.day_spend + usd > p.max_day_usd + 1e-9:
            return "daily spend limit"
        return None

    def _fire(self, w, side, t, ask, book, fair, jump, left, tau):
        p = self.p
        avail = book.asks.get(ask, 0.0)
        raw_sh = p.cap / ask
        if p.max_shares and p.max_shares > 0:
            raw_sh = min(raw_sh, p.max_shares)
        shares = math.floor(raw_sh + 1e-9) if self.exec else math.floor(raw_sh * 100) / 100
        tr = {"t": t, "window": w.start, "side": side, "tau": round(tau, 1), "seen_ask": ask,
              "avail_usd": round(avail * ask, 2), "fair": round(fair, 4), "jump": round(jump, 4),
              "left": round(left, 4), "shares": shares, "status": "",
              "bin_late_ms": round(getattr(self, "bin_late", 0.0), 1)}
        if getattr(self, "bin_age", None) is not None:
            tr["bin_age_ms"] = round(self.bin_age, 1)
        self.trades.append(tr)
        if shares <= 0 or shares < w.min_size or avail * ask < p.min_avail_usd or (self.exec and shares * ask < 1.0):
            tr["status"] = f"skip: {avail * ask:.2f}$ at price"
            self._log(f"{hms(t)} SIGNAL {side:4s} ask {ask:.2f} only ${avail*ask:.2f} there -> skip (too small)")
            return
        # If the trade works, the opposite side gets cheaper; below $1 for these shares, the closing order
        # must buy extra shares to meet the $1 minimum, which costs more than the edge.
        if p.hedge_s > 0 and shares * (1.0 - ask - max(0.04, left)) < 1.0 - 1e-9:
            tr["status"] = "skip: winning close under $1"
            self._log(f"{hms(t)} SIGNAL {side:4s} ask {ask:.2f} -> skip ({shares:g} sh: closing a winner would be "
                      f"under the $1 minimum)")
            return
        lim = self._entry_limit(w, ask, left)
        tr["limit"] = lim
        usd = shares * lim
        # Share-sized FAK orders never buy more than `shares`: $1.14/sh covers worst-case close + both fees
        reserve = shares * (1.14 if self.exec else 1.02) if p.hedge_s > 0 else usd
        why = self._risk_block(w, side, reserve, t)
        if why:
            tr["status"] = f"blocked: {why}"
            self._log(f"{hms(t)} SIGNAL {side:4s} ask {ask:.2f} -> blocked ({why})")
            return
        self.order_times.append(t)
        w.spent[side] += reserve
        self.day_spend += reserve
        tr["reserve"] = reserve
        tr["status"] = "live order" if self.exec else "dry"
        self._log(f"{hms(t)} SIGNAL {side:4s} ask {ask:.2f} avail ${avail*ask:6.2f} | fair jump {100*jump:+.1f}c, "
                  f"expected edge {100*left:+.1f}c, {tau:.0f}s left -> {'BUY' if self.exec else 'would buy'} "
                  f"{shares:.2f} sh (${usd:.2f}" + (f", up to {lim:.2f})" if lim > ask + 1e-9 else ")"))
        if self.exec:
            self.exec.submit(self, w, side, tr, lim, usd)
        self._push(t + p.assumed_latency, "shadow", tr)
        self._push(t + p.assumed_latency + p.mtm_s * 1000, "mark", tr)

    def _entry_limit(self, w, ask, left):
        """Highest price the entry order may pay: up to --entry-slip above the ask seen, in whole ticks,
        while the expected edge at that price (fee included) stays at least --min-edge."""
        tick = max(float(w.tick or 0.01), 0.01)
        lim = ask
        for k in range(1, int(getattr(self.p, "entry_slip", 0.0) / tick + 1e-6) + 1):
            px = round(ask + k * tick, 6)
            if px > 0.99 or left + ask + self.fee(ask, w) - px - self.fee(px, w) < self.p.min_edge - 1e-9:
                break
            lim = px
        return lim

    def note_binance(self, now, event_ms=None):
        """Called for EVERY Binance message, price change or not. If the feed went silent, or this
        message is much later than usual, a price 'jump' seen now really happened a while ago and
        Polymarket has already reacted: block signals until the lookback window has passed."""
        gap = now - self.traffic_t if self.traffic_t > -INF else 0.0
        self.traffic_t = self.bin_seen = now
        late = 0.0
        if event_ms:
            d = now - float(event_ms)
            self.bin_age = d                             # true age only if this machine's clock is synced
            self.bin_base = d if self.bin_base is None else min(d, self.bin_base + 0.02)
            late = d - self.bin_base
        self.bin_late = late
        if gap > getattr(self.p, "max_feed_gap_ms", 500) or late > getattr(self.p, "max_feed_late_ms", 250):
            self.feed_block_until = now + self.p.lookback_ms + 300

    def live_busy(self):
        """True while a live order is in flight or a live position is still waiting to be closed."""
        if not self.exec:
            return False
        if getattr(self.exec, "inflight", 0) > 0:
            return True
        return any(LiveExecutor._open(tr) > 0.01 for w in self.windows.values()
                   for lots in w.live_lots.values() for tr in lots)

    def release(self, w, tr, got):
        """Replace a budget reservation with what the order really needs.
        Live: $1.14 per share to be closed (worst-case close, both fees) until the closing order is
        done, when rebook() books the real cost. A partial fill under the market minimum still needs a
        minimum-size closing order; extra shares from a cheaper fill are not closed. Dry run: the filled
        fraction."""
        res = tr.pop("reserve", 0.0)
        if res <= 0:
            return
        if self.exec and self.p.hedge_s > 0:
            w_min = w.min_size or 5.0
            used = max(min(got, tr.get("shares") or got), w_min) * 1.14 if got > 0 else 0.0
        else:
            used = res * min(1.0, got / tr["shares"]) if tr.get("shares") else 0.0
        tr["reserve_used"] = used
        w.spent[tr["side"]] = max(0.0, w.spent[tr["side"]] - res + used)
        self.day_spend = max(0.0, self.day_spend - res + used)

    def rebook(self, w, tr, used):
        """Book a live trade's budget at what it really cost, once nothing more will be spent on it.
        The money stays booked: it only comes back to the wallet when the window pays out."""
        old = tr.get("reserve_used", 0.0)
        tr["reserve_used"] = used
        w.spent[tr["side"]] = max(0.0, w.spent[tr["side"]] - old + used)
        self.day_spend = max(0.0, self.day_spend - old + used)

    # ---------- net-window inventory pairing + protected closing leg
    def _net_pair_on_fill(self, w, tr, t):
        """If we already hold unhedged opposite-side shares in this window, pair them off
        immediately ($1.00 payout per Up+Down pair) instead of paying spread + fee twice."""
        if self.p.hedge_s <= 0:
            return
        side = tr["side"]
        opp = "Down" if side == "Up" else "Up"
        need = tr["fill_sh"] - tr.get("hedge_sh", 0.0)
        c_new = tr["fill_px"] + self.fee(tr["fill_px"], w)
        paired_total = 0.0
        while need > 1e-6 and w.open_lots[opp]:
            other = w.open_lots[opp][0]
            other_open = other["fill_sh"] - other.get("hedge_sh", 0.0)
            if other_open <= 1e-6:
                w.open_lots[opp].popleft()
                continue
            q = round(min(need, other_open), 2)
            if q <= 0:
                break
            c_old = other["fill_px"] + self.fee(other["fill_px"], w)
            pair_pnl = q * (1.0 - c_old - c_new)
            # Split exact pair PnL 50/50 between the two paired legs so total lock_usd is exact
            other["hedge_sh"] = round(other.get("hedge_sh", 0.0) + q, 2)
            other["lock_usd"] = other.get("lock_usd", 0.0) + 0.5 * pair_pnl
            other["hedge_px"] = tr["fill_px"]
            tr["hedge_sh"] = round(tr.get("hedge_sh", 0.0) + q, 2)
            tr["lock_usd"] = tr.get("lock_usd", 0.0) + 0.5 * pair_pnl
            tr["hedge_px"] = other["fill_px"]
            need = round(tr["fill_sh"] - tr["hedge_sh"], 2)
            paired_total += q
            if other["fill_sh"] - other["hedge_sh"] <= 1e-6:
                w.open_lots[opp].popleft()
        if paired_total > 0 and not self.quiet:
            self._log(f"{hms(t)}   {side:4s} {hms(tr['t'])}: auto-netted {paired_total:.2f} sh against open {opp} "
                      f"(0 extra fees) -> locked ${tr.get('lock_usd', 0.0):+.2f} on this leg")
        if tr["fill_sh"] - tr.get("hedge_sh", 0.0) > 1e-6:
            w.open_lots[side].append(tr)

    def _opp_quote_sane(self, w, side):
        """Return (ok, opp_ask) — rejects blown-out/disconnected opposite books."""
        opp = "Down" if side == "Up" else "Up"
        ob = w.books[opp]
        ask = ob.best_ask()
        if ask is None:
            return False, None
        if ob.spread() > self.p.max_close_spread:
            return False, ask
        # Cross-book sanity: if our own side has a healthy bid `bb`, buying opposite shouldn't cost
        # vastly more than `1 - bb` (which happens when one WS leg lags or has an empty top level)
        own_bb = w.books[side].best_bid()
        if own_bb is not None and w.books[side].spread() <= self.p.max_spread:
            if ask > (1.0 - own_bb) + self.p.max_close_spread:
                return False, ask
        return True, ask

    def _close_size(self, w, want, limit):
        """(shares, uneconomic) for a closing order covering `want` shares at `limit`, sized as the live bot
        sizes it: whole shares, at least the market minimum and $1. Uneconomic when it would cost at least
        the $1/share it locks in; the live bot then lets the shares ride, and so does the shadow."""
        n = LiveExecutor._valid_shares(want, limit, w.min_size or 5.0)
        return n, n * (limit + self.fee(limit, w)) >= want - 1e-9

    def _ride(self, w, tr, t, limit):
        if tr.get("riding"):
            return
        tr["riding"] = True
        want = tr["fill_sh"] - tr.get("hedge_sh", 0.0)
        if not self.quiet:
            n, _ = self._close_size(w, want, limit)
            self._log(f"{hms(t)}   {tr['side']:4s} {hms(tr['t'])}: shadow can't close {want:.2f} sh (minimum order "
                      f"{n} sh @{limit:.2f} costs more than it locks) -> rides to settlement")

    def _early_check(self, w, tr, t):
        """If Polymarket already repriced early, lock the profit right away instead of waiting 5s."""
        want = tr["fill_sh"] - tr.get("hedge_sh", 0.0)
        if want <= 0.01 or tr.get("riding") or t >= tr.get("hedge_due", INF) - 200:
            return
        ok, ask = self._opp_quote_sane(w, tr["side"])
        if ok and ask is not None:
            cin = tr["fill_px"] + self.fee(tr["fill_px"], w)
            n, _ = self._close_size(w, want, min(round(ask + 0.01, 6), 0.99))
            est_per_sh = (want * (1.0 - cin) - n * (ask + self.fee(ask, w))) / want   # extra shares included
            target_lock = max(self.p.early_lock_min, tr["left"] * 0.85)
            if est_per_sh >= target_lock:
                tick = max(float(w.tick or 0.01), 0.01)   # whole cents, as the live early close sends
                tr["hedge_limit"] = min(LiveExecutor._tick_up(ask + tick, tick), round(1 - tick, 6))
                tr["early_closed"] = True
                self._push(t + self.p.assumed_latency, "hedge_fill", tr)
                return
        self._push(t + 500, "early", tr)

    def _hedge_decide(self, w, tr, t):
        want = tr["fill_sh"] - tr.get("hedge_sh", 0.0)
        if want <= 0.01:
            return
        ok, ask = self._opp_quote_sane(w, tr["side"])
        if not ok:
            if t < (w.end - 3) * 1000 and tr.setdefault("hedge_tries", 0) < self.p.hedge_tries:
                tr["hedge_tries"] += 1
                self._push(t + 250, "hedge", tr)
            # Never market-dump into a blown-out spread when retries run out; let remaining shares
            # settle cleanly rather than locking a guaranteed -15c to -22c/sh spread rip-off.
            return
        # Cap limit tightly around current best ask so we never walk 10c up thin multi-level asks
        tick = max(float(w.tick or 0.01), 0.01)       # whole cents, as the live close sends
        slip = max(LiveExecutor._tick_up(self.p.hedge_slip, tick), tick)
        limit = min(LiveExecutor._tick_up(ask + slip, tick), round(1 - tick, 6))
        if self._close_size(w, want, limit)[1]:
            self._ride(w, tr, t, limit)
            return
        tr["hedge_limit"] = limit
        self._push(t + self.p.assumed_latency, "hedge_fill", tr)

    def _hedge_fill(self, w, tr, t):
        opp = "Down" if tr["side"] == "Up" else "Up"
        want = tr["fill_sh"] - tr.get("hedge_sh", 0.0)
        if want <= 0.01:
            return
        n, uneconomic = self._close_size(w, want, tr["hedge_limit"])
        if uneconomic:
            self._ride(w, tr, t, tr["hedge_limit"])
            return
        ok, _ = self._opp_quote_sane(w, tr["side"])
        got, px = (w.books[opp].take(tr["hedge_limit"], n) if ok else (0.0, None))
        if got > 0:
            cin = tr["fill_px"] + self.fee(tr["fill_px"], w)
            q = min(got, want)
            tr["hedge_sh"] = round(tr.get("hedge_sh", 0.0) + q, 2)
            tr["hedge_extra_sh"] = round(tr.get("hedge_extra_sh", 0.0) + got - q, 2)
            # the whole closing order is paid for; extra shares pay out only at settlement (as in live)
            tr["lock_usd"] = tr.get("lock_usd", 0.0) + q * (1.0 - cin) - got * (px + self.fee(px, w))
            tr["hedge_px"] = px
        rem = tr["fill_sh"] - tr.get("hedge_sh", 0.0)
        if rem > 0.01 and t < (w.end - 3) * 1000 and tr.setdefault("hedge_tries", 0) < self.p.hedge_tries:
            tr["hedge_tries"] += 1
            self._push(t + 250, "hedge", tr)
        elif not self.quiet and tr.get("hedge_sh") and px is not None:
            tag = "early-closed" if tr.get("early_closed") else "closed"
            self._log(f"{hms(t)}   {tr['side']:4s} {hms(tr['t'])}: {tag} {tr['hedge_sh']:.2f} of {tr['fill_sh']:.2f} sh "
                      f"(@{px:.3f} {opp}) -> locked ${tr['lock_usd']:+.2f}")

    def _push(self, due, kind, tr):
        self.seq += 1
        heapq.heappush(self.pending, (due, self.seq, kind, tr))

    def tick(self, t):
        for w in self.windows.values():
            if w.K is None and t >= w.start * 1000 + 1500:
                self._set_K(w, t)
        if self.bin is not None and t - self.last_rec >= 50:
            self.last_rec = t
            self._integrate(t)
            self._sample(t)
            self._evaluate(t)
        while self.pending and self.pending[0][0] <= t:
            _, _, kind, tr = heapq.heappop(self.pending)
            w = self.windows.get(tr["window"])
            if w is None:
                continue
            book = w.books[tr["side"]]
            if kind == "shadow":
                # Falling-knife protection: if best ask dropped >= 2c during flight, market reversed
                ba_now = book.best_ask()
                if ba_now is not None and ba_now < tr["seen_ask"] - self.p.max_price_drop - 1e-9:
                    # On real CLOB an IOC limit at seen_ask WILL fill at the lower ba_now, so we still
                    # record the realistic fill, OR if we tighten live order price to seen_ask it fills;
                    # therefore we keep shadow fill 100% honest, and trigger faster defensive close!
                    pass
                tpx, tsh, tt = w.took[tr["side"]]
                same = tpx is not None and ba_now == tpx and book.ask_moved <= tt
                got, px = book.take(tr.get("limit", tr["seen_ask"]), tr["shares"], tsh if same else 0.0)
                if self.p.entry_type == "fok" and 0 < got < tr["shares"] - 1e-6:
                    tr["fok_short"] = round(got, 2)  # a fill-or-kill order would have been killed
                    got, px = 0.0, None
                tr["fill_sh"], tr["fill_px"] = round(got, 2), px
                if not self.exec:                 # dry run: the shadow fill decides how much budget was used
                    self.release(w, tr, got)
                if got > 0:
                    w.took[tr["side"]] = (ba_now, (tsh if same else 0.0) + got, t)
                    self._net_pair_on_fill(w, tr, t)
                    rem = tr["fill_sh"] - tr.get("hedge_sh", 0.0)
                    if rem > 0.01 and self.p.hedge_s > 0:
                        # If price dropped >=2c during our flight time, close faster (1.5s) instead of 5s
                        wait_s = min(self.p.hedge_s, 1.5) if px < tr["seen_ask"] - 0.015 else self.p.hedge_s
                        tr["hedge_due"] = t + wait_s * 1000
                        if self.p.early_lock_min > 0 and wait_s > 1.5:
                            self._push(t + 1200, "early", tr)
                        self._push(tr["hedge_due"], "hedge", tr)
            elif kind == "early":
                self._early_check(w, tr, t)
            elif kind == "hedge":
                self._hedge_decide(w, tr, t)
            elif kind == "hedge_fill":
                self._hedge_fill(w, tr, t)
            elif kind == "mark" and tr.get("fill_sh"):
                m = book.mid(self.p.max_spread)
                if m is None and tr.setdefault("mark_tries", 0) < 120 and t < w.end * 1000:
                    tr["mark_tries"] += 1
                    self._push(t + 250, "mark", tr)
                    continue
                if m is not None:
                    tr["mark_usd"] = tr["fill_sh"] * (m - tr["fill_px"] - self.fee(tr["fill_px"], w))
                    self._log(f"{hms(t)}   {tr['side']:4s} {hms(tr['t'])}: shadow filled {tr['fill_sh']:.2f} sh "
                              f"@{tr['fill_px']:.3f}, {self.p.mtm_s:.0f}s later mid {m:.3f} -> "
                              f"${tr['mark_usd']:+.2f}")
            elif kind == "mark":
                why = (f"only {tr['fok_short']:.2f} of {tr['shares']:g} sh there, FOK killed" if tr.get("fok_short")
                       else "price gone")
                self._log(f"{hms(t)}   {tr['side']:4s} {hms(tr['t'])}: shadow NOT filled ({why})")
        for s in [s for s, w in self.windows.items() if t > (w.end + 4000) * 1000]:
            del self.windows[s]
        self._loss_check()
        if self.last_summary is None:
            self.last_summary = t
        elif t - self.last_summary >= self.p.summary_s * 1000:
            self.last_summary = t
            self.summary(t)

    def _loss_check(self):
        if self.exec:
            vals = [tr.get("live_settled_usd", tr.get("live_lock_usd")) for tr in self.trades]
        else:
            vals = [tr.get("settled_usd", tr.get("lock_usd")) for tr in self.trades]
        pnl = sum(x for x in vals if x is not None)
        if self.exec:   # shares left riding to settlement can lose everything they cost
            pnl -= sum(tr["live_usd"] * LiveExecutor._open(tr) / tr["live_sh"] for tr in self.trades
                       if tr.get("live_riding") and tr.get("live_sh") and "live_settled_usd" not in tr)
        if not self.halted and pnl < -self.p.max_day_loss:
            self.halted = f"daily loss limit (${pnl:.2f})"
            self._log(f"*** HALTED: {self.halted}. No new orders. ***")

    def stats(self):
        sig = [tr for tr in self.trades]
        placed = [tr for tr in sig if tr["status"] in ("dry", "live order")]
        filled = [tr for tr in placed if tr.get("fill_sh")]
        marked = [tr["mark_usd"] for tr in filled if "mark_usd" in tr]
        settled = [tr["settled_usd"] for tr in filled if "settled_usd" in tr]
        live = [tr for tr in placed if tr.get("live_sh")]
        sh = sum(tr["fill_sh"] for tr in filled if "mark_usd" in tr)
        hsh = sum(tr.get("hedge_sh", 0.0) for tr in filled)
        lock = sum(tr.get("lock_usd", 0.0) for tr in filled)
        return dict(
            signals=len(sig), placed=len(placed), filled=len(filled),
            c_per_share=100 * sum(marked) / sh if sh else float("nan"),
            lock=lock, lock_c=100 * lock / hsh if hsh else float("nan"),
            closed_pct=100 * hsh / sum(tr["fill_sh"] for tr in filled) if filled else 0.0,
            rode_sh=sum(tr["fill_sh"] - tr.get("hedge_sh", 0.0) for tr in filled if tr.get("riding")),
            hold=sum(tr.get("hold_usd", 0.0) for tr in filled),
            fill_pct=100 * len(filled) / len(placed) if placed else 0.0,
            usd_in=sum(tr["fill_sh"] * tr["fill_px"] for tr in filled),
            marked=sum(marked), settled=sum(settled), n_settled=len(settled),
            live_fills=len(live), live_settled=sum(tr.get("live_settled_usd", 0) for tr in live),
            live_orders=sum(1 for tr in placed if "live_kind" in tr),
            live_fails=sum(1 for tr in placed if tr.get("live_kind") in ("fail", "unreadable")),
            live_usd=sum(tr.get("live_usd", 0.0) + tr.get("live_close_usd", 0.0) for tr in live),
            live_lock=sum(tr.get("live_lock_usd", 0.0) for tr in live),
            live_hedged=sum(tr.get("live_hedged", 0.0) for tr in live),
            live_sh=sum(tr.get("live_sh", 0.0) for tr in live),
            live_ms=statistics.median([tr["live_ms"] for tr in placed if "live_ms" in tr]) if any("live_ms" in tr for tr in placed) else float("nan"),
            **{k: (statistics.median([tr[k] for tr in placed if k in tr]) if any(k in tr for tr in placed)
                   else float("nan")) for k in ("bin_age_ms", "wait_ms", "sign_ms", "http_ms")},
            skipped=sum(1 for tr in sig if tr["status"].startswith("skip")),
            blocked=sum(1 for tr in sig if tr["status"].startswith("blocked")),
        )

    def summary(self, t, final=False):
        s = self.stats()
        line = (f"{hms(t)} == {s['signals']} signals, {s['placed']} orders "
                f"({s['skipped']} too small, {s['blocked']} blocked), shadow fills {s['filled']} "
                f"({s['fill_pct']:.0f}%), ${s['usd_in']:.2f} bought | value +{self.p.mtm_s:.0f}s ${s['marked']:+.2f} "
                f"({s['c_per_share']:+.2f}c/sh)")
        if self.p.hedge_s > 0:
            line += (f" | CLOSED {s['closed_pct']:.0f}% of shares ({s['rode_sh']:.2f} sh too few to close, riding), "
                     f"locked ${s['lock']:+.2f} ({s['lock_c']:+.2f}c/sh)"
                     f" | final result ${s['settled']:+.2f} on {s['n_settled']} settled fills"
                     f" (holding instead: ${s['hold']:+.2f})")
        else:
            line += f" | settled ${s['settled']:+.2f} on {s['n_settled']} fills"
        if self.exec:
            lo = s["live_orders"]
            line += (f"\n      LIVE: {s['live_fills']} of {lo} orders filled ({100*s['live_fills']/lo if lo else 0:.0f}% vs "
                     f"shadow {s['fill_pct']:.0f}%), {s['live_fails']} failed, median reply {s['live_ms']:.0f} ms, "
                     f"${s['live_usd']:.2f} spent | median ms: Binance age {s['bin_age_ms']:.0f}, to thread "
                     f"{s['wait_ms']:.0f}, sign {s['sign_ms']:.0f}, Polymarket {s['http_ms']:.0f} | closed {100*s['live_hedged']/s['live_sh'] if s['live_sh'] else 0:.0f}% of shares, "
                     f"LOCKED ${s['live_lock']:+.2f} ({100*s['live_lock']/s['live_hedged'] if s['live_hedged'] else 0:+.2f}c/sh) "
                     f"| settled ${s['live_settled']:+.2f} | budget used ${self.day_spend:.2f} of ${self.p.max_day_usd:.0f}")
        if getattr(self, "lag_n", 0):
            avg = self.lag_sum / self.lag_n
            line += (f" | loop lag avg {avg:.0f} ms, max {self.lag_max:.0f} ms"
                     + ("  <-- TOO SLOW, results unreliable" if avg > 20 else ""))
            self.lag_max = self.lag_sum = 0.0
            self.lag_n = 0
        if not self.p.replay:
            seen = self.bin_seen if self.bin_seen is not None else (self.bin[0] if self.bin else None)
            bin_age = (t - seen) / 1000.0 if seen is not None else INF
            cl_age = (t - self.last_cl_ms) / 1000.0 if self.last_cl_ms > 0 else INF
            if bin_age > 5.0 or cl_age > 10.0:
                line += f" | WARN stale feed (bin={bin_age:.0f}s, cl={cl_age:.0f}s)"
        print(("\nFINAL " if final else "") + line, flush=True)
        self.save()

    def save(self):
        if not getattr(self, "out_path", None) or not self.trades:
            return
        rows, path = [dict(tr) for tr in self.trades], self.out_path

        def write():
            keys = sorted({k for tr in rows for k in tr})
            tmp = path.with_suffix(".tmp")
            with _SAVE_LOCK:                       # two writers on one temp file would break os.replace
                with open(tmp, "w", newline="") as f:
                    wr = csv.DictWriter(f, fieldnames=keys)
                    wr.writeheader()
                    wr.writerows(rows)
                os.replace(tmp, path)
        try:
            asyncio.get_running_loop().run_in_executor(None, write)
        except RuntimeError:                       # no event loop: replay, or the final summary
            write()

    def _log(self, msg):
        if not self.quiet:
            print(msg, flush=True)


# ------------------------------------------------------------------ live orders
class LiveExecutor:
    """Immediate-or-cancel buys via Polymarket SDK with warm keep-alive + pre-cached options."""

    def __init__(self, p):
        try:
            from py_clob_client_v2 import (ClobClient, MarketOrderArgs, OrderArgs, OrderPayload, OrderType,
                                           PartialCreateOrderOptions, Side)
        except ImportError:
            sys.exit("Live mode needs Polymarket's V2 SDK: pip install py_clob_client_v2 "
                     "(the exchange has rejected V1 orders since April 2026)")
        from concurrent.futures import ThreadPoolExecutor
        self.MOA, self.OA, self.OT, self.PCO, self.Side = MarketOrderArgs, OrderArgs, OrderType, PartialCreateOrderOptions, Side
        self.OPL = OrderPayload
        self.pool = ThreadPoolExecutor(max_workers=6, thread_name_prefix="orders")
        self.tasks = set()
        key = os.environ.get("POLY_PRIVATE_KEY", "").strip()
        if not key:
            sys.exit("Set POLY_PRIVATE_KEY (and POLY_FUNDER / POLY_SIGNATURE_TYPE for a normal account).")
        funder = os.environ.get("POLY_FUNDER", "").strip()
        sig = os.environ.get("POLY_SIGNATURE_TYPE", "").strip()
        if sig not in ("", "0", "1", "2", "3"):
            sys.exit("POLY_SIGNATURE_TYPE must be 0 (plain wallet), 1 (email login), 2 (browser-wallet login) "
                     "or 3 (deposit wallet)")
        kw = dict(host=CLOB_HOST, chain_id=137, key=key)
        if funder:
            kw["funder"] = funder
        if sig:
            kw["signature_type"] = int(sig)
        try:
            c = ClobClient(**kw)
        except Exception as e:  # noqa: BLE001
            sys.exit(f"Could not set up the Polymarket client (check POLY_PRIVATE_KEY / POLY_FUNDER): {e!r}"[:300])
        signer = c.get_address()
        # The exchange checks that the signature type matches the wallet that holds the money; a mismatch
        # gets every order refused, so catch it here instead of on the first trade.
        if funder and funder.lower() != signer.lower() and int(sig or 0) == 0:
            sys.exit(f"POLY_FUNDER {funder} is not the signer {signer}, so POLY_SIGNATURE_TYPE must be "
                     "1 (email login), 2 (browser-wallet login) or 3 (deposit wallet)")
        if int(sig or 0) != 0 and (not funder or funder.lower() == signer.lower()):
            sys.exit(f"POLY_SIGNATURE_TYPE {sig} needs POLY_FUNDER set to the Polymarket wallet that holds the "
                     f"money (shown on polymarket.com), not the signer {signer}")
        try:
            derive = getattr(c, "create_or_derive_api_key", None) or getattr(c, "create_or_derive_api_creds")
            creds = derive()
        except Exception as e:  # noqa: BLE001
            sys.exit(f"Polymarket login failed (no orders were placed): {e!r}"[:300])
        self.client = ClobClient(**kw, creds=creds)
        print("Live client ready.")

    async def keep_warm(self):
        """Ping CLOB every 3 s so the connection never goes cold. The SDK's HTTP client (httpx) drops a
        connection idle for 5 s, so the old 20 s ping let most orders pay for a fresh TLS handshake."""
        fn = getattr(self.client, "get_server_time", None) or getattr(self.client, "get_ok", None)
        if not fn:
            await asyncio.Event().wait()             # returning would end the whole bot (run_live stops on any task)
        while True:
            try:
                await self._io(fn)
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(3)

    async def _io(self, fn, *args):
        """Run a blocking exchange call on the executor's own threads, so it never queues behind slow web requests."""
        return await asyncio.get_running_loop().run_in_executor(getattr(self, "pool", None), fn, *args)

    def submit(self, bot, w, side, tr, px, usd):
        task = asyncio.get_running_loop().create_task(self._buy(bot, w, side, tr, px, usd))
        if not hasattr(self, "tasks"):
            self.tasks = set()
        self.tasks.add(task)                         # the loop only holds weak references to tasks
        task.add_done_callback(lambda t: self._task_done(bot, t))

    def _task_done(self, bot, task):
        self.tasks.discard(task)
        if task.cancelled() or task.exception() is None:
            return
        import traceback
        err = task.exception()
        print("\n*** UNEXPECTED ERROR in a live order task ***", flush=True)
        traceback.print_exception(type(err), err, err.__traceback__)
        if not bot.halted:
            bot.halted = "a live order task crashed; check your positions on Polymarket before restarting"
            bot._log(f"*** HALTED: {bot.halted} ***")

    # ---- reading an order response -------------------------------------------------------
    # 'fill'     shares were bought
    # 'miss'     nothing was left at the price: the NORMAL result of a missed snipe
    # 'small'    under the exchange's minimum order size
    # 'unknown'  the order may or may not have gone through (network error, server error, or a
    #            'delayed' / 'live' status). Never assumed to be a miss: the account is checked.
    # 'fatal'    no point continuing (no money, blocked, bad login): halt at once
    # 'fail'     any other rejection; several in a row halt the bot
    # 'unreadable'  reported as matched but with no size we can read: halt at once
    MISS_HINTS = ("no orders found to match", "no match", "not enough liquidity", "fully filled",
                  "unmatched", "killed", "not filled", "no liquidity")
    # "invalid amounts ... max accuracy of 2 decimals" is a sizing bug, not a small order: it must count as a failure
    SMALL_HINTS = ("min size", "minimum order", "lower than the minimum", "too small")
    FATAL_HINTS = ("not enough balance", "allowance", "geoblock", "restricted", "status_code=403",
                   "status_code=401", "unauthorized", "invalid signature", "invalid api key",
                   "closed only", "closed_only", "close only", "close-only", "banned",
                   "address of the api key", "maker address not allowed", "deposit wallet flow")
    UNKNOWN_HINTS = ("request exception", "status_code=none", "timeout", "timed out", "connection",
                     "status_code=5", "bad gateway", "service unavailable", "internal server error")

    @classmethod
    def _classify(cls, resp, limit_px=None):
        text = (resp if isinstance(resp, str) else json.dumps(resp)).lower()
        if isinstance(resp, dict) and not resp.get("error") and resp.get("success") is not False:
            status = str(resp.get("status", "")).lower()
            try:   # buy: makingAmount = dollars paid (before the fee), takingAmount = shares received
                got, spent = float(resp.get("takingAmount") or 0), float(resp.get("makingAmount") or 0)
            except (TypeError, ValueError):
                return 0.0, 0.0, "unreadable"
            if got > 0:
                if spent <= 0 and limit_px:      # size reported without cost: assume the worst price allowed
                    spent = got * limit_px
                return got, spent, "fill"
            if status in ("delayed", "live"):
                return 0.0, 0.0, "unknown"
            if status in ("matched", "filled"):
                return 0.0, 0.0, "unreadable"
            return 0.0, 0.0, "miss"
        for hints, kind in ((cls.MISS_HINTS, "miss"), (cls.SMALL_HINTS, "small"),
                            (cls.FATAL_HINTS, "fatal"), (cls.UNKNOWN_HINTS, "unknown")):
            if any(h in text for h in hints):
                return 0.0, 0.0, kind
        return 0.0, 0.0, "fail"

    def _health(self, bot, kind, resp):
        if kind in ("fill", "miss", "small"):
            if kind == "fill":
                self.bad = 0
            return
        shown = resp if isinstance(resp, str) else json.dumps(resp)
        if kind == "unknown":                    # handled by checking the account, not by counting
            bot._log(f"{hms(time.time()*1000)}   LIVE order outcome UNKNOWN: {shown[:220]}")
            return
        self.bad = getattr(self, "bad", 0) + 1
        bot._log(f"{hms(time.time()*1000)}   LIVE order problem #{self.bad} ({kind}): {shown[:220]}")
        limit = getattr(bot.p, "max_order_failures", 8)
        if (kind in ("unreadable", "fatal") or self.bad >= limit) and not bot.halted:
            bot.halted = {"unreadable": "order filled but the size could not be read",
                          "fatal": "the exchange refused the order (balance, login, wallet type or location)"}.get(
                              kind, f"{self.bad} order failures in a row") + "; check the account before restarting"
            bot._log(f"*** HALTED: {bot.halted} ***")

    def _post_timed(self, w, token, px, usd, fok=False):
        """_post, plus the ms it took on the order thread (signing + the exchange round trip), plus the
        breakdown, and how long the job waited for a free order thread."""
        t = time.perf_counter()
        tm = {"thread_start": time.time() * 1000}
        try:
            resp = self._post(w, token, px, usd, fok, tm)
        except Exception as e:  # noqa: BLE001
            resp = {"error": repr(e)[:300]}
        return resp, (time.perf_counter() - t) * 1000, tm

    async def _order(self, bot, w, token, px, usd, side_name=None, tr=None, fok=False):
        if side_name in w.live_buying:
            w.live_buying[side_name] += 1
        try:
            t_call = time.time() * 1000
            resp, post_ms, tm = await self._io(self._post_timed, w, token, px, usd, fok)
            if tr is not None:
                tr["post_ms"] = round(post_ms, 1)
                tr["wait_ms"] = round(tm["thread_start"] - (tr["t"] if "t" in tr else t_call), 1)
                for k in ("sign_ms", "http_ms"):
                    if k in tm:
                        tr[k] = round(tm[k], 1)
        except Exception as e:  # noqa: BLE001
            resp = {"error": repr(e)[:300]}
        finally:
            if side_name in w.live_buying:
                w.live_buying[side_name] = max(0, w.live_buying[side_name] - 1)
        got, spent, kind = self._classify(resp, px)
        if kind == "fill" and not self._plausible(w, got, spent, px, usd):
            bot._log(f"{hms(time.time()*1000)}   LIVE fill reply looks wrong ({got:g} sh for ${spent:g}): checking the account")
            got, spent, kind = 0.0, 0.0, "unknown"
        if kind == "unknown" and isinstance(resp, dict) and str(resp.get("status", "")).lower() == "live":
            await self._cancel(bot, self._oid(resp))     # a FAK order must never stay on the book
        self._health(bot, kind, resp)
        return got, spent, kind, resp

    @staticmethod
    def _oid(resp):
        return (resp.get("orderID") or resp.get("orderId") or None) if isinstance(resp, dict) else None

    @classmethod
    def _sized(cls, w, px, usd):
        """(limit price, whole shares) a share-sized order for px / usd goes out with."""
        tick = float(w.tick or 0.01)
        lim = max(round(math.floor(px / tick + 1e-6) * tick, 6), tick)
        return lim, cls._valid_shares(usd / lim, lim)

    def _plausible(self, w, got, spent, px, usd):
        """False if a reported fill is impossible for the order sent (wrong units, wrong field). A buy that
        fills below its limit brings extra shares for the same money, so it is the money that is capped."""
        if spent > got * (px + 0.02) + 0.01 or spent < got * 0.005:
            return False                             # paid above the limit (+ any fee) or almost nothing
        if spent > self._offered(w, px, usd) + 0.01:
            return False                             # an order cannot spend more than it offered
        return True

    def _offered(self, w, px, usd):
        """The money a buy order offers, which it spends in full when it fills completely: Polymarket turns
        a price below the limit into extra shares, not change."""
        if not usd:
            return INF
        if getattr(self, "OA", None) is None:
            return math.ceil(usd * 100 - 1e-9) / 100
        lim, n = self._sized(w, px, usd)
        return n * lim

    async def _order_outcome(self, w, order_id, px, usd):
        """What the exchange's record of one order says: ('fill', shares) or ('miss', 0.0) once the order is
        finished, None while it is pending or if the record is missing or in units we do not understand."""
        c = getattr(self, "client", None)
        if not order_id or c is None or not hasattr(c, "get_order"):
            return None
        try:
            o = await self._io(c.get_order, order_id)
            matched, orig = float(o.get("size_matched") or 0), float(o.get("original_size") or 0)
        except Exception:  # noqa: BLE001
            return None
        sent = self._sized(w, px, usd)[1] if usd and getattr(self, "OA", None) is not None else None
        if matched < 0 or (orig and matched > orig + 1e-6) or (sent and max(matched, orig) > sent + 0.01):
            return None
        status = str(o.get("status", "")).lower()
        done_matched = "matched" in status and "unmatched" not in status
        if not (done_matched or any(s in status for s in ("cancel", "unmatched", "killed", "expired", "invalid"))):
            return None                              # live / delayed: not finished yet
        if matched > 0.01:
            return "fill", matched
        return None if done_matched else ("miss", 0.0)

    async def _cancel(self, bot, order_id):
        c = getattr(self, "client", None)
        if not order_id or c is None or not hasattr(c, "cancel_order"):
            return
        try:
            r = await self._io(c.cancel_order, self.OPL(orderID=order_id))
            bot._log(f"{hms(time.time()*1000)}   LIVE cancelled resting order {order_id[:12]}: {json.dumps(r)[:120]}")
        except Exception as e:  # noqa: BLE001
            bot._log(f"{hms(time.time()*1000)}   LIVE could not cancel resting order {order_id[:12]}: {e!r}"[:200])

    async def _held(self, w, side):
        """Shares of one outcome really in the account, or None if that cannot be read."""
        c = getattr(self, "client", None)
        if c is None or not hasattr(c, "get_balance_allowance"):
            return None

        def q():
            try:
                from py_clob_client_v2 import AssetType, BalanceAllowanceParams
            except ImportError:
                from py_clob_client.clob_types import AssetType, BalanceAllowanceParams
            prm = BalanceAllowanceParams(asset_type=AssetType.CONDITIONAL, token_id=w.tokens[side])
            try:
                c.update_balance_allowance(prm)      # the exchange caches balances; shares from a lost reply may not show otherwise
            except Exception:  # noqa: BLE001
                pass
            r = c.get_balance_allowance(prm)
            return float(r.get("balance")) / 1e6
        try:
            return await self._io(q)
        except Exception:  # noqa: BLE001
            return None

    async def _reconcile(self, bot, w, side, px, usd=None, order_id=None):
        """An order's outcome is unclear. For up to --reconcile-s, read the exchange's record of the order
        (when the reply named it) and watch the account: the exchange can take a while to show a fill.
        Shares the account held before (w.live_base) and shares the bot already knows about (w.live_pos)
        are not counted, and the account check waits while another task is buying the same side, so
        another order's shares are NEVER mistaken for this one's. No new position opens until this is
        settled. Returns (shares, dollars, kind): 'fill', 'miss' (the record shows the order finished
        with nothing bought) or 'unknown' (nothing settled it in time: the bot halts)."""
        self.unresolved = getattr(self, "unresolved", 0) + 1
        offered = self._offered(w, px, usd)
        try:
            t_end = time.time() + getattr(bot.p, "reconcile_s", 20.0)
            while time.time() < t_end:
                seen = await self._order_outcome(w, order_id, px, usd)
                if seen:
                    bot._log(f"{hms(time.time()*1000)}   LIVE order record: "
                             + (f"{seen[1]:.2f} {side} sh bought" if seen[0] == "fill" else "finished, nothing bought")
                             + f" -> treating as a {seen[0]}")
                    return seen[1], min(seen[1] * px, offered), seen[0]
                if w.live_buying.get(side, 0) > 0:
                    await asyncio.sleep(0.25)
                    continue
                known = w.live_pos[side]
                held = await self._held(w, side)
                if held is None or w.live_buying.get(side, 0) > 0 or abs(w.live_pos[side] - known) > 1e-6:
                    await asyncio.sleep(0.5)             # unreadable, or another same-side fill landed meanwhile
                    continue
                got = held - getattr(w, "live_base", {}).get(side, 0.0) - known
                if got > 0.01:
                    bot._log(f"{hms(time.time()*1000)}   LIVE account check: found {got:.2f} new {side} sh -> treating as a fill")
                    return got, min(got * px, offered), "fill"
                await asyncio.sleep(0.5)
        finally:
            self.unresolved -= 1
        if not bot.halted:
            bot.halted = ("an order's outcome is unknown and the account could not confirm it; "
                          "check your positions on Polymarket before restarting")
            bot._log(f"*** HALTED: {bot.halted} ***")
        return 0.0, 0.0, "unknown"

    # ---- live inventory -------------------------------------------------------------------
    @staticmethod
    def _open(tr):
        """Shares of a live fill that are neither paired off nor covered by a closing order in flight."""
        return tr.get("live_sh", 0.0) - tr.get("live_hedged", 0.0) - tr.get("live_closing", 0.0)

    @staticmethod
    def _to_cover(tr):
        """Open shares a closing order should cover: no more than the order asked for. Extra shares from a
        fill below the limit cost nothing beyond the order's money; covering them too could cost more
        than the wallet holds, so they ride to settlement."""
        asked = tr.get("shares") or INF
        return min(LiveExecutor._open(tr), asked - tr.get("live_hedged", 0.0) - tr.get("live_closing", 0.0))

    def _net_live(self, bot, w, side, tr):
        """Pair this fill with open shares on the other side: Up + Down pays $1, no extra order.
        Costs include the taker fee, so the locked figure is what the wallet really keeps."""
        opp = "Down" if side == "Up" else "Up"
        c_new = tr["live_usd"] / tr["live_sh"]
        paired = 0.0
        for o in list(w.live_lots[opp]):
            if self._open(tr) <= 0.01:
                break
            q = min(self._open(tr), self._open(o))
            if q <= 0.01:
                continue
            pnl = q * (1.0 - o["live_usd"] / o["live_sh"] - c_new)
            for x in (o, tr):
                x["live_hedged"] = x.get("live_hedged", 0.0) + q
                x["live_lock_usd"] = x.get("live_lock_usd", 0.0) + 0.5 * pnl
            paired += q
        if paired > 0:
            bot._log(f"{hms(time.time()*1000)}   LIVE auto-netted {paired:.2f} sh against open {opp} "
                     f"-> locked ${tr.get('live_lock_usd', 0.0):+.2f} on this leg")

    @staticmethod
    async def _finish(coro):
        """Run to completion even if this task is cancelled meanwhile (Ctrl+C, crash, shutdown).
        Returns (result, was_cancelled). An order already on its way must never be abandoned."""
        task = asyncio.ensure_future(coro)
        try:
            return await asyncio.shield(task), False
        except asyncio.CancelledError:
            return await task, True

    async def _refresh_books(self, w):
        """Fetch both order books directly, for when the live feed is silent or prices keep missing."""
        def one(tok):
            d = http_json(f"{CLOB_HOST}/book?token_id={tok}", timeout=3)
            return ({float(x["price"]): float(x["size"]) for x in d.get("bids", [])},
                    {float(x["price"]): float(x["size"]) for x in d.get("asks", [])})
        for side, tok in w.tokens.items():
            try:
                bids, asks = await self._io(one, tok)
                w.books[side].set_full(bids, asks, time.time() * 1000)
            except Exception:  # noqa: BLE001
                pass

    @staticmethod
    def _tick_up(px, tick):
        return round(math.ceil(px / tick - 1e-9) * tick, 6)

    @staticmethod
    def _valid_shares(want, px, min_sh=0.0):
        """Fewest whole shares >= want that Polymarket accepts for a FAK buy at px: at least min_sh,
        at least $1, and a dollar amount with no fraction of a cent."""
        n = max(math.ceil(want - 1e-6), math.ceil(min_sh - 1e-9), math.ceil(1.0 / px - 1e-9))
        while abs(n * px * 100 - round(n * px * 100)) > 1e-6:
            n += 1
        return n

    async def _buy(self, bot, w, side, tr, px, usd):
        self.inflight = getattr(self, "inflight", 0) + 1
        try:
            await self._trade(bot, w, side, tr, px, usd)
        except Exception:
            if not bot.halted:
                bot.halted = "a live order task crashed; check your positions on Polymarket before restarting"
                bot._log(f"*** HALTED: {bot.halted} ***")
            if tr.get("live_sh", 0.0) > 0 and self._open(tr) > 0.01 and not tr.get("live_riding"):
                bot._log(f"{hms(time.time()*1000)}   LIVE crash with {self._open(tr):.2f} {side} sh open: one emergency close")
                tick = float(w.tick or 0.01)
                try:
                    await asyncio.wait_for(self._close(bot, w, side, tr, tr["live_usd"] / tr["live_sh"],
                                                       max(self._tick_up(bot.p.hedge_slip, tick), tick),
                                                       emergency=True), 20)
                except Exception:  # noqa: BLE001
                    pass
            raise
        finally:
            self.inflight -= 1

    async def _trade(self, bot, w, side, tr, px, usd):
        p = bot.p
        t0 = time.time() * 1000
        (got, spent, kind, resp), stopping = await self._finish(self._order(bot, w, w.tokens[side], px, usd, side_name=side,
                                                                            tr=tr, fok=p.entry_type == "fok"))
        tr["live_ms"] = round(time.time() * 1000 - t0, 1)
        tr["live_kind"] = kind
        tr["live_resp"] = (resp if isinstance(resp, str) else json.dumps(resp))[:500]
        if kind == "unknown":
            got, spent, kind = await self._reconcile(bot, w, side, px, usd, self._oid(resp))
            tr["live_kind"] = kind
            if kind == "unknown":                    # still unknown: keep the budget reserved, bot is halted
                tr["live_sh"], tr["live_usd"] = 0.0, 0.0
                return
        fee = got * bot.fee(spent / got, w) if got > 0 else 0.0
        tr["live_sh"], tr["live_usd"], tr["live_fee"] = got, spent + fee, fee     # all-in cost, fee included
        w.live_pos[side] += got
        bot.release(w, tr, got)                      # re-book the budget to the shares really bought
        sent = f" (exchange round trip {tr['post_ms']:.0f})" if "post_ms" in tr else ""
        if "http_ms" in tr:
            age = f"Binance price {tr['bin_age_ms']:.0f} ms old, " if "bin_age_ms" in tr else ""
            sent += (f" [{age}signal->order thread {tr['wait_ms']:.0f}, sign {tr['sign_ms']:.0f}, "
                     f"Polymarket reply {tr['http_ms']:.0f} ms]")
        bot._log(f"{hms(time.time()*1000)}   LIVE {side} order: {tr['live_ms']:.0f} ms{sent}, {tr['live_kind']}, got {got:.2f} sh "
                 f"for ${spent + fee:.2f} incl. fee | {tr['live_resp'][:140]}")
        if got <= 0 or p.hedge_s <= 0:
            if stopping:
                raise asyncio.CancelledError
            return
        self._net_live(bot, w, side, tr)
        if self._to_cover(tr) <= 0.01:
            if self._open(tr) > 0.01:
                tr["live_riding"] = True
            bot.rebook(w, tr, tr["live_usd"])
            if stopping:
                raise asyncio.CancelledError
            return
        w.live_lots[side].append(tr)
        cin = tr["live_usd"] / got                   # what one share really cost, fee included
        tick = float(w.tick or 0.01)
        # Close at --hedge-s, or sooner: at 1.5 s if the fill came in well below the price we saw (the
        # market turned while the order was in flight), and from 1.2 s on once the profit target locks.
        wait_s = min(p.hedge_s, 1.5) if spent / got < tr.get("seen_ask", px) - 0.015 else p.hedge_s
        t_end = time.time() + wait_s
        early = p.early_lock_min > 0 and wait_s > 1.5
        slip = max(self._tick_up(p.hedge_slip, tick), tick)
        try:
            if stopping:
                raise asyncio.CancelledError
            await self._hold_then_close(bot, w, side, tr, cin, slip, tick, t_end, early)
        except asyncio.CancelledError:               # asked to stop with a position open: close it first
            bot._log(f"{hms(time.time()*1000)}   LIVE stopping: closing the open {side} position before exit")
            try:
                await asyncio.wait_for(asyncio.shield(self._close(bot, w, side, tr, cin, slip, emergency=True)), 20)
            except BaseException:  # noqa: BLE001
                pass
            raise

    async def _hold_then_close(self, bot, w, side, tr, cin, slip, tick, t_end, early):
        p = bot.p
        if early:
            await asyncio.sleep(1.2)
        while time.time() < t_end and time.time() < w.end - 3:
            if self._to_cover(tr) <= 0.01:           # a later opposite fill already paired it off
                break
            if early:
                ok, ask = bot._opp_quote_sane(w, side)
                if ok and ask is not None:
                    rem = self._to_cover(tr)
                    n = self._valid_shares(rem, min(self._tick_up(ask + tick, tick), round(1 - tick, 6)),
                                           w.min_size or 5.0)
                    est = (rem * (1.0 - cin) - n * (ask + bot.fee(ask, w))) / rem   # per share, extra shares included
                    if est >= max(p.early_lock_min, tr.get("left", 0.0) * 0.85):
                        tr["live_early"] = True
                        slip = tick                  # one whole tick: the SDK rounds limit prices down to the cent
                        break
            await asyncio.sleep(min(0.25, max(0.0, t_end - time.time())) or 0.01)
        await self._close(bot, w, side, tr, cin, slip)

    async def _close(self, bot, w, side, tr, cin, slip, emergency=False):
        """Buy the opposite side for whatever is still open. Keeps trying even if the bot has halted
        (a halt only stops NEW positions), never buys into a broken book, never hedges twice."""
        opp = "Down" if side == "Up" else "Up"
        tag = "early close" if tr.get("live_early") else "close"
        tick = float(w.tick or 0.01)
        fails = misses = 0
        unsure = False
        for attempt in range(bot.p.hedge_tries + 1):
            self._net_live(bot, w, side, tr)         # an opposite fill may have arrived meanwhile
            rem = self._to_cover(tr)
            if rem <= 0.01 or time.time() > w.end - 3:
                break
            silent = w.feed_t is not None and time.time() * 1000 - w.feed_t > 3000
            if (emergency and attempt == 0) or misses >= 2 or silent:
                await self._refresh_books(w)         # do not trust a book that may be stale
                misses = 0
            ok, ask = bot._opp_quote_sane(w, side)
            if not ok or ask is None:
                await asyncio.sleep(0.25)
                continue
            limit = min(self._tick_up(ask + slip, tick), round(1 - tick, 6))
            n = self._valid_shares(rem, limit, w.min_size or 5.0)
            if n * (limit + bot.fee(limit, w)) >= rem:   # costs more than the $1/sh it locks in: riding risks less
                break
            usd = n * limit
            tr["live_closing"] = rem                 # these shares are spoken for: nothing else may pair them
            unresolved = False
            try:
                ct = {}
                got, spent, kind, resp = await self._order(bot, w, w.tokens[opp], limit, usd, side_name=opp, tr=ct)
                if kind == "unknown":
                    got, spent, kind = await self._reconcile(bot, w, opp, limit, usd, self._oid(resp))
                    unresolved = kind == "unknown"
            finally:
                tr["live_closing"] = 0.0
            unsure = unsure or unresolved
            if got > 0:
                fee = got * bot.fee(spent / got, w)
                w.live_pos[opp] += got
                q = min(got, rem)
                tr["live_close_sh"] = tr.get("live_close_sh", 0.0) + got
                tr["live_close_usd"] = tr.get("live_close_usd", 0.0) + spent + fee
                tr["live_hedged"] = tr.get("live_hedged", 0.0) + q
                # Count the WHOLE closing cost. Rounding up to whole shares or the market minimum buys a few
                # extra shares; they may pay out later, but the locked figure must be the worst case.
                tr["live_lock_usd"] = tr.get("live_lock_usd", 0.0) + q * (1.0 - cin) - (spent + fee)
            ms = (f" [sign {ct['sign_ms']:.0f}, Polymarket reply {ct['http_ms']:.0f} ms]" if "http_ms" in ct else "")
            bot._log(f"{hms(time.time()*1000)}   LIVE {tag} {opp}: {kind}, got {got:.2f} sh for ${spent:.2f} "
                     f"-> locked so far ${tr.get('live_lock_usd', 0.0):+.2f} after fees{ms}")
            if unresolved or kind in ("small", "fatal"):
                break                                # never retry an order whose outcome is unknown
            if kind == "miss":
                misses += 1
            if kind == "fail":
                fails += 1
                if fails >= 3:
                    break
            if self._to_cover(tr) > 0.01:
                await asyncio.sleep(0.25)
        try:
            w.live_lots[side].remove(tr)
        except ValueError:
            pass
        if self._open(tr) > 0.01:
            tr["live_riding"] = True                 # counts against the loss limit until it settles
            bot._log(f"{hms(time.time()*1000)}   LIVE {tag} {opp}: {self._open(tr):.2f} sh left open; "
                     f"they ride to settlement")
        if not unsure:                               # a closing order of unknown outcome keeps the worst case booked
            bot.rebook(w, tr, tr.get("live_usd", 0.0) + tr.get("live_close_usd", 0.0))

    def account(self):
        """What Polymarket reports for this login. Prints it and returns {'cash', 'no_allowance', 'closed_only',
        'raw'}; cash is None if the balance cannot be read."""
        from importlib.metadata import version
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams
        self._tune()
        c, out = self.client, {"cash": None, "no_allowance": False, "closed_only": None, "raw": None}
        b = getattr(c, "builder", None)
        print(f"  SDK py_clob_client_v2 {version('py_clob_client_v2')}; fill replies "
              + ("immediate" if hasattr(c, "_resolve_transactions_hashes") else "NOT patched: replies may wait up to 30 s"))
        print(f"  signer {c.get_address()} | funder {getattr(b, 'funder', None)} | "
              f"signature type {int(getattr(b, 'signature_type', 0))}")
        prm = BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        try:
            c.update_balance_allowance(prm)          # the exchange caches balances; refresh after deposits
        except Exception:  # noqa: BLE001
            pass
        try:
            raw = out["raw"] = c.get_balance_allowance(prm)
            out["cash"] = float(raw["balance"]) / 1e6
            print(f"  cash ${out['cash']:.2f}" + ("" if out["cash"] > 0 else
                  "  <-- $0: POLY_FUNDER must be the funded Polymarket wallet, with the matching POLY_SIGNATURE_TYPE"))
            al = raw.get("allowances") or ({"": raw["allowance"]} if "allowance" in raw else {})
            al = {str(k).lower(): v for k, v in al.items()}
            names, need = self._spenders(c)
            if al:
                print("  allowances: " + ", ".join(f"{names.get(k, k[:12] or 'exchange')} "
                                                  f"{'set' if float(v or 0) > 0 else '0'}" for k, v in al.items()))
            if al and (all(float(v or 0) == 0 for v in al.values()) or (need in al and float(al[need] or 0) == 0)):
                out["no_allowance"] = True
                print(f"  WARNING: the allowance for {names.get(need, 'the exchange')} (where this bot's orders go) is 0, "
                      "so orders will be refused; trade once on polymarket.com or set the approvals for this wallet")
        except Exception as e:  # noqa: BLE001
            print(f"  could not read the balance: {e!r}"[:300])
        try:
            co = c.get_closed_only_mode()
            out["closed_only"] = (any(v is True for k, v in co.items() if "closed" in k.lower())
                                  if isinstance(co, dict) else bool(co))
            print(f"  close-only mode: {out['closed_only']} ({json.dumps(co)[:100]})")
        except Exception as e:  # noqa: BLE001
            print(f"  could not read close-only mode: {e!r}"[:200])
        return out

    def cash(self):
        """The wallet's cash as the exchange reports it now (refreshed first), or None. Prints nothing."""
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams
        prm = BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        try:
            self.client.update_balance_allowance(prm)
        except Exception:  # noqa: BLE001
            pass
        try:
            return float(self.client.get_balance_allowance(prm)["balance"]) / 1e6
        except Exception:  # noqa: BLE001
            return None

    @staticmethod
    def _spenders(c):
        """({address: contract name}, address of the exchange this bot's orders go to) for Polygon."""
        try:
            from py_clob_client_v2.config import get_contract_config
            cc = get_contract_config(137)
        except Exception:  # noqa: BLE001
            return {}, None
        names = {getattr(cc, k).lower(): k for k in ("exchange", "neg_risk_exchange", "neg_risk_adapter", "exchange_v2",
                                                       "neg_risk_exchange_v2", "exchange_v3") if getattr(cc, k, "")}
        try:
            ver = c.get_version() if hasattr(c, "get_version") else 2
        except Exception:  # noqa: BLE001
            ver = 2
        # btc-updown markets are not neg-risk, so the SDK routes their orders to the plain exchange
        return names, (cc.exchange_v3 if ver == 3 else cc.exchange_v2).lower()

    def _tune(self):
        """The SDK normally holds the reply to a filled order until the trade settles on-chain
        (it polls for up to 30 s). The bot needs the reply at once, so that wait is switched off."""
        c = getattr(self, "client", None)
        if c is not None and not getattr(self, "_tuned", False):
            if hasattr(c, "_resolve_transactions_hashes"):
                c._resolve_transactions_hashes = lambda response: response
            self._tuned = True

    async def prewarm(self, w):
        """Before a window opens, build (but never send) one order per outcome. That makes the SDK do
        its market lookups now instead of on the first real order, where they cost ~2 round trips."""
        def _warm():
            self._tune()
            oa_cls = getattr(self, "OA", None)
            for tok in w.tokens.values():
                try:
                    if oa_cls is not None and hasattr(self.client, "create_order"):
                        self.client.create_order(
                            oa_cls(token_id=tok, price=0.50, size=5.0, side=self.Side.BUY),
                            self.PCO(tick_size=str(w.tick), neg_risk=bool(w.neg_risk)))
                    else:
                        self.client.create_market_order(
                            self.MOA(token_id=tok, amount=1.0, side=self.Side.BUY, price=0.5, order_type=self.OT.FAK),
                            self.PCO(tick_size=str(w.tick)))
                except Exception:  # noqa: BLE001
                    for name in ("get_tick_size", "get_neg_risk", "get_fee_rate_bps"):
                        try:
                            getattr(self.client, name)(tok)
                        except Exception:  # noqa: BLE001
                            pass
        await self._io(_warm)
        for side in w.tokens:                        # shares already in the account must not look like new fills
            if w.live_pos.get(side, 0.0) == 0 and w.live_buying.get(side, 0) == 0:
                held = await self._held(w, side)
                if held is not None and w.live_pos.get(side, 0.0) == 0 and w.live_buying.get(side, 0) == 0:
                    w.live_base[side] = held

    def _post(self, w, token, px, usd, fok=False, tm=None):
        """Buy order: FOK (all or nothing) when fok, else FAK (whatever fills now, rest cancelled).
        tm, if given, receives sign_ms (building + signing the order) and http_ms (sending it, the reply)."""
        tm = {} if tm is None else tm
        self._tune()
        ot = self.OT.FOK if fok else self.OT.FAK
        amount = math.ceil(usd * 100 - 1e-9) / 100     # round up to the cent, never down
        tick = float(w.tick or 0.01)
        n = math.floor(px / tick + 1e-6)               # whole ticks, never above the limit asked for
        opt_kw = dict(tick_size=str(w.tick), neg_risk=bool(w.neg_risk))
        try:
            opts = self.PCO(**opt_kw)
        except TypeError:
            opts = self.PCO(tick_size=str(w.tick))
        # Prefer SHARE-SIZED limit FAK orders (OrderArgs + create_order + post_order(FAK)): they sign exact
        # cent prices. A fill below the limit still spends shares x limit and brings extra shares.
        oa_cls = getattr(self, "OA", None)
        if oa_cls is not None and hasattr(self.client, "create_order") and hasattr(self.client, "post_order"):
            lim, sh = self._sized(w, px, usd)
            t0 = time.perf_counter()
            oa = oa_cls(token_id=token, price=lim, size=sh, side=self.Side.BUY)
            signed = self.client.create_order(oa, options=opts)
            t1 = time.perf_counter()
            try:
                return self.client.post_order(signed, ot)
            finally:
                tm["sign_ms"], tm["http_ms"] = (t1 - t0) * 1000, (time.perf_counter() - t1) * 1000
        # Fallback for mock clients / legacy callers that only implement MarketOrderArgs
        nudge_px = min(n * tick + tick * 1e-4, 1 - tick)
        args = dict(token_id=token, amount=amount, side=self.Side.BUY, price=nudge_px, order_type=ot)
        try:
            oa = self.MOA(**args)
        except TypeError:
            args.pop("order_type")
            oa = self.MOA(**args)
        if hasattr(self.client, "create_and_post_market_order"):
            return self.client.create_and_post_market_order(order_args=oa, options=opts, order_type=ot)
        signed = self.client.create_market_order(oa, options=opts)
        return self.client.post_order(signed, ot)


def preflight_live(confirm=True):
    try:
        geo = http_json(GEOBLOCK)
    except Exception as e:  # noqa: BLE001
        sys.exit(f"Could not run Polymarket's geoblock check ({e!r}); refusing to trade.")
    print(f"Polymarket geoblock check: blocked={geo.get('blocked')} country={geo.get('country')} "
          f"region={geo.get('region')}")
    if geo.get("blocked"):
        sys.exit("Polymarket says orders from your location are blocked. The bot will not trade.")
    print("\nThis check only sees your IP address. Trading through a VPN to get around a restriction breaks\n"
          "Polymarket's terms and can get your account and funds frozen. Check your local law too.")
    if confirm and input("Type 'I am physically somewhere eligible and not using a VPN' to continue: ").strip() != \
            "I am physically somewhere eligible and not using a VPN":
        sys.exit("Not confirmed; exiting.")


# ------------------------------------------------------------------ live feeds
async def budget_sync(bot, every_s=30, grace_s=120, claim_warn_s=600):
    """Live only: let the budget follow the wallet, so money from windows that paid out can trade again.
    Money out of the wallet = cash at start - cash now. Trades whose window has not ended + grace_s stay booked
    at what the bot itself booked for them, because the exchange's balance can lag a fill. Runs only while no
    order is in flight and no position is open, and drops a reading if anything traded meanwhile."""
    ex = bot.exec
    stuck_since = None                       # when money from ended windows was first seen not coming back
    while True:
        await asyncio.sleep(every_s)
        if getattr(bot, "cash0", None) is None or bot.live_busy() or getattr(ex, "unresolved", 0) > 0:
            continue
        n_before = len(bot.order_times), len(bot.trades)
        try:
            cash = await ex._io(ex.cash)
        except Exception:  # noqa: BLE001
            cash = None
        if cash is None or bot.live_busy() or (len(bot.order_times), len(bot.trades)) != n_before:
            continue
        now_s = time.time()
        recent = sum(tr.get("reserve_used", 0.0) for tr in bot.trades
                     if tr.get("live_sh") and now_s < tr["window"] + WINDOW + grace_s)
        out = max(0.0, bot.cash0 - cash)
        new = max(out, recent)
        if abs(new - bot.day_spend) > 0.01:
            bot._log(f"{hms(now_s*1000)}   budget: wallet cash ${cash:.2f} (started ${bot.cash0:.2f}) -> "
                     f"${new:.2f} in use (was ${bot.day_spend:.2f})")
            bot.day_spend = new
        # Money out of the wallet beyond what recent trades explain: losses, or winnings not yet paid back.
        if out > recent + 0.5 and bot.day_spend + 1.0 > bot.p.max_day_usd:
            stuck_since = stuck_since or now_s
            if now_s - stuck_since >= claim_warn_s:
                bot._log(f"{hms(now_s*1000)}   budget: ${out - recent:.2f} from ended windows is still out of the "
                         f"wallet and the budget is used up. If you hold winning shares, claim them on polymarket.com")
                stuck_since = now_s
        else:
            stuck_since = None


async def forever(name, fn):
    backoff = 1.0
    while True:
        t0 = time.time()
        try:
            await fn()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            print(f"[{name}] {e!r}"[:200], flush=True)
        backoff = 1.0 if time.time() - t0 > 60 else min(backoff * 2, 30)
        await asyncio.sleep(backoff + random.random())


def now_ms():
    return time.time() * 1000


async def feed_binance(bot):
    import websockets
    last = None
    async with websockets.connect(BINANCE_FUT_WS, ping_interval=20, max_size=2**22, max_queue=4096) as ws:
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
            m = json.loads(raw)
            top = (m.get("b"), m.get("a"))
            bot.note_binance(now_ms(), m.get("E"))
            if top == last:   # skip size-only bookTicker updates to save event-loop CPU
                continue
            last = top
            bot.on_binance(now_ms(), float(top[0]), float(top[1]))


async def feed_chainlink(bot):
    import websockets
    f = json.dumps({"symbol": "btc/usd"}, separators=(",", ":"))
    async with websockets.connect(RTDS_WS, ping_interval=None, max_size=2**22, max_queue=1024) as ws:
        await ws.send(json.dumps({"action": "subscribe", "subscriptions": [
            {"topic": "crypto_prices_chainlink", "type": "*", "filters": f},
            {"topic": "crypto_prices_twap_sixty", "type": "*", "filters": f}]}))

        async def ping():
            while True:
                await asyncio.sleep(5)
                await ws.send("PING")
        pt = asyncio.create_task(ping())
        last_tick = time.monotonic()
        try:
            while True:
                raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
                if time.monotonic() - last_tick > 20.0:
                    raise TimeoutError("RTDS zombie socket (>20s without Chainlink price ticks); reconnecting")
                try:
                    m = json.loads(raw)
                except (ValueError, TypeError):
                    continue
                topic = m.get("topic") or ""
                kind = "twap" if "twap" in topic else "spot" if topic == "crypto_prices_chainlink" else None
                if not kind:
                    continue
                pl = m.get("payload") or {}
                for x in (pl["data"] if isinstance(pl.get("data"), list) else [pl]):
                    v = x.get("full_accuracy_value") or x.get("value") or x.get("price")
                    if v is None:
                        continue
                    v = float(v)
                    v = v / 1e18 if v > 1e12 else v
                    last_tick = time.monotonic()
                    bot.on_chainlink(now_ms(), x.get("timestamp"), kind, v)
        finally:
            pt.cancel()


async def fetch_market(start):
    slug = f"btc-updown-5m-{start}"
    for _ in range(60):
        try:
            ev = await asyncio.to_thread(http_json, f"{GAMMA}/events?slug={slug}")
            if ev:
                mk = ev[0]["markets"][0]
                toks, outs = jl(mk["clobTokenIds"]), jl(mk["outcomes"])
                if sorted(outs) != ["Down", "Up"] or len(toks) != 2:
                    print(f"[poly] {slug}: unexpected outcomes {outs}; not trading this window", flush=True)
                    return None
                fs = mk.get("feeSchedule") or {}
                meta = jl(ev[0].get("eventMetadata") or mk.get("eventMetadata") or {})
                ptb = meta.get("priceToBeat") if isinstance(meta, dict) else None
                return Window(
                    start, dict(zip(outs, toks)), slug,
                    min_size=float(mk.get("orderMinSize") or 0),
                    # whole cents are valid at either tick, and the SDK refuses a tick finer than the one it cached
                    tick=str(max(float(mk.get("orderPriceMinTickSize") or 0.01), 0.01)),
                    fee_rate=float(fs.get("rate", 0.07)) if mk.get("feesEnabled", True) else 0.0,
                    neg_risk=bool(mk.get("negRisk", False)),
                    ptb=float(ptb) if ptb else None,
                )
        except Exception:  # noqa: BLE001
            pass
        await asyncio.sleep(5)
    return None


async def window_feed(bot, start):
    import websockets
    w = await fetch_market(start)
    if not w:
        print(f"[poly] no market for {start}", flush=True)
        return
    bot.on_window(w)
    if bot.exec and hasattr(bot.exec, "prewarm"):
        warm = asyncio.create_task(bot.exec.prewarm(w))  # noqa: F841  (held so the task is not garbage-collected)
    inv = {tok: out for out, tok in w.tokens.items()}
    deadline = w.end + 3   # stop streaming right after window closes to halve dual-book CPU load
    while time.time() < deadline:
        try:
            async with websockets.connect(CLOB_WS, ping_interval=None, max_size=2**23, max_queue=4096, compression=None) as ws:
                await ws.send(json.dumps({"assets_ids": list(inv), "type": "market"}))
                while time.time() < deadline:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=max(0.1, min(10, deadline - time.time())))
                    except asyncio.TimeoutError:
                        await ws.send("PING")
                        continue
                    if not raw or raw.strip().upper() == "PONG":
                        continue
                    w.feed_t = now_ms()
                    # Fast-skip trade print messages before JSON parsing if no book fields are present
                    if '"last_trade_price"' in raw and '"price_change"' not in raw and '"book"' not in raw:
                        continue
                    t = now_ms()
                    m = json.loads(raw)
                    for e in (m if isinstance(m, list) else [m]):
                        et = e.get("event_type")
                        if et == "book" and e.get("asset_id") in inv:
                            w.books[inv[e["asset_id"]]].set_full(
                                {float(x["price"]): float(x["size"]) for x in e.get("bids", [])},
                                {float(x["price"]): float(x["size"]) for x in e.get("asks", [])}, t)
                        elif et == "price_change":
                            for c in e.get("price_changes") or e.get("changes") or []:
                                aid = c.get("asset_id", e.get("asset_id"))
                                if aid in inv:
                                    w.books[inv[aid]].apply(str(c.get("side", "")).upper(), float(c["price"]),
                                                            float(c["size"]), t)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            print(f"[poly {start}] {e!r}"[:200], flush=True)
            await asyncio.sleep(0.5)
    await asyncio.sleep(max(0, w.end + 60 - time.time()))
    for _ in range(120):     # results can post late: keep asking for an hour
        try:
            ev = await asyncio.to_thread(http_json, f"{GAMMA}/events?slug={w.slug}")
            mk = ev[0]["markets"][0]
            prices = [float(x) for x in jl(mk.get("outcomePrices") or "[]")]
            if prices and max(prices) >= 0.99:
                bot.on_outcome(start, jl(mk["outcomes"])[prices.index(max(prices))])
                return
        except Exception:  # noqa: BLE001
            pass
        await asyncio.sleep(30)


async def scheduler(bot):
    seen, tasks = set(), set()
    while True:
        now = time.time()
        cur = int(now // WINDOW) * WINDOW
        for s in (cur, cur + WINDOW):
            if s not in seen and s - now <= 35:   # 35s lead instead of 120s cuts overlapping WS load by 70%
                seen.add(s)
                t = asyncio.create_task(window_feed(bot, s))
                tasks.add(t)
                t.add_done_callback(tasks.discard)
        await asyncio.sleep(1)


async def ticker(bot):
    while True:
        t0 = time.perf_counter()
        bot.tick(now_ms())
        await asyncio.sleep(0.02)
        lag = (time.perf_counter() - t0 - 0.02) * 1000   # how late the loop came back
        bot.lag_max = max(bot.lag_max, lag)
        bot.lag_sum += lag
        bot.lag_n += 1


async def run_live(bot):
    import signal
    print("Warming up: needs about 2 minutes of data (volatility, basis, price to beat) before it can trade.")
    jobs = [forever("binance", lambda: feed_binance(bot)),
            forever("chainlink", lambda: feed_chainlink(bot)),
            scheduler(bot), ticker(bot)]
    if bot.exec:
        jobs.append(bot.exec.keep_warm())
        jobs.append(budget_sync(bot))
    tasks = [asyncio.create_task(j) for j in jobs]
    stop = asyncio.Event()
    presses = {"n": 0}

    async def drain():
        t_end = time.time() + 30
        while time.time() < t_end and bot.live_busy():
            await asyncio.sleep(0.2)
        stop.set()

    def on_signal():
        presses["n"] += 1
        if presses["n"] == 1 and bot.live_busy():
            bot.halted = bot.halted or "stopping"
            print("\nStopping: no new positions. Waiting up to 30 s for open positions to close "
                  "(Ctrl+C again to quit immediately and leave them open).", flush=True)
            asyncio.create_task(drain())
        else:
            stop.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, on_signal)
        except (NotImplementedError, RuntimeError):
            pass
    waiter = asyncio.create_task(stop.wait())
    done, _ = await asyncio.wait([waiter] + tasks, return_when=asyncio.FIRST_COMPLETED)
    for d_task in done:
        if d_task is not waiter and not d_task.cancelled() and d_task.exception() is not None:
            import traceback
            print("\n*** UNEXPECTED MAIN-LOOP ERROR (closing open positions before exit) ***", flush=True)
            traceback.print_exception(type(d_task.exception()), d_task.exception(), d_task.exception().__traceback__)
    for t in tasks + [waiter]:
        t.cancel()
    await asyncio.gather(*tasks, waiter, return_exceptions=True)
    if bot.exec and bot.live_busy():
        print("WARNING: positions were still open when the bot stopped. Check them on Polymarket.", flush=True)


# ------------------------------------------------------------------ replay
def replay(bot, run):
    import numpy as np
    import pandas as pd
    import analyze
    d = Path(run)
    analyze.set_recv_offset(d)
    tc = lambda df: analyze.tcol(df, "recv").to_numpy(float)  # noqa: E731
    ev = []
    bf = analyze.load(d, "binance_fut")
    if bf.empty:
        sys.exit("replay needs binance_fut.csv")
    for t, b, a in zip(tc(bf), bf.bid.to_numpy(float), bf.ask.to_numpy(float)):
        ev.append((t, 2, "bin", (b, a)))
    cl = analyze.load(d, "chainlink")
    cl = cl[cl.snap == 0] if not cl.empty else cl
    for t, ts, k, v in zip(tc(cl), pd.to_numeric(cl.exch_ms, errors="coerce"), cl.kind, cl.value.astype(float)):
        ev.append((t, 1, "cl", (None if ts != ts else float(ts), "twap" if "twap" in k else "spot", v)))
    win = analyze.load(d, "windows")
    for _, r in win.iterrows():
        tokens = {"Up": r.up_token, "Down": r.down_token}
        ev.append(((r.window_start - 120) * 1000.0, 0, "win", (int(r.window_start), tokens)))
    oc = analyze.load(d, "outcomes")
    for _, r in oc.iterrows():
        ev.append(((r.window_start + WINDOW + 60) * 1000.0, 3, "out", (int(r.window_start), r.winner)))
    pb = analyze.load(d, "poly_book")
    has_size = "ask_size" in pb.columns
    downs = set(pb.loc[pb.outcome == "Down", "window_start"].astype(int)) if not pb.empty else set()
    cols = [pd.to_numeric(pb[c], errors="coerce").to_numpy(float) if c in pb else np.full(len(pb), np.nan)
            for c in ("best_bid", "best_ask", "bid_size", "ask_size")]
    for t, ws, o, bb, ba, bs, az in zip(tc(pb), pb.window_start.astype(int), pb.outcome, *cols):
        ev.append((t, 1, "book", (ws, o, bb, ba, bs, az, ws not in downs)))
    ev = [e for e in ev if e[0] == e[0]]
    ev.sort(key=lambda e: (e[0], e[1]))
    print(f"Replaying {len(ev):,} events from {run}"
          + ("" if has_size else " (no size data in this run: orders treated as fully fillable)"), flush=True)
    for t, _, kind, x in ev:
        bot.tick(t)
        if kind == "bin":
            bot.on_binance(t, *x)
        elif kind == "cl":
            bot.on_chainlink(t, *x)
        elif kind == "win":
            bot.on_window(Window(x[0], x[1], f"btc-updown-5m-{x[0]}"))
        elif kind == "out":
            bot.on_outcome(*x)
        elif kind == "book":
            ws, o, bb, ba, bs, az, mirror = x
            w = bot.windows.get(ws)
            if w is None:
                continue
            if not has_size:
                bs = az = 1e9
            w.books[o].set_top(bb, ba, bs, az, t)
            if mirror and o == "Up":
                w.books["Down"].set_top(1 - ba if ba == ba else float("nan"), 1 - bb if bb == bb else float("nan"),
                                        az, bs, t)
    bot.summary(ev[-1][0] if ev else 0, final=True)


# ------------------------------------------------------------------ main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--replay", metavar="RUN_DIR", help="replay a logged run instead of connecting")
    ap.add_argument("--live", action="store_true", help="place REAL orders")
    ap.add_argument("--live-check", action="store_true",
                    help="log in, run the geoblock check and show the balance, then exit without trading")
    ap.add_argument("--env-file", default=".env", help="file with POLY_* settings (KEY=value per line)")
    ap.add_argument("--cap", type=float, default=None, help="max $ per order (default 25 dry/replay, 2 live)")
    ap.add_argument("--max-shares", type=float, default=None,
                    help="max shares per order so cheap tail prices don't explode share count (default: cap / 0.40)")
    ap.add_argument("--max-window-usd", type=float, default=None, help="max $ per side per window (default: none dry / 6 live)")
    ap.add_argument("--max-day-usd", type=float, default=None, help="max $ bought per run (default: none dry / 100 live)")
    ap.add_argument("--max-day-loss", type=float, default=None, help="halt after this settled loss (default: none dry / 20 live)")
    ap.add_argument("--max-orders-per-min", type=int, default=None, help="default: none dry / 6 live")
    ap.add_argument("--min-jump", type=float, default=0.04)
    ap.add_argument("--lookback-ms", type=float, default=500)
    ap.add_argument("--min-edge", type=float, default=0.018, help="min expected edge after entry fee (default 1.8c)")
    ap.add_argument("--min-tau", type=float, default=45, help="skip the noisy final N seconds of a window (default 45s)")
    ap.add_argument("--min-px", type=float, default=0.08)
    ap.add_argument("--max-px", type=float, default=0.92)
    ap.add_argument("--max-spread", type=float, default=0.10)
    ap.add_argument("--max-close-spread", type=float, default=0.06,
                    help="refuse to cross an opposite book wider than this when closing (default 6c)")
    ap.add_argument("--skip-start-s", type=float, default=3.0)
    ap.add_argument("--min-avail-usd", type=float, default=5.0,
                    help="ignore dust quotes with less than this $ resting at best ask (default $5)")
    ap.add_argument("--max-price-drop", type=float, default=0.02,
                    help="if fill price dropped > this vs seen ask, close faster (1.5s)")
    ap.add_argument("--cooldown-s", type=float, default=1.0)
    ap.add_argument("--assumed-latency", type=float, default=300, help="ms until a shadow order reaches the book")
    ap.add_argument("--hedge-s", type=float, default=5.0,
                    help="seconds after a fill to close by buying the opposite side (0 = hold to settlement)")
    ap.add_argument("--early-lock-min", type=float, default=0.03,
                    help="lock profit early (at >=1.2s) if net locked edge >= this (0 = disable)")
    ap.add_argument("--entry-slip", type=float, default=0.0,
                    help="pay up to this much above the ask seen on the entry order (0.02 = 2c), only while the "
                         "expected edge stays above --min-edge (default 0: never above the ask seen)")
    ap.add_argument("--entry-type", choices=("fok", "fak"), default="fok",
                    help="entry order: fok = all shares or none (default; never leaves a position too small to "
                         "close), fak = take whatever is there (bot6). The shadow fill follows the same rule")
    ap.add_argument("--hedge-slip", type=float, default=0.01, help="max cents above seen ask on closing order")
    ap.add_argument("--hedge-tries", type=int, default=20, help="closing attempts, 0.25 s apart (default 20 = 5s)")
    ap.add_argument("--mtm-s", type=float, default=5.0)
    ap.add_argument("--summary-s", type=float, default=None, help="default 60 live, 1800 in replay")
    ap.add_argument("--stale-ms", type=float, default=None)
    ap.add_argument("--bankroll", type=float, default=None,
                    help="dollars in the trading wallet; REQUIRED with --live. The bot never commits more than this")
    ap.add_argument("--max-feed-gap-ms", type=float, default=150, help="a Binance silence longer than this pauses signals (default 150ms)")
    ap.add_argument("--max-feed-late-ms", type=float, default=100, help="Binance data later than usual by this pauses signals (default 100ms)")
    ap.add_argument("--max-book-age-ms", type=float, default=500, help="no signals if the Polymarket book feed is silent this long")
    ap.add_argument("--no-feed-guard", action="store_true", help="turn the three feed checks above off")
    ap.add_argument("--max-order-failures", type=int, default=8,
                    help="halt after this many real order failures in a row (missed snipes do not count)")
    ap.add_argument("--reconcile-s", type=float, default=20,
                    help="how long to watch the account for an order whose reply was lost or unclear (default 20 s)")
    ap.add_argument("--stop-file", default="STOP")
    ap.add_argument("--quiet", action="store_true")
    p = ap.parse_args()
    live = p.live and not p.replay
    if Path(p.env_file).exists():           # keep keys out of the command line and the script
        for ln in Path(p.env_file).read_text(encoding="utf-8-sig").splitlines():   # -sig: Notepad's BOM
            if "=" in ln and not ln.strip().startswith("#"):
                k, v = ln.split("=", 1)
                k = k.strip().removeprefix("export ").strip()
                v = v.split(" #", 1)[0].split("\t#", 1)[0]          # allow "KEY=value  # comment"
                os.environ.setdefault(k, v.strip().strip('"').strip("'"))
    if p.live_check:
        preflight_live(confirm=False)
        ex = LiveExecutor(p)
        ex.account()
        print("Login works. No orders were placed.")
        return
    if p.summary_s is None:
        p.summary_s = 1800 if p.replay else 60
    if p.stale_ms is None:
        p.stale_ms = 1e12 if p.replay else 3000
    for k, dry, lv in (("cap", 25, 5), ("max_window_usd", 1e9, 20), ("max_day_usd", 1e12, 100),
                       ("max_day_loss", 1e12, 20), ("max_orders_per_min", 10**6, 6)):
        if getattr(p, k) is None:
            setattr(p, k, lv if live else dry)
    if p.max_shares is None:
        p.max_shares = 6.0 if live else round(p.cap / 0.40, 2)
    if live:
        if not p.bankroll or p.bankroll <= 0:
            sys.exit("--live needs --bankroll N (the dollars in the trading wallet), e.g. --bankroll 6")
        if p.max_shares < 5:
            sys.exit("--max-shares must be at least 5: the exchange refuses orders under 5 shares")
        # Share-sized FAK orders never buy extra shares on price drops: $1.14/share covers entry + worst-case close + both fees
        need = round(p.max_shares * 1.14, 2)
        if p.bankroll < need - 1e-9:
            sys.exit(f"--bankroll {p.bankroll:g} is too small: one trade of {p.max_shares:g} shares needs at least ${need:.2f} "
                     f"(a finished pair costs ~$1.00-$1.14/sh incl. fees). "
                     f"For a ~$6 wallet, pass --max-shares 5 --cap 4.70 --bankroll 5.75 (or add funds).")
        p.max_day_usd = min(p.max_day_usd, p.bankroll)
    out = Path("bot_runs") / (("replay7_" + Path(p.replay).name) if p.replay else
                              time.strftime(("live7_" if live else "dry7_") + "%Y%m%d_%H%M%S"))
    if p.replay:
        replay(Bot(p, out_dir=out, quiet=p.quiet), p.replay)
        print(f"trades: {out / 'trades.csv'}")
        return
    ex = None
    if live:
        preflight_live()
        ex = LiveExecutor(p)
        acct = ex.account()
        if acct["closed_only"]:
            sys.exit("Polymarket has this account in close-only mode: it may not open positions.")
        cash = acct["cash"]
        if cash is None:
            sys.exit("Could not read the wallet balance; the bot needs it to check unclear orders. Run --live-check.")
        if cash < need - 0.05:
            sys.exit(f"Polymarket reports only ${cash:.2f} available, below the ${need:.2f} needed for {p.max_shares:g} shares.")
        if acct.get("no_allowance"):
            sys.exit("The exchange allowance for this wallet is 0, so every order would be refused. Trade once on "
                     "polymarket.com (or set the approvals), then run --live-check.")
        if cash < p.max_day_usd:
            print(f"Note: capping run budget from ${p.max_day_usd:.2f} to actual wallet balance ${cash:.2f}.")
            p.max_day_usd = round(cash, 2)
        print(f"LIVE (bot7, whole-share {p.entry_type.upper()} entry): ${p.cap}/order (max {p.max_shares} sh), ${p.max_window_usd}/side/window and "
              f"${p.max_day_usd:.2f} total for this run (both legs counted), halt at -${p.max_day_loss}, "
              f"{p.max_orders_per_min} entries/min. Create ./{p.stop_file} to stop new orders.")
    else:
        print(f"DRY RUN (bot7, {p.entry_type.upper()} entry): no orders placed. cap=${p.cap:.0f}, max_shares={p.max_shares:.1f}, "
              f"min_edge={100*p.min_edge:.1f}c, min_avail=${p.min_avail_usd:.0f}, max_close_spread={100*p.max_close_spread:.0f}c")
    bot = Bot(p, executor=ex, out_dir=out, quiet=p.quiet)
    if live:
        bot.cash0 = cash                      # budget_sync measures money out of the wallet from here
    try:
        asyncio.run(run_live(bot))
    except KeyboardInterrupt:
        pass
    finally:
        bot.summary(now_ms(), final=True)
        print(f"trades: {out / 'trades.csv'}")


if __name__ == "__main__":
    main()
