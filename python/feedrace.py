#!/usr/bin/env python3
"""
feedrace.py: which BTC price feed shows moves first, as seen from THIS machine?

Records the best bid/ask of many public BTC feeds side by side (no account, no keys, no orders), then
ranks them by who shows each price move first, against Binance futures (the feed bot7 trades on).

  record + analyse:   python feedrace.py --minutes 60
  only some feeds:    python feedrace.py --minutes 60 --feeds binance_fut,kucoin_fut,okx_fut
  list the feeds:     python feedrace.py --list
  analyse a file:     python feedrace.py --analyze feedrace_20261114_101500.csv

Each exchange runs on its own connection: one that fails (blocked in your country, changed its API)
prints why, retries with a growing pause, and never stops the others.

The report:
  1. per feed: price changes per second, and how old its data is on arrival (needs a synced clock:
     `timedatectl | grep -i synchronized` should say yes)
  2. leaderboard: for sharp moves, when each feed first showed half the move, in ms against Binance
     futures. Measured on moves found on Binance futures AND on moves found on the feed itself; each way
     favours one side, so their average ("fair lead") cancels that out. Negative = ahead of Binance futures.
     Fair leads can be compared between any two feeds: A minus B is how far A is ahead of B
  3. cross-correlation of 5 ms returns against Binance futures (needs numpy)
"""
import argparse
import array
import asyncio
import bisect
import csv
import gzip
import json
import math
import os
import random
import statistics
import sys
import time
import urllib.request
import uuid
import zlib
from datetime import datetime

REF = "binance_fut"


def now_ms():
    return time.time() * 1000.0


def _f(x):
    try:
        v = float(x)
        return v if v > 0 and math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def _ms(t):
    """Exchange timestamp (s, ms, us, ns, or ISO-8601 text) -> ms, or None."""
    if t is None or t == "":
        return None
    if isinstance(t, str) and not t.replace(".", "", 1).isdigit():
        try:
            s = t.strip().replace("Z", "+00:00")
            if "." in s:                                   # at most 6 fraction digits for fromisoformat
                head, rest = s.split(".", 1)
                frac = "".join(ch for ch in rest if ch.isdigit())
                tz = rest[len(frac):]
                s = f"{head}.{frac[:6]}{tz}"
            return datetime.fromisoformat(s).timestamp() * 1000.0
        except ValueError:
            return None
    try:
        v = float(t)
    except (TypeError, ValueError):
        return None
    if v > 1e17:
        return v / 1e6
    if v > 1e14:
        return v / 1e3
    if v > 1e11:
        return v
    return v * 1000.0 if v > 1e8 else None


def _top(levels):
    """First price of [[price, size, ...], ...] or [{"px"...}] if its size is not 0."""
    if not levels:
        return None
    x = levels[0]
    if isinstance(x, dict):
        return _f(x.get("px") or x.get("price"))
    if isinstance(x, (list, tuple)) and x:
        if len(x) > 1 and _f(x[1]) is None and str(x[1]) not in ("", "None"):
            return None                                    # size 0: level removed
        return _f(x[0])
    return None


# ------------------------------------------------------------------ parsers: message -> [(feed, bid, ask, exch_ms)]
# bid or ask may be None when a message only updates one side; the recorder keeps the other side.
def p_binance(feed):
    def p(m):
        if not isinstance(m, dict) or "b" not in m or "a" not in m:
            return []
        return [(feed, _f(m.get("b")), _f(m.get("a")), _ms(m.get("E") or m.get("T")))]
    return p


def p_kucoin(m):
    if not isinstance(m, dict) or m.get("type") != "message":
        return []
    topic, d = m.get("topic", ""), m.get("data") or {}
    if topic.startswith("/market/ticker:"):
        return [("kucoin_spot", _f(d.get("bestBid")), _f(d.get("bestAsk")), _ms(d.get("time") or d.get("Time")))]
    if topic.startswith("/spotMarket/level1:"):
        return [("kucoin_l1", _top([d.get("bids")]), _top([d.get("asks")]), _ms(d.get("timestamp")))]
    if topic.startswith("/contractMarket/tickerV2:") or topic.startswith("/contractMarket/ticker:"):
        return [("kucoin_fut", _f(d.get("bestBidPrice")), _f(d.get("bestAskPrice")), _ms(d.get("ts")))]
    return []


def p_bybit(feed):
    def p(m):
        if not isinstance(m, dict) or not str(m.get("topic", "")).startswith("orderbook.1."):
            return []
        d = m.get("data") or {}
        return [(feed, _top(d.get("b")), _top(d.get("a")), _ms(m.get("cts") or m.get("ts")))]
    return p


def p_okx(m):
    arg = m.get("arg") or {} if isinstance(m, dict) else {}
    if arg.get("channel") != "bbo-tbt":
        return []
    feed = {"BTC-USDT-SWAP": "okx_fut", "BTC-USDT": "okx_spot"}.get(arg.get("instId"))
    return [(feed, _top(d.get("bids")), _top(d.get("asks")), _ms(d.get("ts"))) for d in m.get("data") or [] if feed]


def p_coinbase(m):
    if not isinstance(m, dict) or m.get("type") != "ticker":
        return []
    return [("coinbase_spot", _f(m.get("best_bid")), _f(m.get("best_ask")), _ms(m.get("time")))]


def p_kraken(m):
    if not isinstance(m, dict) or m.get("channel") != "ticker" or m.get("type") not in ("snapshot", "update"):
        return []
    return [("kraken_spot", _f(d.get("bid")), _f(d.get("ask")), _ms(d.get("timestamp"))) for d in m.get("data") or []]


def p_kraken_fut(m):
    if not isinstance(m, dict) or m.get("feed") not in ("ticker", "ticker_lite"):
        return []
    return [("kraken_fut", _f(m.get("bid")), _f(m.get("ask")), _ms(m.get("time")))]


def p_bitstamp(m):
    if not isinstance(m, dict) or m.get("event") != "data" or not str(m.get("channel", "")).startswith("order_book"):
        return []
    d = m.get("data") or {}
    return [("bitstamp_spot", _top(d.get("bids")), _top(d.get("asks")), _ms(d.get("microtimestamp") or d.get("timestamp")))]


def p_bitfinex(m):
    if isinstance(m, list) and len(m) > 1 and isinstance(m[1], list) and len(m[1]) >= 4 \
            and all(isinstance(x, (int, float)) for x in m[1][:4]):
        return [("bitfinex_spot", _f(m[1][0]), _f(m[1][2]), None)]
    return []


def p_gate(feed, channel):
    def p(m):
        if not isinstance(m, dict) or m.get("channel") != channel or m.get("event") != "update":
            return []
        r = m.get("result") or {}
        return [(feed, _f(r.get("b")), _f(r.get("a")), _ms(r.get("t")))]
    return p


def p_mexc_fut(m):
    if not isinstance(m, dict) or m.get("channel") != "push.ticker":
        return []
    d = m.get("data") or {}
    return [("mexc_fut", _f(d.get("bid1")), _f(d.get("ask1")), _ms(d.get("timestamp") or m.get("ts")))]


def p_htx(feed):
    def p(m):
        if not isinstance(m, dict) or not str(m.get("ch", "")).endswith(".bbo"):
            return []
        t = m.get("tick") or {}
        bid, ask = t.get("bid"), t.get("ask")
        bid = _top([bid]) if isinstance(bid, list) else _f(bid)
        ask = _top([ask]) if isinstance(ask, list) else _f(ask)
        return [(feed, bid, ask, _ms(t.get("quoteTime") or t.get("ts") or m.get("ts")))]
    return p


def p_bitget(m):
    arg = m.get("arg") or {} if isinstance(m, dict) else {}
    if arg.get("channel") != "books1":
        return []
    feed = {"USDT-FUTURES": "bitget_fut", "SPOT": "bitget_spot"}.get(arg.get("instType"))
    return [(feed, _top(d.get("bids")), _top(d.get("asks")), _ms(d.get("ts"))) for d in m.get("data") or [] if feed]


def p_deribit(m):
    if not isinstance(m, dict) or m.get("method") != "subscription":
        return []
    pr = m.get("params") or {}
    if not str(pr.get("channel", "")).startswith("quote."):
        return []
    d = pr.get("data") or {}
    return [("deribit_fut", _f(d.get("best_bid_price")), _f(d.get("best_ask_price")), _ms(d.get("timestamp")))]


def p_bitmex(m):
    if not isinstance(m, dict) or m.get("table") != "quote":
        return []
    return [("bitmex_fut", _f(d.get("bidPrice")), _f(d.get("askPrice")), _ms(d.get("timestamp")))
            for d in m.get("data") or [] if d.get("symbol") == "XBTUSD"]


def p_cryptocom(m):
    if not isinstance(m, dict):
        return []
    r = m.get("result") or {}
    if r.get("channel") != "ticker":
        return []
    return [("cryptocom_fut", _f(d.get("b")), _f(d.get("k")), _ms(d.get("t"))) for d in r.get("data") or []]


def p_hyperliquid(m):
    if not isinstance(m, dict) or m.get("channel") != "bbo":
        return []
    d = m.get("data") or {}
    bbo = d.get("bbo") or [None, None]
    bid = _f((bbo[0] or {}).get("px")) if len(bbo) > 0 and bbo[0] else None
    ask = _f((bbo[1] or {}).get("px")) if len(bbo) > 1 and bbo[1] else None
    return [("hyperliquid_fut", bid, ask, _ms(d.get("time")))]


def p_gemini(m):
    if not isinstance(m, dict) or m.get("type") != "update":
        return []
    bid = ask = None
    for e in m.get("events") or []:
        if e.get("type") != "change" or _f(e.get("remaining")) is None:
            continue
        if e.get("side") == "bid":
            bid = _f(e.get("price"))
        elif e.get("side") == "ask":
            ask = _f(e.get("price"))
    if bid is None and ask is None:
        return []
    return [("gemini_spot", bid, ask, _ms(m.get("timestampms")))]


def p_bitvavo(m):
    if not isinstance(m, dict) or m.get("event") != "ticker":
        return []
    return [("bitvavo_eur", _f(m.get("bestBid")), _f(m.get("bestAsk")), None)]


def p_upbit(m):
    if not isinstance(m, dict) or m.get("type") != "orderbook":
        return []
    u = (m.get("orderbook_units") or [{}])[0]
    return [("upbit_krw", _f(u.get("bid_price")), _f(u.get("ask_price")), _ms(m.get("timestamp")))]


def p_coinex(m):
    if not isinstance(m, dict) or m.get("method") != "bbo.update":
        return []
    d = m.get("data") or {}
    return [("coinex_fut", _f(d.get("best_bid_price")), _f(d.get("best_ask_price")), _ms(d.get("updated_at")))]


def p_chainlink(m):
    """Polymarket's relay of Chainlink BTC/USD, the price these markets settle on (one price, used as mid)."""
    if not isinstance(m, dict) or m.get("topic") != "crypto_prices_chainlink":
        return []
    pl = m.get("payload") or {}
    xs = pl["data"] if isinstance(pl.get("data"), list) else [pl]
    if not xs:
        return []
    x = xs[-1]                                             # a list is history on subscribe: newest only
    v = _f(x.get("full_accuracy_value") or x.get("value") or x.get("price"))
    if v is None:
        return []
    v = v / 1e18 if v > 1e12 else v
    t = _ms(x.get("timestamp"))
    if len(xs) > 1 and (t is None or now_ms() - t > 5000):
        return []
    return [("poly_chainlink", v, v, t)]


# ------------------------------------------------------------------ app-level pings and replies
def r_htx(m):
    return {"pong": m["ping"]} if isinstance(m, dict) and "ping" in m else None


def r_cryptocom(m):
    if isinstance(m, dict) and m.get("method") == "public/heartbeat":
        return {"id": m.get("id"), "method": "public/respond-heartbeat"}
    return None


def r_kucoin_ping_s(state):
    return state.get("ping_s", 18.0) * 0.8


def kucoin_url(bullet):
    def make(state):
        req = urllib.request.Request(bullet, data=b"", method="POST",
                                     headers={"User-Agent": "feedrace/2.0", "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=10) as r:
            d = json.loads(r.read().decode())
        if str(d.get("code")) != "200000":
            raise RuntimeError(f"KuCoin token request refused: {d}"[:200])
        d = d["data"]
        srv = d["instanceServers"][0]
        state["ping_s"] = float(srv.get("pingInterval", 18000)) / 1000.0
        return f"{srv['endpoint']}?token={d['token']}&connectId={uuid.uuid4().hex}"
    return make


def gate_ping(channel):
    return lambda: json.dumps({"time": int(time.time()), "channel": channel})


# ------------------------------------------------------------------ the exchanges
# name, url (or function), subscribe messages, parser, feeds it produces, app ping (seconds, payload fn), reply fn
def J(x):
    return json.dumps(x)


EXCHANGES = [
    dict(name="binance_fut", url="wss://fstream.binance.com/ws/btcusdt@bookTicker", subs=[],
         parse=p_binance("binance_fut"), feeds=["binance_fut"]),
    dict(name="binance_spot", url="wss://stream.binance.com:9443/ws/btcusdt@bookTicker", subs=[],
         parse=p_binance("binance_spot"), feeds=["binance_spot"]),
    dict(name="kucoin_spot", url=kucoin_url("https://api.kucoin.com/api/v1/bullet-public"),
         subs=[J({"id": "1", "type": "subscribe", "topic": "/market/ticker:BTC-USDT", "response": True}),
               J({"id": "2", "type": "subscribe", "topic": "/spotMarket/level1:BTC-USDT", "response": True})],
         parse=p_kucoin, feeds=["kucoin_spot", "kucoin_l1"],
         ping=(r_kucoin_ping_s, lambda: J({"id": str(int(now_ms())), "type": "ping"}))),
    dict(name="kucoin_fut", url=kucoin_url("https://api-futures.kucoin.com/api/v1/bullet-public"),
         subs=[J({"id": "1", "type": "subscribe", "topic": "/contractMarket/tickerV2:XBTUSDTM", "response": True})],
         parse=p_kucoin, feeds=["kucoin_fut"],
         ping=(r_kucoin_ping_s, lambda: J({"id": str(int(now_ms())), "type": "ping"}))),
    dict(name="bybit_fut", url="wss://stream.bybit.com/v5/public/linear",
         subs=[J({"op": "subscribe", "args": ["orderbook.1.BTCUSDT"]})],
         parse=p_bybit("bybit_fut"), feeds=["bybit_fut"], ping=(20, lambda: J({"op": "ping"}))),
    dict(name="bybit_spot", url="wss://stream.bybit.com/v5/public/spot",
         subs=[J({"op": "subscribe", "args": ["orderbook.1.BTCUSDT"]})],
         parse=p_bybit("bybit_spot"), feeds=["bybit_spot"], ping=(20, lambda: J({"op": "ping"}))),
    dict(name="okx", url="wss://ws.okx.com:8443/ws/v5/public",
         subs=[J({"op": "subscribe", "args": [{"channel": "bbo-tbt", "instId": "BTC-USDT-SWAP"},
                                              {"channel": "bbo-tbt", "instId": "BTC-USDT"}]})],
         parse=p_okx, feeds=["okx_fut", "okx_spot"], ping=(25, lambda: "ping")),
    dict(name="coinbase", url="wss://ws-feed.exchange.coinbase.com",
         subs=[J({"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]})],
         parse=p_coinbase, feeds=["coinbase_spot"]),
    dict(name="kraken", url="wss://ws.kraken.com/v2",
         subs=[J({"method": "subscribe", "params": {"channel": "ticker", "symbol": ["BTC/USD"],
                                                    "event_trigger": "bbo"}})],
         parse=p_kraken, feeds=["kraken_spot"], ping=(30, lambda: J({"method": "ping"}))),
    dict(name="kraken_fut", url="wss://futures.kraken.com/ws/v1",
         subs=[J({"event": "subscribe", "feed": "ticker", "product_ids": ["PF_XBTUSD"]})],
         parse=p_kraken_fut, feeds=["kraken_fut"]),
    dict(name="bitstamp", url="wss://ws.bitstamp.net",
         subs=[J({"event": "bts:subscribe", "data": {"channel": "order_book_btcusd"}})],
         parse=p_bitstamp, feeds=["bitstamp_spot"], ping=(30, lambda: J({"event": "bts:heartbeat"}))),
    dict(name="bitfinex", url="wss://api-pub.bitfinex.com/ws/2",
         subs=[J({"event": "subscribe", "channel": "ticker", "symbol": "tBTCUSD"})],
         parse=p_bitfinex, feeds=["bitfinex_spot"]),
    dict(name="gate_fut", url="wss://fx-ws.gateio.ws/v4/ws/usdt",
         subs=[J({"time": int(time.time()), "channel": "futures.book_ticker", "event": "subscribe",
                  "payload": ["BTC_USDT"]})],
         parse=p_gate("gate_fut", "futures.book_ticker"), feeds=["gate_fut"], ping=(15, gate_ping("futures.ping"))),
    dict(name="gate_spot", url="wss://api.gateio.ws/ws/v4/",
         subs=[J({"time": int(time.time()), "channel": "spot.book_ticker", "event": "subscribe",
                  "payload": ["BTC_USDT"]})],
         parse=p_gate("gate_spot", "spot.book_ticker"), feeds=["gate_spot"], ping=(15, gate_ping("spot.ping"))),
    dict(name="mexc_fut", url="wss://contract.mexc.com/edge",
         subs=[J({"method": "sub.ticker", "param": {"symbol": "BTC_USDT"}})],
         parse=p_mexc_fut, feeds=["mexc_fut"], ping=(15, lambda: J({"method": "ping"}))),
    dict(name="htx_spot", url="wss://api.huobi.pro/ws", subs=[J({"sub": "market.btcusdt.bbo", "id": "1"})],
         parse=p_htx("htx_spot"), feeds=["htx_spot"], reply=r_htx),
    dict(name="htx_fut", url="wss://api.hbdm.com/linear-swap-ws", subs=[J({"sub": "market.BTC-USDT.bbo", "id": "1"})],
         parse=p_htx("htx_fut"), feeds=["htx_fut"], reply=r_htx),
    dict(name="bitget", url="wss://ws.bitget.com/v2/ws/public",
         subs=[J({"op": "subscribe", "args": [{"instType": "USDT-FUTURES", "channel": "books1", "instId": "BTCUSDT"},
                                              {"instType": "SPOT", "channel": "books1", "instId": "BTCUSDT"}]})],
         parse=p_bitget, feeds=["bitget_fut", "bitget_spot"], ping=(30, lambda: "ping")),
    dict(name="deribit", url="wss://www.deribit.com/ws/api/v2",
         subs=[J({"jsonrpc": "2.0", "id": 1, "method": "public/subscribe",
                  "params": {"channels": ["quote.BTC-PERPETUAL"]}})],
         parse=p_deribit, feeds=["deribit_fut"],
         ping=(30, lambda: J({"jsonrpc": "2.0", "id": 9, "method": "public/test", "params": {}}))),
    dict(name="bitmex", url="wss://ws.bitmex.com/realtime?subscribe=quote:XBTUSD", subs=[],
         parse=p_bitmex, feeds=["bitmex_fut"], ping=(30, lambda: "ping")),
    dict(name="cryptocom", url="wss://stream.crypto.com/exchange/v1/market",
         subs=[J({"id": 1, "method": "subscribe", "params": {"channels": ["ticker.BTCUSD-PERP"]}})],
         parse=p_cryptocom, feeds=["cryptocom_fut"], reply=r_cryptocom, delay_subs=1.0),
    dict(name="hyperliquid", url="wss://api.hyperliquid.xyz/ws",
         subs=[J({"method": "subscribe", "subscription": {"type": "bbo", "coin": "BTC"}})],
         parse=p_hyperliquid, feeds=["hyperliquid_fut"], ping=(30, lambda: J({"method": "ping"}))),
    dict(name="gemini", url="wss://api.gemini.com/v1/marketdata/BTCUSD?top_of_book=true&trades=false", subs=[],
         parse=p_gemini, feeds=["gemini_spot"]),
    dict(name="bitvavo", url="wss://ws.bitvavo.com/v2/",
         subs=[J({"action": "subscribe", "channels": [{"name": "ticker", "markets": ["BTC-EUR"]}]})],
         parse=p_bitvavo, feeds=["bitvavo_eur"]),
    dict(name="upbit", url="wss://api.upbit.com/websocket/v1",
         subs=[J([{"ticket": uuid.uuid4().hex[:12]}, {"type": "orderbook", "codes": ["KRW-BTC"]}])],
         parse=p_upbit, feeds=["upbit_krw"]),
    dict(name="coinex_fut", url="wss://socket.coinex.com/v2/futures",
         subs=[J({"method": "bbo.subscribe", "params": {"market_list": ["BTCUSDT"]}, "id": 1})],
         parse=p_coinex, feeds=["coinex_fut"],
         ping=(30, lambda: J({"method": "server.ping", "params": {}, "id": 2}))),
    dict(name="poly_chainlink", url="wss://ws-live-data.polymarket.com",
         subs=[J({"action": "subscribe", "subscriptions": [
             {"topic": "crypto_prices_chainlink", "type": "*",
              "filters": json.dumps({"symbol": "btc/usd"}, separators=(",", ":"))}]})],
         parse=p_chainlink, feeds=["poly_chainlink"], ping=(5, lambda: "PING")),
]
ALL_FEEDS = [f for ex in EXCHANGES for f in ex["feeds"]]


# ------------------------------------------------------------------ recording
def decode(raw):
    if isinstance(raw, (bytes, bytearray)):
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        else:
            try:
                raw = raw.decode()
            except UnicodeDecodeError:
                raw = zlib.decompress(raw, -15)
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode()
    return raw


class Recorder:
    def __init__(self, path):
        self.f = open(path, "w", newline="", buffering=1 << 20)
        self.w = csv.writer(self.f)
        self.w.writerow(["feed", "recv_ms", "exch_ms", "bid", "ask"])
        self.cur, self.n, self.msgs = {}, {}, {}

    def update(self, feed, recv, bid, ask, exch):
        self.msgs[feed] = self.msgs.get(feed, 0) + 1
        old = self.cur.get(feed, (None, None))
        new = (bid if bid is not None else old[0], ask if ask is not None else old[1])
        if new == old or new[0] is None or new[1] is None:
            self.cur[feed] = new
            return
        if new[0] > new[1] * 1.01:                         # crossed book from a half-applied update: skip
            self.cur[feed] = new
            return
        self.cur[feed] = new
        self.n[feed] = self.n.get(feed, 0) + 1
        self.w.writerow([feed, f"{recv:.1f}", "" if exch is None else f"{exch:.1f}", new[0], new[1]])

    def close(self):
        self.f.close()


async def run_exchange(ex, rec):
    import websockets
    state = {}
    url = ex["url"]
    if callable(url):
        url = await asyncio.get_running_loop().run_in_executor(None, ex["url"], state)
    async with websockets.connect(url, ping_interval=20, ping_timeout=30, max_size=2**23, max_queue=4096) as ws:
        if ex.get("delay_subs"):
            await asyncio.sleep(ex["delay_subs"])
        for s in ex["subs"]:
            await ws.send(s)
        ping_task = None
        if ex.get("ping"):
            every, payload = ex["ping"]

            async def pinger():
                while True:
                    await asyncio.sleep(every(state) if callable(every) else every)
                    await ws.send(payload())
            ping_task = asyncio.create_task(pinger())
        got_price, shown = False, 0
        t_open = time.time()
        try:
            while True:
                raw = await asyncio.wait_for(ws.recv(), timeout=90)
                t = now_ms()
                txt = decode(raw)
                if txt in ("ping", "PING"):
                    await ws.send("pong")
                    continue
                try:
                    m = json.loads(txt)
                except ValueError:
                    continue
                if ex.get("reply"):
                    r = ex["reply"](m)
                    if r is not None:
                        await ws.send(J(r))
                        continue
                ups = ex["parse"](m)
                for feed, bid, ask, exch in ups:
                    rec.update(feed, t, bid, ask, exch)
                if ups and not got_price:
                    got_price = True
                    print(f"[{ex['name']}] receiving prices", flush=True)
                elif not got_price and shown < 2 and time.time() - t_open > 3:
                    shown += 1                             # show what it sends instead, to fix the parser
                    print(f"[{ex['name']}] no price yet; it sent: {txt[:180]}", flush=True)
        finally:
            if ping_task:
                ping_task.cancel()


async def forever(ex, rec):
    backoff = 2.0
    while True:
        t0 = time.time()
        try:
            await run_exchange(ex, rec)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            print(f"[{ex['name']}] disconnected: {e!r}"[:220], flush=True)
        backoff = 2.0 if time.time() - t0 > 120 else min(backoff * 2, 300)
        await asyncio.sleep(backoff + random.random())


async def record(path, minutes, exchanges):
    rec = Recorder(path)
    tasks = [asyncio.create_task(forever(ex, rec)) for ex in exchanges]
    feeds = [f for ex in exchanges for f in ex["feeds"]]
    try:
        t_end = time.time() + minutes * 60
        while time.time() < t_end:
            await asyncio.sleep(min(60, max(1, t_end - time.time())))
            silent = [f for f in feeds if not rec.n.get(f)]
            print(f"{time.strftime('%H:%M:%S')} {sum(rec.n.values()):,} price changes from "
                  f"{len(feeds) - len(silent)}/{len(feeds)} feeds | {max(0, t_end - time.time()) / 60:.0f} min left"
                  + (f" | nothing yet from: {', '.join(silent)}" if silent else ""), flush=True)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        rec.close()


# ------------------------------------------------------------------ analysis
class Series:
    def __init__(self):
        self.t, self.m = array.array("d"), array.array("d")

    def at(self, t):
        i = bisect.bisect_right(self.t, t) - 1
        return self.m[i] if i >= 0 else None

    def first_cross(self, t0, ref, thr, sign, t_max):
        """First time in (t0, t_max] the mid moved >= thr (fraction) from ref in direction sign."""
        i, n = bisect.bisect_right(self.t, t0), len(self.t)
        lo, hi = ref * (1 + thr), ref * (1 - thr)
        while i < n and self.t[i] <= t_max:
            if (self.m[i] >= lo) if sign > 0 else (self.m[i] <= hi):
                return self.t[i]
            i += 1
        return None


def load(path):
    series, ages, rows = {}, {}, {}
    with open(path, newline="") as f:
        rd = csv.reader(f)
        next(rd, None)
        for feed, recv, exch, bid, ask in rd:
            s = series.get(feed)
            if s is None:
                s = series[feed] = Series()
                ages[feed] = array.array("d")
                rows[feed] = 0
            t = float(recv)
            if s.t and t < s.t[-1]:
                t = s.t[-1]
            s.t.append(t)
            s.m.append((float(bid) + float(ask)) / 2.0)
            rows[feed] += 1
            if exch and rows[feed] % 10 == 0:              # every 10th is plenty for the age figures
                ages[feed].append(t - float(exch))
    return series, ages


def pct(v, q):
    v = sorted(v)
    return v[min(len(v) - 1, max(0, int(round(q * (len(v) - 1)))))]


def find_moves(s, thr, win_ms=500, cooldown_ms=3000):
    out, last, j, n = [], -1e18, 0, len(s.t)
    for i in range(n):
        t = s.t[i]
        while j < i and s.t[j + 1] <= t - win_ms:
            j += 1
        if s.t[j] > t - win_ms or t - last < cooldown_ms:
            continue
        ch = s.m[i] / s.m[j] - 1.0
        if abs(ch) >= thr:
            out.append((t, 1 if ch > 0 else -1))
            last = t
    return out


def race(series, moves, feeds, thr, win_ms=500, look_ms=3000):
    """For each move: when each feed (and REF) first showed half of it. -> {feed: [ms after REF]}, used, misses."""
    out, miss, used = {f: [] for f in feeds}, {f: 0 for f in feeds}, 0
    ref_s = series[REF]
    for t, sign in moves:
        r = t - win_ms
        ref0 = ref_s.at(r)
        if ref0 is None:
            continue
        c_ref = ref_s.first_cross(r, ref0, thr / 2, sign, r + look_ms)
        if c_ref is None:
            continue
        used += 1
        for f in feeds:
            s = series[f]
            m0 = s.at(r)
            c = s.first_cross(r, m0, thr / 2, sign, r + look_ms) if m0 else None
            if c is None:
                miss[f] += 1
            else:
                out[f].append(c - c_ref)
    return out, used, miss


def xcorr_vs_ref(series, feeds, grid_ms=5, max_lag_ms=500):
    try:
        import numpy as np
    except ImportError:
        return {}
    res = {}
    ref = series[REF]
    for f in feeds:
        s = series[f]
        t0, t1 = max(ref.t[0], s.t[0]) + 1000, min(ref.t[-1], s.t[-1])
        if t1 - t0 < 120000:
            continue
        g = np.arange(t0, t1, grid_ms)

        def grid(x):
            ts, ms = np.frombuffer(x.t, dtype=np.float64), np.frombuffer(x.m, dtype=np.float64)
            idx = np.clip(np.searchsorted(ts, g, side="right") - 1, 0, None)
            r = np.diff(np.log(ms[idx]))
            return r - r.mean()

        ra, rb = grid(ref), grid(s)
        norm = float(np.sqrt((ra * ra).sum() * (rb * rb).sum())) or 1.0
        n, best, c0 = len(ra), None, 0.0
        for k in range(-int(max_lag_ms / grid_ms), int(max_lag_ms / grid_ms) + 1):
            c = float((ra[:n - k] * rb[k:]).sum() if k >= 0 else (ra[-k:] * rb[:n + k]).sum()) / norm
            if k == 0:
                c0 = c
            if best is None or c > best[1]:
                best = (k * grid_ms, c)
        res[f] = (best, c0)
    return res


def analyze(path, thresholds=(2.0, 4.0)):
    series, ages = load(path)
    if REF not in series:
        sys.exit(f"{path} has no {REF} data; everything is measured against it.")
    known = [f for f in ALL_FEEDS if f in series] + sorted(f for f in series if f not in ALL_FEEDS)
    span = (max(s.t[-1] for s in series.values()) - min(s.t[0] for s in series.values())) / 1000
    print(f"\n=== {path}: {span / 60:.0f} minutes, {len(series)} feeds ===")
    print("\n1. Feeds")
    print(f"   {'feed':16s} {'changes/s':>9s}   data age on arrival, ms (p10 / median / p90)")
    for f in known:
        s, a = series[f], ages[f]
        age = (f"{pct(a, .1):6.0f} / {pct(a, .5):6.0f} / {pct(a, .9):6.0f}" if len(a) >= 5
               else "   (no exchange timestamp)")
        print(f"   {f:16s} {len(s.t) / span:9.1f}   {age}")
    print("   Age needs a synced clock; some exchanges stamp when they send, not when the price changed.")

    feeds = [f for f in known if f != REF and len(series[f].t) >= 50]
    thin = [f for f in known if f != REF and f not in feeds]
    print(f"\n2. Leaderboard: ms after {REF} each feed showed half of a sharp move (negative = ahead)")
    if thin:
        print(f"   too little data to rank: {', '.join(thin)}")
    for thr_bps in thresholds:
        thr = thr_bps / 1e4
        ref_moves = find_moves(series[REF], thr)
        on_ref, used_ref, miss_ref = race(series, ref_moves, feeds, thr)
        print(f"\n   moves >= {thr_bps:g} bps within 0.5 s ({used_ref} found on {REF}):")
        print(f"   {'feed':16s} {'on REF moves':>13s} {'on own moves':>13s} {'FAIR LEAD':>10s} "
              f"{'ahead of REF':>13s} {'missed':>7s}")
        table = []
        for f in feeds:
            own_moves = find_moves(series[f], thr)
            on_own, used_own, _ = race(series, own_moves, [f], thr)
            a, b = on_ref[f], on_own[f]
            ma = statistics.median(a) if len(a) >= 5 else None
            mb = statistics.median(b) if len(b) >= 5 else None
            fair = (ma + mb) / 2 if ma is not None and mb is not None else None
            ahead = 100 * sum(1 for x in a + b if x < 0) / len(a + b) if a + b else None
            missed = 100 * miss_ref[f] / used_ref if used_ref else 0
            table.append((fair if fair is not None else 1e9, f, ma, mb, fair, ahead, missed, len(b)))
        table.sort()
        for _, f, ma, mb, fair, ahead, missed, nb in table:
            fmt = lambda x: f"{x:+8.0f} ms" if x is not None else "       n/a"  # noqa: E731
            print(f"   {f:16s} {fmt(ma):>13s} {fmt(mb):>13s} {fmt(fair):>10s} "
                  f"{(f'{ahead:5.0f}%' if ahead is not None else 'n/a'):>13s} {missed:6.0f}%")
    print(f"\n   FAIR LEAD averages the two columns, which cancels the bias of picking moves on one side.\n"
          f"   Compare any two feeds by subtracting: a feed 40 ms lower is about 40 ms ahead of the other.\n"
          f"   'missed' = share of {REF}'s moves the feed never showed within 3 s. Feeds that send a price\n"
          f"   only every ~100 ms, or only on trades (Coinbase), look later than their real speed.")

    print("\n   (computing cross-correlations, this can take a minute)", flush=True)
    xc = xcorr_vs_ref(series, feeds)
    if xc:
        print(f"\n3. Cross-correlation of 5 ms returns against {REF} (positive = the feed moves after it)")
        for f, ((lag, c), c0) in sorted(xc.items(), key=lambda kv: kv[1][0][0]):
            print(f"   {f:16s} best lag {lag:+5.0f} ms   correlation {c:.3f} (at 0 ms {c0:.3f})")
        print("   Low correlation (under ~0.05) means the lag there is not reliable.")
    else:
        print("\n3. Cross-correlation skipped (needs numpy and at least 2 minutes of overlap)")

    print(f"\nWhat would be worth using: a feed whose FAIR LEAD is clearly negative (say -30 ms or better) at\n"
          f"both thresholds, ahead in well over half the moves, and missing few of them.")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--minutes", type=float, default=60, help="how long to record (default 60)")
    ap.add_argument("--feeds", help="comma-separated feed names to record (default: all; see --list)")
    ap.add_argument("--analyze", metavar="CSV", help="only analyse an existing recording")
    ap.add_argument("--list", action="store_true", help="list the feeds and exit")
    p = ap.parse_args()
    if p.list:
        for ex in EXCHANGES:
            print(f"{', '.join(ex['feeds']):32s} {ex['url'] if isinstance(ex['url'], str) else '(KuCoin token)'}")
        return
    if p.analyze:
        analyze(p.analyze)
        return
    want = set(f.strip() for f in p.feeds.split(",")) if p.feeds else set(ALL_FEEDS)
    bad = want - set(ALL_FEEDS)
    if bad or REF not in want:
        sys.exit(f"--feeds must include {REF}; unknown: {', '.join(sorted(bad)) or 'none'} (see --list)")
    exchanges = [ex for ex in EXCHANGES if want & set(ex["feeds"])]
    path = time.strftime("feedrace_%Y%m%d_%H%M%S.csv")
    print(f"Recording {len(exchanges)} connections ({sum(len(ex['feeds']) for ex in exchanges)} feeds) for "
          f"{p.minutes:g} min into {path}. Ctrl+C stops early and still analyses.")
    try:
        asyncio.run(record(path, p.minutes, exchanges))
    except KeyboardInterrupt:
        print("\nStopped early.")
    if os.path.getsize(path) > 100:
        analyze(path)


if __name__ == "__main__":
    main()
