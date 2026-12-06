#!/usr/bin/env python3
"""
bench_py.py: the Python side of the C++ vs Python benchmark. It runs bot7.py's own Bot unchanged
(bot7.py is imported, not edited).

  replay a capture written by the C++ bot (same inputs, same timestamps; times each input):
      python bench_py.py replay cap.tsv
  live dry run of bot7 with a per-message latency log, for the side-by-side race:
      python bench_py.py live --minutes 30 --lat-log lat_py.csv

Run it from ~/polylag (where bot7.py is).
"""
import argparse
import asyncio
import json
import math
import os
import signal
import statistics
import sys
import time
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, os.getcwd())
import bot7  # noqa: E402


def dry_params(summary_s):
    """bot7.main()'s dry-run defaults (no --live), as a namespace."""
    return SimpleNamespace(
        replay=None, live=False, live_check=False, env_file=".env",
        cap=25, max_shares=round(25 / 0.40, 2), max_window_usd=1e9, max_day_usd=1e12, max_day_loss=1e12,
        max_orders_per_min=10 ** 6, min_jump=0.04, lookback_ms=500, min_edge=0.018, min_tau=45, min_px=0.08,
        max_px=0.92, max_spread=0.10, max_close_spread=0.06, skip_start_s=3.0, min_avail_usd=5.0,
        max_price_drop=0.02, cooldown_s=1.0, assumed_latency=300, hedge_s=5.0, early_lock_min=0.03,
        entry_slip=0.0, entry_type="fok", hedge_slip=0.01, hedge_tries=20, mtm_s=5.0, summary_s=summary_s,
        stale_ms=3000, bankroll=None, max_feed_gap_ms=150, max_feed_late_ms=100, max_book_age_ms=500,
        no_feed_guard=False, max_order_failures=8, reconcile_s=20, stop_file="STOP", quiet=True)


def window_from_gamma(start, body):
    """bot7.fetch_market's parsing of the Gamma reply."""
    ev = json.loads(body)
    if not ev:
        return None
    mk = ev[0]["markets"][0]
    toks, outs = bot7.jl(mk["clobTokenIds"]), bot7.jl(mk["outcomes"])
    if sorted(outs) != ["Down", "Up"] or len(toks) != 2:
        return None
    fs = mk.get("feeSchedule") or {}
    meta = bot7.jl(ev[0].get("eventMetadata") or mk.get("eventMetadata") or {})
    ptb = meta.get("priceToBeat") if isinstance(meta, dict) else None
    return bot7.Window(start, dict(zip(outs, toks)), f"btc-updown-5m-{start}",
                       min_size=float(mk.get("orderMinSize") or 0),
                       tick=str(max(float(mk.get("orderPriceMinTickSize") or 0.01), 0.01)),
                       fee_rate=float(fs.get("rate", 0.07)) if mk.get("feesEnabled", True) else 0.0,
                       neg_risk=bool(mk.get("negRisk", False)), ptb=float(ptb) if ptb else None)


def stat_line(name, ns):
    if not ns:
        return f"   {name:28s} {0:10d}"
    s = sorted(ns)
    p = lambda q: s[min(len(s) - 1, int(round(q * (len(s) - 1))))] / 1e3  # noqa: E731
    return (f"   {name:28s} {len(s):10d} {sum(s) / len(s) / 1e3:10.2f} {p(0.5):10.2f} {p(0.99):10.2f} "
            f"{s[-1] / 1e3:10.2f}")


# ------------------------------------------------------------------ replay
def replay(path):
    bot = bot7.Bot(dry_params(1800), executor=None, out_dir=Path("bot_runs") / ("pyreplay7_" + Path(path).name),
                   quiet=True)
    windows, invs, last = {}, {}, None
    ns = {k: [] for k in "BPCTWO"}
    last_t = 0.0
    t_all = time.perf_counter()
    n = 0
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            n += 1
            k, rest = line[0], line[2:]
            fld = rest.split("\t")
            t0 = time.perf_counter_ns()
            if k == "T":
                last_t = float(fld[0])
                bot.tick(last_t)
            elif k == "B":                                     # bot7.feed_binance
                m = json.loads(fld[2])
                top = (m.get("b"), m.get("a"))
                bot.note_binance(float(fld[0]), m.get("E"))
                if top != last:
                    last = top
                    bot.on_binance(float(fld[1]), float(top[0]), float(top[1]))
            elif k == "C":                                     # bot7.feed_chainlink
                m = json.loads(fld[1])
                topic = m.get("topic") or ""
                kind = "twap" if "twap" in topic else "spot" if topic == "crypto_prices_chainlink" else None
                if kind:
                    pl = m.get("payload") or {}
                    for x in (pl["data"] if isinstance(pl.get("data"), list) else [pl]):
                        v = x.get("full_accuracy_value") or x.get("value") or x.get("price")
                        if v is None:
                            continue
                        v = float(v)
                        v = v / 1e18 if v > 1e12 else v
                        bot.on_chainlink(float(fld[0]), x.get("timestamp"), kind, v)
            elif k == "W":
                start = int(fld[1])
                w = window_from_gamma(start, fld[2])
                if w:
                    bot.on_window(w)
                    windows[start] = bot.windows[start]
                    invs[start] = {tok: out for out, tok in w.tokens.items()}
            elif k == "P":                                     # bot7.window_feed's message loop
                start = int(fld[0])
                w, inv, raw = windows.get(start), invs.get(start), fld[3]
                if w is not None:
                    w.feed_t = float(fld[1])
                    if not ('"last_trade_price"' in raw and '"price_change"' not in raw and '"book"' not in raw):
                        t = float(fld[2])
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
            elif k == "O":
                bot.on_outcome(int(fld[1]), fld[2])
            ns[k].append(time.perf_counter_ns() - t0)
    wall = time.perf_counter() - t_all
    bot.summary(last_t, final=True)
    print(f"\nReplayed {n:,} lines in {wall:.2f} s. Engine time per input (parse + bot7 logic, no network):")
    print(f"   {'input':28s} {'count':>10s} {'mean us':>10s} {'median us':>10s} {'p99 us':>10s} {'max us':>10s}")
    names = {"B": "Binance message", "C": "Chainlink message", "O": "outcome", "P": "Polymarket book message",
             "T": "tick (every 20 ms)", "W": "new window"}
    for k in sorted(ns):
        if ns[k]:
            print(stat_line(names[k], ns[k]))
    print(f"trades: {bot.out_path}")


# ------------------------------------------------------------------ live, with a latency log
def live(minutes, lat_path):
    lat = open(lat_path, "w", buffering=1 << 16)
    lat.write("u,E,recv_ms,proc_ns,price_change\n")
    own = {"all": [], "price": []}

    async def feed_binance_timed(bot):
        """bot7.feed_binance, plus a timestamp when each message reaches the handler and the time spent on it."""
        import websockets
        last = None
        async with websockets.connect(bot7.BINANCE_FUT_WS, ping_interval=20, max_size=2 ** 22, max_queue=4096) as ws:
            while True:
                raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
                t0 = time.perf_counter_ns()
                recv_ms = time.time() * 1000
                m = json.loads(raw)
                top = (m.get("b"), m.get("a"))
                bot.note_binance(bot7.now_ms(), m.get("E"))
                changed = top != last
                if changed:
                    last = top
                    bot.on_binance(bot7.now_ms(), float(top[0]), float(top[1]))
                d = time.perf_counter_ns() - t0
                own["all"].append(d)
                if changed:
                    own["price"].append(d)
                lat.write(f"{m.get('u')},{m.get('E')},{recv_ms:.3f},{d},{int(changed)}\n")

    bot7.feed_binance = feed_binance_timed          # run_live looks the name up when it starts the feed
    p = dry_params(60)
    p.quiet = False
    bot = bot7.Bot(p, executor=None, out_dir=Path("bot_runs") / time.strftime("pybench7_%Y%m%d_%H%M%S"))

    async def main():
        loop = asyncio.get_running_loop()
        loop.call_later(minutes * 60, os.kill, os.getpid(), signal.SIGINT)   # bot7's own clean stop
        await bot7.run_live(bot)

    print(f"Python bot7 dry run with latency log for {minutes:g} min", flush=True)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    bot.summary(bot7.now_ms(), final=True)
    lat.close()
    print("\nPython own time per Binance message (handler start -> engine done), microseconds:")
    print(f"   {'':28s} {'count':>10s} {'mean us':>10s} {'median us':>10s} {'p99 us':>10s} {'max us':>10s}")
    print(stat_line("Binance price change", own["price"]))
    print(stat_line("any Binance msg", own["all"]))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    r = sub.add_parser("replay")
    r.add_argument("capture")
    lv = sub.add_parser("live")
    lv.add_argument("--minutes", type=float, default=30)
    lv.add_argument("--lat-log", default="lat_py.csv")
    a = ap.parse_args()
    if a.mode == "replay":
        replay(a.capture)
    else:
        live(a.minutes, a.lat_log)
