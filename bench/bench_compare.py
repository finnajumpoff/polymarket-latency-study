#!/usr/bin/env python3
"""
bench_compare.py: compares the two bots.

  same trades on the same inputs?   python bench_compare.py trades CPP_TRADES.csv PY_TRADES.csv
  live race on Binance updates:     python bench_compare.py race lat_cpp.csv lat_py.csv
"""
import csv
import sys


def pct(v, q):
    v = sorted(v)
    return v[min(len(v) - 1, int(round(q * (len(v) - 1))))] if v else float("nan")


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def trades(cpp_path, py_path):
    def load(p):
        with open(p, newline="") as f:
            return {(round(float(r["t"]), 3), r["side"]): r for r in csv.DictReader(f)}
    a, b = load(cpp_path), load(py_path)
    keys = sorted(set(a) | set(b))
    only_a = [k for k in keys if k not in b]
    only_b = [k for k in keys if k not in a]
    diffs = []
    for k in keys:
        if k in a and k in b:
            for col in ("status", "shares", "limit", "fill_sh", "fill_px", "hedge_sh", "lock_usd", "mark_usd",
                        "settled_usd", "fair", "jump", "left"):
                x, y = a[k].get(col, ""), b[k].get(col, "")
                nx, ny = num(x), num(y)
                same = (abs(nx - ny) <= 1e-6 * max(1.0, abs(nx))) if nx is not None and ny is not None else \
                    ((x or "") == (y or "") or (nx == 0 and not y) or (ny == 0 and not x))
                if not same:
                    diffs.append((k, col, x, y))
    print(f"signals: C++ {len(a)}, Python {len(b)}, in both {len(set(a) & set(b))}")
    print(f"only in C++: {len(only_a)}   only in Python: {len(only_b)}   differing fields: {len(diffs)}")
    for k, col, x, y in diffs[:20]:
        print(f"   {k}: {col}: C++ {x!r} vs Python {y!r}")
    for k in (only_a + only_b)[:10]:
        print(f"   unmatched signal {k}")
    print("IDENTICAL" if not diffs and not only_a and not only_b else "DIFFERENT")


def race(cpp_path, py_path):
    def load(p):
        with open(p, newline="") as f:
            return {r["u"]: r for r in csv.DictReader(f) if r["u"] not in ("", "None")}
    a, b = load(cpp_path), load(py_path)
    both = [u for u in a if u in b]
    d = [float(b[u]["recv_ms"]) - float(a[u]["recv_ms"]) for u in both]
    print(f"Binance updates logged: C++ {len(a):,}, Python {len(b):,}, both {len(both):,}")
    if not d:
        return
    print("\n1. When each bot's handler got the same Binance update (Python minus C++, ms; positive = C++ first)")
    print(f"   p10 {pct(d, .1):+.2f}   p25 {pct(d, .25):+.2f}   median {pct(d, .5):+.2f}   p75 {pct(d, .75):+.2f}"
          f"   p90 {pct(d, .9):+.2f}   p99 {pct(d, .99):+.2f}")
    print(f"   C++ got it first in {100 * sum(x > 0 for x in d) / len(d):.1f}% of updates; "
          f"Python first in {100 * sum(x < 0 for x in d) / len(d):.1f}%")
    burst = [x for u, x in zip(both, d)]
    late = sorted(burst)[-max(1, len(burst) // 100):]
    print(f"   worst 1% of updates: Python behind by {min(late):.1f} to {max(late):.1f} ms")

    print("\n2. Own time per message (each bot's handler start -> engine done), microseconds")
    for label, flag in (("price change (engine runs)", "1"), ("size-only update", "0")):
        ca = [int(a[u]["proc_ns"]) / 1e3 for u in a if a[u]["price_change"] == flag]
        pb = [int(b[u]["proc_ns"]) / 1e3 for u in b if b[u]["price_change"] == flag]
        if ca and pb:
            print(f"   {label:28s} C++ median {pct(ca, .5):7.1f}  p99 {pct(ca, .99):8.1f} | "
                  f"Python median {pct(pb, .5):7.1f}  p99 {pct(pb, .99):8.1f} | "
                  f"median ratio {pct(pb, .5) / pct(ca, .5):5.0f}x")

    # Wall time from Binance's event stamp to our handler: same network path for both bots, so the
    # difference is the client library and event loop.
    ea = [float(a[u]["recv_ms"]) - float(a[u]["E"]) for u in both if num(a[u]["E"])]
    eb = [float(b[u]["recv_ms"]) - float(b[u]["E"]) for u in both if num(b[u]["E"])]
    print("\n3. Binance event time -> handler (network + client library + event loop), ms")
    print(f"   C++    median {pct(ea, .5):7.2f}  p90 {pct(ea, .9):7.2f}  p99 {pct(ea, .99):7.2f}")
    print(f"   Python median {pct(eb, .5):7.2f}  p90 {pct(eb, .9):7.2f}  p99 {pct(eb, .99):7.2f}")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "trades":
        trades(sys.argv[2], sys.argv[3])
    elif len(sys.argv) == 4 and sys.argv[1] == "race":
        race(sys.argv[2], sys.argv[3])
    else:
        sys.exit(__doc__)
