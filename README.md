# Prediction-market latency study: Python bot and C++20 port

A study of whether a latency edge exists on Polymarket's 5-minute BTC "Up or Down" markets, and how
much of the reaction time is spent in our own code. The project has three parts:

- **`python/bot7.py`**: the trading bot (asyncio). It prices "Up" from Binance futures plus Polymarket's
  Chainlink relay, fires when that fair value jumps away from Polymarket's order book, and either trades
  live or runs a **shadow (paper) trader** that walks the real book to decide whether an order would
  have filled.
- **`python/feedrace.py`**: a recorder that subscribes to about 30 public BTC feeds on many exchanges and
  ranks which feed shows each price move first, as seen from the machine it runs on.
- **`cpp/`**: a C++20 port of the bot's decision engine and of the feed recorder, built to measure how
  much faster the same logic runs in C++ on the same live data.

> This is research code, not a product or advice. The conclusion of the study was that the edge seen on
> paper did **not** survive real-world latency and fees. Trading on Polymarket may not be permitted where
> you live, so check its terms and your local rules first.

## Results

### C++ vs Python on the same live feed

Both bots ran side by side for 30 minutes on the same machine and logged every Binance update by its
update id (`u`). `bench/bench_compare.py race` joins the two logs.

| Measure (815,198 Binance updates seen by both) | C++ | Python | Ratio |
|---|---|---|---|
| Own time per **price change** (engine runs), median | 3.8 µs | 65.5 µs | **17×** |
| Own time per price change, p99 | 35.9 µs | 3,133 µs | **87×** |
| Own time per size-only update, median | 1.3 µs | 14.4 µs | 11× |
| Binance event time → handler, median | 122 ms | 138 ms | |
| Binance event time → handler, p99 | 209 ms | 506 ms | |

- C++ had each update in hand first **93.3%** of the time: a median of 11 ms earlier, and 346 ms or more
  earlier in the worst 1% of updates. Python's tail comes from garbage collection and event-loop stalls.
- Most of the ~120 ms from Binance's event time to our handler is the network path. That is a floor
  that no language change removes.

### What the study found

- **The paper edge was a latency artifact.** A latency-adjusted shadow trader ran next to real orders.
  Most of the shadow fills came on orders that the venue answered slowly (≥600 ms), and those rarely
  filled live.
- **Feed lead-lag is real but small.** Some feeds regularly show moves a few tens of milliseconds before
  Binance futures. A fee-aware backtest priced the remaining edge below trading costs.
- **C++ cuts our own processing from tens of µs to a few µs** (above). But the decision is dominated by
  network delay and the venue's own order handling, so the faster engine alone does not create an edge.

## Repository layout

```
python/
  bot7.py          trading bot: feeds, fair value, signal, risk limits, shadow fills, live executor
  feedrace.py      multi-exchange BTC feed recorder and lead-lag analysis
cpp/
  CMakeLists.txt
  src/common/      TLS WebSocket + HTTPS on Boost.Beast (C++20 coroutines), JSON helpers, clocks
  src/bot/         bot7's engine (engine.{hpp,cpp}) and live-feed driver (main.cpp)
  src/feedrace/    the feed recorder, writing the same CSV format as feedrace.py
  README.md        port details and deliberate behaviour differences
bench/
  bench_py.py      replays a C++ capture through the Python engine for a CPU-only comparison
  bench_compare.py compares trades (same inputs) or a live race (same Binance updates)
```

## What the C++ port covers

| Python | C++ | Notes |
|---|---|---|
| `feedrace.py` recorder (27 connections, 30 feeds) | `feedrace` | Same parsers and CSV (`feed,recv_ms,exch_ms,bid,ask`); the analysis stays in Python |
| `bot7.py` engine: `Book`, `Window`, `Bot` | `cpp/src/bot/engine.*` | Ported method by method: fair value, signal, risk limits, shadow fills, FOK rule, netting, closing legs, early lock, marks, settlement |
| `bot7.py` feeds: Binance, Chainlink relay, Gamma, Polymarket books | `cpp/src/bot/main.cpp` | Same timeouts, pings, 35 s window lead, 20 ms ticker |
| `LiveExecutor` (signing and sending real orders) | **not ported** | It can only be tested with real money; `--live` exits with a message |

Design: one thread with one `io_context` and C++20 coroutines (Boost.Asio/Beast), the same
single-threaded model as Python's asyncio, so the comparison measures languages and libraries rather
than threading. JSON is parsed in place with simdjson, order books are `std::map` (best bid/ask in O(1)),
TLS verifies certificates and host names, and `TCP_NODELAY` is on.

## Running it

### Python

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

python python/feedrace.py --minutes 60          # record and rank the feeds (no account needed)
python python/bot7.py                           # dry run: shadow trades only, no orders
```

Live trading (`--live`) needs a Polymarket account and the settings in `.env.example`. Keep keys in a
`.env` file, which `.gitignore` excludes, and never on the command line.

### C++ (Linux)

```bash
sudo apt-get install -y cmake g++ libboost-dev libssl-dev zlib1g-dev libsimdjson-dev
cmake -S cpp -B cpp/build -DCMAKE_BUILD_TYPE=Release
cmake --build cpp/build -j

./cpp/build/feedrace --minutes 60
./cpp/build/bot --minutes 30 --lat-log lat_cpp.csv     # dry run plus a per-update latency log
./cpp/build/bot --capture cap.tsv                      # also record every input
./cpp/build/bot --bench-replay cap.tsv --quiet         # engine-only timing on a capture
```

If simdjson is not installed, CMake fetches it.

### Reproducing the race

Run both bots at the same time on the same machine, each writing a latency log, then compare:

```bash
python bench/bench_compare.py race lat_cpp.csv lat_py.csv
python bench/bench_compare.py trades cpp_trades.csv py_trades.csv   # same inputs -> same trades?
```

Live trades from the two bots will not match one to one, because each sees updates at slightly
different times. Use a capture replay through both engines for a strict signal-for-signal check.

## Safety

- The default is a dry run. Live orders need `--live`, keys in the environment and a funded account,
  and the bot stops at startup on a missing allowance, a $0 wallet or a mismatched wallet type.
- Risk limits (per-order cap, per-window and per-day spend, daily loss halt, order rate) and a `STOP`
  file to halt are built in.
