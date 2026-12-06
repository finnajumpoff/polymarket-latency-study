# polylag C++ port: feed race + bot7 dry run

C++20 ports of `feedrace.py` (the multi-exchange recorder) and `bot7.py` (the Polymarket latency bot,
dry-run path). They behave like the Python versions, so the two can be benchmarked against each other.

## What is ported

| Python | C++ | Notes |
|---|---|---|
| `feedrace.py` recorder (27 connections, 30 feeds) | `build/feedrace` | Same parsers, same CSV (`feed,recv_ms,exch_ms,bid,ask`). Analysis stays in Python: `python3 feedrace.py --analyze feedrace_cpp_*.csv` |
| `bot7.py` engine: `Book`, `Window`, `Bot` | `src/bot/engine.{hpp,cpp}` | Ported method by method: fair value, signal, risk limits, shadow fills, FOK rule, netting, closing legs, early lock, marks, settlement, loss halt, summary, `trades.csv` |
| `bot7.py` feeds: Binance, Chainlink relay, Gamma + Polymarket books, scheduler, ticker | `src/bot/main.cpp` | Same timeouts, PINGs, fast skip of trade prints, 35 s window lead, 20 ms ticker |
| `LiveExecutor` (signing and sending real orders) | **not ported** | It can only be tested with real money. `--live` exits with a message. Use bot7.py for live runs |
| `bot7.py --replay RUN_DIR` | not ported | Replaced by `--bench-replay`, below |

## Design

- **One thread, one `io_context`, C++20 coroutines** (Boost.Asio / Beast), the same model as Python's
  asyncio, so the comparison measures the languages and libraries, not threading.
- **simdjson** (DOM) for JSON; each connection reuses its parser, and incoming text keeps simdjson's padding
  so it is parsed in place without a copy.
- **Order books** are `std::map<double,double>`: best bid / ask are O(1) (`rbegin` / `begin`). Python
  caches them by hand in dicts.
- **TLS** verifies certificates and host names; `TCP_NODELAY` is on.
- **WebSocket compression is off** (Python's `websockets` turns permessage-deflate on by default except for
  the Polymarket book feed). Lower CPU and latency; it is a difference to remember when comparing.

## Small behaviour differences (deliberate)

- A Polymarket `price_change` entry missing its price or size is skipped. In Python the `KeyError` drops
  the rest of that message and reconnects the feed. I have not seen such a message.
- Chainlink messages: one timestamp per message instead of one `now_ms()` per value (microseconds apart).
- `trades.csv` always has every column (empty where bot7's dict had no key); floats print shortest
  round-trip (`25` instead of `25.0`).
- The websocket keep-alive differs: Beast pings when the line has been idle 15 s and drops it after 30-40 s
  of silence. Python pings every 20 s regardless. Both have the same 15 s / 90 s "no message" reconnects.

## Build (on the VM)

```bash
sudo apt-get install -y cmake libboost-dev libssl-dev libsimdjson-dev   # done once
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j2
```

## Run

```bash
./build/feedrace --minutes 60                     # all feeds; --feeds a,b,c and --list as in Python
./build/bot                                       # bot7 dry run with bot7's defaults
./build/bot --minutes 30 --capture cap.tsv --lat-log lat.csv
./build/bot --bench-replay cap.tsv --quiet        # engine-only timing on a capture
```

All of bot7's dry-run options are accepted (`--min-jump`, `--min-edge`, `--hedge-s`, `--entry-type fak`, ...).

## Benchmark hooks

- Every summary line is followed by the C++ program's **own time per message**: from the moment a frame has
  been read off the socket to the moment the engine has finished with it (Binance price changes, all Binance
  messages, Polymarket book messages, Chainlink messages): median, p99, max.
- `--lat-log FILE`: one row per Binance message: `u` (Binance update id), `E`, wall-clock arrival, our
  processing ns. Run the Python bot with the same log and join on `u` to see which process receives each
  update first, and how long each spends on it.
- `--capture FILE`: every input the engine sees (Binance, Chainlink, Gamma window metadata, Polymarket book
  messages, outcomes, 20 ms ticks) with the exact timestamps it used. About 20 MB a minute.
- `--bench-replay FILE`: feeds a capture through parsing + engine as fast as possible and prints the time
  per input type. The same capture can be replayed through bot7.py's `Bot` for a like-for-like CPU
  comparison, and both should produce the same signals (a correctness check of the port).

## Files

```
CMakeLists.txt
src/common/util.hpp     clocks, Python-compatible round/number parsing, JSON helpers, stats
src/common/net.{hpp,cpp} TLS WebSocket client (send queue, decompression) and one-shot HTTPS
src/feedrace/main.cpp   exchange table, parsers, recorder, per-exchange processing time
src/bot/engine.{hpp,cpp} bot7 engine
src/bot/main.cpp        live feeds, capture, replay benchmark, options
```
