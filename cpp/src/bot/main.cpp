// bot (C++): bot7.py's dry run on the live feeds (Binance futures, Polymarket's Chainlink relay, Polymarket
// order books per 5-minute window), plus two benchmark tools:
//   --capture FILE        also write every input message, with the timestamps the engine used, to FILE
//   --bench-replay FILE   run a capture through the engine as fast as possible and time each message
// No live orders: see README.md.
#include "bot/engine.hpp"
#include "common/net.hpp"

#include <csignal>
#include <fstream>
#include <set>
#include <unordered_map>

using namespace pl;
using js::el;

namespace {
const char* GAMMA = "https://gamma-api.polymarket.com";
const char* CLOB_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const char* RTDS_WS = "wss://ws-live-data.polymarket.com";
const char* BINANCE_FUT_WS = "wss://fstream.binance.com/ws/btcusdt@bookTicker";

using TokMap = std::unordered_map<std::string, int>;   // token id -> UP / DOWN

// ------------------------------------------------------------------ capture file
// One input per line: kind TAB fields... TAB raw message. Raw JSON never holds a literal tab or newline
// inside a string, so turning them into spaces keeps it the same JSON.
class Capture {
 public:
  explicit Capture(const std::string& path) {
    f_ = std::fopen(path.c_str(), "w");
    if (!f_) throw std::runtime_error("cannot write " + path);
    std::setvbuf(f_, nullptr, _IOFBF, 1 << 20);
  }
  ~Capture() {
    if (f_) std::fclose(f_);
  }
  void line(char kind, std::initializer_list<std::string> fields, const std::string* raw = nullptr) {
    std::fputc(kind, f_);
    for (auto& x : fields) {
      std::fputc('\t', f_);
      std::fputs(x.c_str(), f_);
    }
    if (raw) {
      std::fputc('\t', f_);
      for (char c : *raw) std::fputc(c == '\t' || c == '\n' || c == '\r' ? ' ' : c, f_);
    }
    std::fputc('\n', f_);
  }
  void flush() { std::fflush(f_); }

 private:
  std::FILE* f_ = nullptr;
};
std::unique_ptr<Capture> g_cap;
std::string num(double v) { return fmt_double(v); }

// ------------------------------------------------------------------ timing of our own code
struct Timings {
  std::vector<int64_t> bin_all, bin_price, poly, cl;   // ns from frame read to handler done
  void clear() { bin_all.clear(), bin_price.clear(), poly.clear(), cl.clear(); }
};
Timings g_win, g_total;   // since the last summary / whole run
std::FILE* g_latlog = nullptr;

std::string fmt_lat(const char* label, const std::vector<int64_t>& v) {
  if (v.empty()) return std::string(label) + " -";
  char b[160];
  std::snprintf(b, sizeof b, "%s median %.1f us, p99 %.1f us, max %.1f us (n=%zu)", label, pct(v, 0.5) / 1e3,
                pct(v, 0.99) / 1e3, static_cast<double>(*std::max_element(v.begin(), v.end())) / 1e3, v.size());
  return b;
}
std::string lat_lines(const Timings& t) {
  return "      C++ own time per message (frame read -> engine done): " + fmt_lat("Binance price change", t.bin_price) +
         " | " + fmt_lat("any Binance msg", t.bin_all) + " | " + fmt_lat("Polymarket book msg", t.poly) +
         " | " + fmt_lat("Chainlink msg", t.cl);
}

// ------------------------------------------------------------------ message handlers (live and replay)
struct BinState {
  std::string last_b, last_a;
  simdjson::dom::parser parser;
};

// bot7 feed_binance: note every message; run the engine only when the best bid/ask text changed.
// n2 is called only for a price change (live: the second now_ms(), as bot7 takes it).
template <class Clock2>
int handle_binance(Bot& bot, BinState& st, const std::string& raw, double n1, Clock2 n2, double* n2_used) {
  el m;
  if (js::parse(st.parser, raw).get(m)) return 0;
  auto b = js::get(m, "b"), a = js::get(m, "a");
  auto E = js::get(m, "E");
  std::optional<double> e_ms = E ? js::any_num(*E) : std::nullopt;
  bot.note_binance(n1, e_ms);
  if (!b || !a) return 1;
  auto bs = js::str(*b), as = js::str(*a);
  if (!bs || !as) return 1;
  if (*bs == st.last_b && *as == st.last_a) return 1;   // size-only update
  st.last_b.assign(*bs);
  st.last_a.assign(*as);
  double t2 = n2();
  if (n2_used) *n2_used = t2;
  bot.on_binance(t2, parse_double(*bs).value_or(0), parse_double(*as).value_or(0));
  return 2;
}

// bot7 feed_chainlink: spot and 60 s TWAP values; returns how many values it passed on.
int handle_chainlink(Bot& bot, simdjson::dom::parser& p, const std::string& raw, double now) {
  el m;
  if (js::parse(p, raw).get(m)) return 0;
  std::string_view topic = js::str_or(m, "topic");
  bool twap = topic.find("twap") != std::string_view::npos;
  if (!twap && topic != "crypto_prices_chainlink") return 0;
  auto pl = js::get(m, "payload");
  if (!pl || !js::is_obj(*pl)) return 0;
  std::vector<el> xs;
  if (auto d = js::get(*pl, "data"); d && js::is_arr(*d))
    for (el x : d->get_array()) xs.push_back(x);
  else
    xs.push_back(*pl);
  int n = 0;
  for (el x : xs) {
    auto v = js::first(x, {"full_accuracy_value", "value", "price"});
    if (!v) continue;
    auto val = js::any_num(*v);
    if (!val) continue;
    double value = *val > 1e12 ? *val / 1e18 : *val;
    auto ts = js::get(x, "timestamp");
    bot.on_chainlink(now, ts && !js::is_null(*ts) ? js::any_num(*ts) : std::nullopt, !twap, value);
    ++n;
  }
  return n;
}

bool is_pong(const std::string& raw) {
  size_t a = raw.find_first_not_of(" \t\r\n"), b = raw.find_last_not_of(" \t\r\n");
  if (a == std::string::npos) return true;   // empty
  std::string s = raw.substr(a, b - a + 1);
  for (auto& c : s) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  return s == "PONG";
}

// bot7 window_feed's message loop body. Returns false for messages it skipped without parsing.
bool handle_poly(Window* w, const TokMap& inv, simdjson::dom::parser& p, const std::string& raw, double feed_t, double t) {
  w->feed_t = feed_t;
  // trade prints carry no book change: skip them before parsing
  if (raw.find("\"last_trade_price\"") != std::string::npos && raw.find("\"price_change\"") == std::string::npos &&
      raw.find("\"book\"") == std::string::npos)
    return false;
  el m;
  if (js::parse(p, raw).get(m)) return false;
  std::vector<el> evs;
  if (js::is_arr(m))
    for (el e : m.get_array()) evs.push_back(e);
  else
    evs.push_back(m);
  std::vector<std::pair<double, double>> bids, asks;
  for (el e : evs) {
    std::string_view et = js::str_or(e, "event_type");
    if (et == "book") {
      auto it = inv.find(std::string(js::str_or(e, "asset_id")));
      if (it == inv.end()) continue;
      auto levels = [](std::optional<el> l, std::vector<std::pair<double, double>>& out) {
        out.clear();
        if (!l || !js::is_arr(*l)) return;
        for (el x : l->get_array()) {
          auto px = js::num_key(x, "price"), sz = js::num_key(x, "size");
          if (px && sz) out.emplace_back(*px, *sz);
        }
      };
      levels(js::get(e, "bids"), bids);
      levels(js::get(e, "asks"), asks);
      w->books[it->second].set_full(bids, asks, t);
    } else if (et == "price_change") {
      auto ch = js::get(e, "price_changes");
      if (!ch || !js::truthy(*ch)) ch = js::get(e, "changes");
      if (!ch || !js::is_arr(*ch)) continue;
      std::string_view e_aid = js::str_or(e, "asset_id");
      for (el c : ch->get_array()) {
        auto aid_el = js::get(c, "asset_id");
        std::string_view aid = aid_el && js::str(*aid_el) ? *js::str(*aid_el) : e_aid;
        auto it = inv.find(std::string(aid));
        if (it == inv.end()) continue;
        std::string side(js::str_or(c, "side"));
        for (auto& ch2 : side) ch2 = static_cast<char>(std::toupper(static_cast<unsigned char>(ch2)));
        auto px = js::num_key(c, "price"), sz = js::num_key(c, "size");
        if (!px || !sz) continue;
        w->books[it->second].apply(side == "BUY", *px, *sz, t);
      }
    }
  }
  return true;
}

// ------------------------------------------------------------------ Gamma (market metadata)
struct GammaResult {
  std::optional<Window> w;
  bool give_up = false;   // a market this bot must not trade (unexpected outcomes)
};

// A JSON value that may itself be JSON text (bot7's jl).
std::optional<el> jl(simdjson::dom::parser& p, std::optional<el> v) {
  if (!v) return std::nullopt;
  if (auto s = js::str(*v)) {
    el out;
    if (p.parse(s->data(), s->size(), true).get(out)) return std::nullopt;
    return out;
  }
  return v;
}

GammaResult window_from_gamma(int64_t start, const std::string& body) {
  simdjson::dom::parser p0, p1, p2, p3;
  el ev;
  if (p0.parse(body).get(ev) || !js::is_arr(ev) || js::size(ev) == 0) return {};
  el e0 = *js::at(ev, 0);
  auto mks = js::get(e0, "markets");
  if (!mks || !js::is_arr(*mks) || js::size(*mks) == 0) return {};
  el mk = *js::at(*mks, 0);
  auto toks = jl(p1, js::get(mk, "clobTokenIds")), outs = jl(p2, js::get(mk, "outcomes"));
  if (!toks || !outs || !js::is_arr(*toks) || !js::is_arr(*outs)) return {};
  std::vector<std::string> o, k;
  for (el x : outs->get_array()) o.emplace_back(js::str(x).value_or(""));
  for (el x : toks->get_array()) k.emplace_back(js::str(x).value_or(""));
  std::vector<std::string> so = o;
  std::sort(so.begin(), so.end());
  std::string slug = "btc-updown-5m-" + std::to_string(start);
  if (so != std::vector<std::string>{"Down", "Up"} || k.size() != 2) {
    std::printf("[poly] %s: unexpected outcomes; not trading this window\n", slug.c_str());
    return {std::nullopt, true};
  }
  Window w;
  w.start = start;
  w.end = start + WINDOW_S;
  w.slug = slug;
  for (size_t i = 0; i < 2; ++i) w.tokens[o[i] == "Up" ? UP : DOWN] = k[i];
  auto truthy_num = [&](std::string_view key, double dflt) {
    auto v = js::get(mk, key);
    return v && js::truthy(*v) ? js::any_num(*v).value_or(dflt) : dflt;
  };
  w.min_size = truthy_num("orderMinSize", 0);
  w.tick = std::max(truthy_num("orderPriceMinTickSize", 0.01), 0.01);   // whole cents are valid at either tick
  auto fees_on = js::get(mk, "feesEnabled");
  bool fees = !fees_on || js::truthy(*fees_on);
  double rate = 0.07;
  if (auto fs = js::get(mk, "feeSchedule"); fs && js::is_obj(*fs))
    if (auto r = js::get(*fs, "rate")) rate = js::any_num(*r).value_or(0.07);
  w.fee_rate = fees ? rate : 0.0;
  if (auto nr = js::get(mk, "negRisk")) w.neg_risk = js::truthy(*nr);
  auto meta_src = js::first(e0, {"eventMetadata"});
  if (!meta_src) meta_src = js::first(mk, {"eventMetadata"});
  if (auto meta = jl(p3, meta_src); meta && js::is_obj(*meta))
    if (auto ptb = js::get(*meta, "priceToBeat"); ptb && js::truthy(*ptb)) w.K = js::any_num(*ptb);
  return {std::move(w), false};
}

std::optional<std::string> winner_from_gamma(const std::string& body) {
  simdjson::dom::parser p0, p1, p2;
  el ev;
  if (p0.parse(body).get(ev) || !js::is_arr(ev) || js::size(ev) == 0) return std::nullopt;
  auto mks = js::get(*js::at(ev, 0), "markets");
  if (!mks || !js::is_arr(*mks) || js::size(*mks) == 0) return std::nullopt;
  el mk = *js::at(*mks, 0);
  auto pr = jl(p1, js::get(mk, "outcomePrices")), outs = jl(p2, js::get(mk, "outcomes"));
  if (!pr || !outs || !js::is_arr(*pr) || js::size(*pr) == 0) return std::nullopt;
  std::vector<double> prices;
  for (el x : pr->get_array()) prices.push_back(js::any_num(x).value_or(0));
  size_t i = std::max_element(prices.begin(), prices.end()) - prices.begin();
  if (prices[i] < 0.99) return std::nullopt;
  auto o = js::at(*outs, i);
  return o ? std::optional<std::string>(js::str(*o).value_or("")) : std::nullopt;
}

// ------------------------------------------------------------------ live feeds
aw<> feed_binance(Bot& bot) {
  auto c = std::make_shared<Conn>();
  c->ws = std::make_shared<Ws>(co_await asio::this_coro::executor);
  co_await c->ws->connect(BINANCE_FUT_WS, true, 30s);
  c->last_msg = now_ms();
  auto st = std::make_shared<BinState>();
  auto on_msg = [st, &bot](const Ws::Meta& m, const std::string& raw) {
    double n1 = now_ms(), n2 = NaN;
    int r = handle_binance(bot, *st, raw, n1, [] { return now_ms(); }, &n2);
    int64_t ns = mono_ns() - m.recv_ns;
    if (r) {
      g_win.bin_all.push_back(ns), g_total.bin_all.push_back(ns);
      if (r == 2) g_win.bin_price.push_back(ns), g_total.bin_price.push_back(ns);
    }
    if (g_latlog && r) {
      static simdjson::dom::parser p;   // only when logging latency per message
      el d;
      if (!js::parse(p, raw).get(d))
        std::fprintf(g_latlog, "%s,%s,%.3f,%lld,%d\n", js::raw_key(d, "u").c_str(), js::raw_key(d, "E").c_str(),
                     m.recv_ms, static_cast<long long>(ns), r == 2);
    }
    if (g_cap) g_cap->line('B', {num(n1), r == 2 ? num(n2) : std::string()}, &raw);
  };
  auto tick = [c](double now) {
    if (now - c->last_msg > 15000) throw std::runtime_error("no Binance message for 15 s");
    return true;
  };
  co_await run_conn(c, std::move(on_msg), std::move(tick));
}

struct ClState {
  simdjson::dom::parser p;
  double last_tick = now_ms();
};

aw<> feed_chainlink(Bot& bot) {
  auto c = std::make_shared<Conn>();
  c->ws = std::make_shared<Ws>(co_await asio::this_coro::executor);
  co_await c->ws->connect(RTDS_WS, false, 0s);
  c->ws->send(R"({"action":"subscribe","subscriptions":[{"topic":"crypto_prices_chainlink","type":"*","filters":"{\"symbol\":\"btc/usd\"}"},{"topic":"crypto_prices_twap_sixty","type":"*","filters":"{\"symbol\":\"btc/usd\"}"}]})");
  c->last_msg = now_ms();
  auto s = std::make_shared<ClState>();
  auto on_msg = [s, &bot](const Ws::Meta& m, const std::string& raw) {
    if (now_ms() - s->last_tick > 20000)
      throw std::runtime_error("RTDS zombie socket (>20s without Chainlink price ticks); reconnecting");
    double now = now_ms();
    int n = handle_chainlink(bot, s->p, raw, now);
    if (n > 0) {
      s->last_tick = now_ms();
      int64_t ns = mono_ns() - m.recv_ns;
      g_win.cl.push_back(ns), g_total.cl.push_back(ns);
      if (g_cap) g_cap->line('C', {num(now)}, &raw);
    }
  };
  double next_ping = now_ms() + 5000;
  auto tick = [c, s, next_ping](double now) mutable {
    if (now >= next_ping) {
      c->ws->send("PING");
      next_ping = now + 5000;
    }
    if (now - c->last_msg > 15000) throw std::runtime_error("no RTDS message for 15 s");
    // also catch a socket that still sends something but no prices (bot7 checks this on each message)
    if (now - s->last_tick > 25000) throw std::runtime_error("no Chainlink price for 25 s; reconnecting");
    return true;
  };
  co_await run_conn(c, std::move(on_msg), std::move(tick));
}

struct PolyState {
  TokMap inv;
  simdjson::dom::parser p;
};

aw<> window_feed(Bot& bot, int64_t start) {
  std::string slug = "btc-updown-5m-" + std::to_string(start);
  GammaResult g;
  std::string body;
  for (int i = 0; i < 60 && !g.w && !g.give_up; ++i) {
    try {
      auto r = co_await https("GET", std::string(GAMMA) + "/events?slug=" + slug);
      if (r.status == 200) {
        g = window_from_gamma(start, r.body);
        body = std::move(r.body);
      }
    } catch (const std::exception&) {
    }
    if (!g.w && !g.give_up) co_await sleep_ms(5000);
  }
  if (!g.w) {
    std::printf("[poly] no market for %lld\n", static_cast<long long>(start));
    co_return;
  }
  Window* w = bot.on_window(std::move(*g.w));
  if (g_cap) g_cap->line('W', {num(now_ms()), std::to_string(start)}, &body);
  TokMap inv{{w->tokens[UP], UP}, {w->tokens[DOWN], DOWN}};
  double deadline_ms = static_cast<double>(w->end + 3) * 1000;   // stop streaming right after the window closes
  auto ps = std::make_shared<PolyState>();
  ps->inv = std::move(inv);
  while (now_ms() < deadline_ms) {
    bool failed = false;
    try {
      auto c = std::make_shared<Conn>();
      c->ws = std::make_shared<Ws>(co_await asio::this_coro::executor);
      co_await c->ws->connect(CLOB_WS, false, 0s, false);
      c->ws->send("{\"assets_ids\":[\"" + w->tokens[UP] + "\",\"" + w->tokens[DOWN] + "\"],\"type\":\"market\"}");
      c->last_msg = now_ms();
      auto on_msg = [ps, w, start](const Ws::Meta& m, const std::string& raw) {
        if (is_pong(raw)) return;
        double feed_t = now_ms();
        double t = now_ms();
        if (handle_poly(w, ps->inv, ps->p, raw, feed_t, t)) {
          int64_t ns = mono_ns() - m.recv_ns;
          g_win.poly.push_back(ns), g_total.poly.push_back(ns);
        }
        if (g_cap) g_cap->line('P', {std::to_string(start), num(feed_t), num(t)}, &raw);
      };
      double last_ping = 0;
      auto tick = [c, deadline_ms, last_ping](double now) mutable {
        if (now >= deadline_ms) return false;   // window over: stop streaming
        // bot7 waits up to min(10 s, time left) for a message, sends PING on a timeout, then waits again
        if (now - std::max(c->last_msg, last_ping) >= std::max(100.0, std::min(10000.0, deadline_ms - now))) {
          c->ws->send("PING");
          last_ping = now;
        }
        return true;
      };
      co_await run_conn(c, std::move(on_msg), std::move(tick));
    } catch (const std::exception& e) {
      std::printf("[poly %lld] %.180s\n", static_cast<long long>(start), e.what());
      std::fflush(stdout);
      failed = true;
    }
    if (failed) co_await sleep_ms(500);   // (no co_await inside a catch block)
  }
  co_await sleep_ms(std::max(0.0, static_cast<double>(w->end + 60) * 1000 - now_ms()));
  for (int i = 0; i < 120; ++i) {   // results can post late: keep asking for an hour
    try {
      auto r = co_await https("GET", std::string(GAMMA) + "/events?slug=" + slug);
      if (r.status == 200)
        if (auto win = winner_from_gamma(r.body)) {
          bot.on_outcome(start, *win);
          if (g_cap) g_cap->line('O', {num(now_ms()), std::to_string(start), *win});
          co_return;
        }
    } catch (const std::exception&) {
    }
    co_await sleep_ms(30000);
  }
}

aw<> scheduler(Bot& bot) {
  std::set<int64_t> seen;
  auto ex = co_await asio::this_coro::executor;
  for (;;) {
    double now = now_ms() / 1000;
    int64_t cur = static_cast<int64_t>(now / WINDOW_S) * WINDOW_S;
    for (int64_t s : {cur, cur + WINDOW_S}) {
      if (!seen.count(s) && s - now <= 35) {   // 35 s lead keeps overlapping book streams few
        seen.insert(s);
        asio::co_spawn(ex, window_feed(bot, s), asio::detached);
      }
    }
    co_await sleep_ms(1000);
  }
}

aw<> ticker(Bot& bot) {
  for (;;) {
    int64_t t0 = mono_ns();
    double t = now_ms();
    bot.tick(t);
    if (g_cap) g_cap->line('T', {num(t)});
    co_await sleep_ms(20);
    double lag = static_cast<double>(mono_ns() - t0) / 1e6 - 20.0;   // how late the loop came back
    bot.lag_max = std::max(bot.lag_max, lag);
    bot.lag_sum += lag;
    ++bot.lag_n;
  }
}

template <class F>
aw<> forever(const char* name, F fn) {
  double backoff = 1.0;
  for (;;) {
    double t0 = now_ms();
    try {
      co_await fn();
    } catch (const std::exception& e) {
      std::printf("[%s] %.190s\n", name, e.what());
      std::fflush(stdout);
    }
    backoff = now_ms() - t0 > 60000 ? 1.0 : std::min(backoff * 2, 30.0);
    co_await sleep_ms((backoff + rand01()) * 1000);
  }
}

// ------------------------------------------------------------------ capture replay (benchmark)
std::vector<std::string_view> split_tabs(std::string_view s, size_t max_fields) {
  std::vector<std::string_view> out;
  while (out.size() + 1 < max_fields) {
    size_t i = s.find('\t');
    if (i == std::string_view::npos) break;
    out.push_back(s.substr(0, i));
    s.remove_prefix(i + 1);
  }
  out.push_back(s);
  return out;
}

int bench_replay(Bot& bot, const std::string& path) {
  std::ifstream in(path);
  if (!in) {
    std::fprintf(stderr, "cannot read %s\n", path.c_str());
    return 1;
  }
  BinState bst;
  simdjson::dom::parser pp, pc;
  std::unordered_map<int64_t, TokMap> invs;
  std::map<char, std::vector<int64_t>> ns;
  std::string line, raw;
  raw.reserve(1 << 16);
  double last_t = 0;
  long lines = 0;
  int64_t t_all = mono_ns();
  while (std::getline(in, line)) {
    if (line.empty()) continue;
    ++lines;
    char k = line[0];
    auto f = split_tabs(std::string_view(line).substr(std::min<size_t>(2, line.size())), 8);
    auto d = [&](size_t i) { return i < f.size() ? parse_double(f[i]).value_or(NaN) : NaN; };
    auto set_raw = [&](size_t i) {   // keep simdjson's padding behind the text, as the live reader does
      std::string_view s = i < f.size() ? f[i] : std::string_view();
      if (raw.capacity() < s.size() + simdjson::SIMDJSON_PADDING) raw.reserve(2 * s.size() + simdjson::SIMDJSON_PADDING);
      raw.assign(s);
    };
    int64_t t0 = mono_ns();
    if (k == 'T') {
      last_t = d(0);
      bot.tick(last_t);
    } else if (k == 'B') {
      set_raw(2);
      double n2 = d(1);
      handle_binance(bot, bst, raw, d(0), [n2] { return n2; }, nullptr);
      last_t = d(0);
    } else if (k == 'C') {
      set_raw(1);
      handle_chainlink(bot, pc, raw, d(0));
    } else if (k == 'W') {
      int64_t start = std::stoll(std::string(f[1]));
      auto g = window_from_gamma(start, std::string(f.size() > 2 ? f[2] : ""));
      if (g.w) {
        Window* w = bot.on_window(std::move(*g.w));
        invs[start] = TokMap{{w->tokens[UP], UP}, {w->tokens[DOWN], DOWN}};
      }
    } else if (k == 'P') {
      int64_t start = std::stoll(std::string(f[0]));
      auto it = bot.windows.find(start);
      if (it != bot.windows.end()) {
        set_raw(3);
        handle_poly(&it->second, invs[start], pp, raw, d(1), d(2));
      }
    } else if (k == 'O') {
      bot.on_outcome(std::stoll(std::string(f[1])), std::string(f.size() > 2 ? f[2] : ""));
    }
    ns[k].push_back(mono_ns() - t0);
  }
  double wall = static_cast<double>(mono_ns() - t_all) / 1e9;
  bot.summary(last_t, true);
  std::printf("\nReplayed %s lines in %.2f s. Engine time per input (parse + bot7 logic, no network):\n",
              thousands(lines).c_str(), wall);
  std::printf("   %-28s %10s %10s %10s %10s %10s\n", "input", "count", "mean us", "median us", "p99 us", "max us");
  const std::map<char, const char*> names{{'B', "Binance message"},  {'P', "Polymarket book message"},
                                          {'C', "Chainlink message"}, {'T', "tick (every 20 ms)"},
                                          {'W', "new window"},        {'O', "outcome"}};
  for (auto& [k, v] : ns) {
    double sum = 0;
    for (auto x : v) sum += static_cast<double>(x);
    std::printf("   %-28s %10zu %10.2f %10.2f %10.2f %10.2f\n", names.count(k) ? names.at(k) : "?", v.size(),
                sum / v.size() / 1e3, pct(v, 0.5) / 1e3, pct(v, 0.99) / 1e3,
                static_cast<double>(*std::max_element(v.begin(), v.end())) / 1e3);
  }
  return 0;
}

void usage() {
  std::fprintf(stderr,
               "usage: bot [--minutes N] [--capture FILE] [--lat-log FILE] [--bench-replay FILE] [--quiet]\n"
               "           [bot7 dry-run options: --cap --max-shares --max-window-usd --max-day-usd --max-day-loss\n"
               "            --max-orders-per-min --min-jump --lookback-ms --min-edge --min-tau --min-px --max-px\n"
               "            --max-spread --max-close-spread --skip-start-s --min-avail-usd --max-price-drop\n"
               "            --cooldown-s --assumed-latency --hedge-s --early-lock-min --entry-slip --entry-type\n"
               "            --hedge-slip --hedge-tries --mtm-s --summary-s --stale-ms --max-feed-gap-ms\n"
               "            --max-feed-late-ms --max-book-age-ms --no-feed-guard --stop-file]\n");
}
}  // namespace

int main(int argc, char** argv) {
  Params p;
  std::optional<double> cap, max_shares, summary_s, stale_ms;
  double minutes = 0;
  std::string capture, bench, latlog;
  std::map<std::string, double*> dbl{
      {"--max-window-usd", &p.max_window_usd}, {"--max-day-usd", &p.max_day_usd}, {"--max-day-loss", &p.max_day_loss},
      {"--max-orders-per-min", &p.max_orders_per_min}, {"--min-jump", &p.min_jump}, {"--lookback-ms", &p.lookback_ms},
      {"--min-edge", &p.min_edge}, {"--min-tau", &p.min_tau}, {"--min-px", &p.min_px}, {"--max-px", &p.max_px},
      {"--max-spread", &p.max_spread}, {"--max-close-spread", &p.max_close_spread}, {"--skip-start-s", &p.skip_start_s},
      {"--min-avail-usd", &p.min_avail_usd}, {"--max-price-drop", &p.max_price_drop}, {"--cooldown-s", &p.cooldown_s},
      {"--assumed-latency", &p.assumed_latency}, {"--hedge-s", &p.hedge_s}, {"--early-lock-min", &p.early_lock_min},
      {"--entry-slip", &p.entry_slip}, {"--hedge-slip", &p.hedge_slip}, {"--mtm-s", &p.mtm_s},
      {"--max-feed-gap-ms", &p.max_feed_gap_ms}, {"--max-feed-late-ms", &p.max_feed_late_ms},
      {"--max-book-age-ms", &p.max_book_age_ms}, {"--minutes", &minutes}};
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) {
        usage();
        std::exit(2);
      }
      return argv[++i];
    };
    if (dbl.count(a)) *dbl[a] = std::stod(next());
    else if (a == "--cap") cap = std::stod(next());
    else if (a == "--max-shares") max_shares = std::stod(next());
    else if (a == "--summary-s") summary_s = std::stod(next());
    else if (a == "--stale-ms") stale_ms = std::stod(next());
    else if (a == "--hedge-tries") p.hedge_tries = std::stoi(next());
    else if (a == "--entry-type") p.entry_fok = next() != "fak";
    else if (a == "--stop-file") p.stop_file = next();
    else if (a == "--no-feed-guard") p.no_feed_guard = true;
    else if (a == "--quiet") p.quiet = true;
    else if (a == "--capture") capture = next();
    else if (a == "--bench-replay") bench = next();
    else if (a == "--lat-log") latlog = next();
    else if (a == "--live" || a == "--live-check") {
      std::fprintf(stderr, "Live orders are not part of the C++ port; use bot7.py for live trading.\n");
      return 2;
    } else {
      usage();
      return 2;
    }
  }
  p.cap = cap.value_or(25);
  p.max_shares = max_shares.value_or(py_round(p.cap / 0.40, 2));
  p.summary_s = summary_s.value_or(bench.empty() ? 60 : 1800);
  p.stale_ms = stale_ms.value_or(3000);

  char stamp[32];
  time_t now = time(nullptr);
  std::strftime(stamp, sizeof stamp, "%Y%m%d_%H%M%S", std::localtime(&now));
  if (!bench.empty()) {
    std::string base = bench.substr(bench.find_last_of('/') + 1);
    std::string out = "bot_runs/creplay7_" + base;
    Bot bot(p, out);
    int rc = bench_replay(bot, bench);
    std::printf("trades: %s/trades.csv\n", out.c_str());
    return rc;
  }

  std::string out = std::string("bot_runs/cdry7_") + stamp;
  Bot bot(p, out);
  bot.extra_summary = [] {
    std::string s = lat_lines(g_win);
    g_win.clear();
    return s;
  };
  if (!capture.empty()) g_cap = std::make_unique<Capture>(capture);
  if (!latlog.empty()) {
    g_latlog = std::fopen(latlog.c_str(), "w");
    if (g_latlog) std::fputs("u,E,recv_ms,proc_ns,price_change\n", g_latlog);
  }
  std::printf("DRY RUN (C++ port of bot7, %s entry): no orders placed. cap=$%.0f, max_shares=%.1f, min_edge=%.1fc, "
              "min_avail=$%.0f, max_close_spread=%.0fc\n",
              p.entry_fok ? "FOK" : "FAK", p.cap, p.max_shares, 100 * p.min_edge, p.min_avail_usd, 100 * p.max_close_spread);
  std::printf("Warming up: needs about 2 minutes of data (volatility, basis, price to beat) before it can trade.\n");
  std::fflush(stdout);

  asio::io_context ioc(1);
  asio::co_spawn(ioc, forever("binance", [&] { return feed_binance(bot); }), asio::detached);
  asio::co_spawn(ioc, forever("chainlink", [&] { return feed_chainlink(bot); }), asio::detached);
  asio::co_spawn(ioc, scheduler(bot), asio::detached);
  asio::co_spawn(ioc, ticker(bot), asio::detached);
  if (minutes > 0)
    asio::co_spawn(ioc, [&]() -> aw<> {
      co_await sleep_ms(minutes * 60000);
      ioc.stop();
    }, asio::detached);
  asio::signal_set sigs(ioc, SIGINT, SIGTERM);
  sigs.async_wait([&](auto, int) { ioc.stop(); });
  ioc.run();

  bot.extra_summary = [] { return lat_lines(g_total); };
  bot.summary(now_ms(), true);
  if (g_cap) g_cap->flush();
  if (g_latlog) std::fclose(g_latlog);
  std::printf("trades: %s/trades.csv\n", out.c_str());
  return 0;
}
