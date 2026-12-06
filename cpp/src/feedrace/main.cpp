// feedrace (C++): records the best bid/ask of many public BTC feeds side by side, as feedrace.py does.
// Same exchanges, same parsing rules, same CSV format (feed,recv_ms,exch_ms,bid,ask), so the Python
// analysis runs on its output unchanged:   python3 feedrace.py --analyze feedrace_cpp_YYYYmmdd_HHMMSS.csv
//
//   ./feedrace --minutes 60
//   ./feedrace --minutes 60 --feeds binance_fut,okx_fut,bitvavo_eur
//   ./feedrace --list
//
// No account, no keys, no orders. Each exchange has its own connection; one that fails prints why and
// retries with a growing pause without stopping the others.
#include "common/net.hpp"

#include <csignal>
#include <functional>
#include <map>
#include <set>
#include <unordered_map>

using namespace pl;
using js::el;

namespace {

const char* REF = "binance_fut";

struct Upd {
  const char* feed;   // nullptr = drop (unknown instrument)
  std::optional<double> bid, ask, exch;
};
using Out = std::vector<Upd>;
using Parser = std::function<void(el, Out&, double now)>;

struct State {
  double ping_s = 18.0;   // KuCoin tells us its ping interval with the token
};
struct Ping {
  std::function<double(State&)> every;   // seconds
  std::function<std::string()> payload;
};
struct Exchange {
  std::string name, url;
  std::function<aw<std::string>(State&)> url_fn;      // KuCoin: fetch a token first
  std::function<std::vector<std::string>()> subs;    // built at connect time (Gate stamps the time)
  Parser parse;
  std::vector<const char*> feeds;
  std::optional<Ping> ping;
  std::function<std::optional<std::string>(el)> reply;
  double delay_subs = 0;
};

std::string now_s() { return std::to_string(static_cast<long long>(now_ms() / 1000)); }
std::string hex_id(int n) {
  static const char* h = "0123456789abcdef";
  std::string s;
  for (int i = 0; i < n; ++i) s.push_back(h[static_cast<int>(rand01() * 16) & 15]);
  return s;
}
Ping every(double s, std::string payload) {
  return Ping{[s](State&) { return s; }, [payload] { return payload; }};
}
std::function<std::vector<std::string>()> fixed(std::vector<std::string> v) {
  return [v] { return v; };
}

// ------------------------------------------------------------------ parsers: message -> updates
// bid or ask may be missing when a message updates one side; the recorder keeps the other side.
Parser p_binance(const char* feed) {
  return [feed](el m, Out& o, double) {
    if (!js::get(m, "b") || !js::get(m, "a")) return;
    o.push_back({feed, js::pos_key(m, "b"), js::pos_key(m, "a"), js::ts_ms(js::first(m, {"E", "T"}))});
  };
}

void p_kucoin(el m, Out& o, double) {
  if (js::str_or(m, "type") != "message") return;
  std::string_view topic = js::str_or(m, "topic");
  auto d = js::get(m, "data");
  if (!d) return;
  if (topic.starts_with("/market/ticker:"))
    o.push_back({"kucoin_spot", js::pos_key(*d, "bestBid"), js::pos_key(*d, "bestAsk"),
                 js::ts_ms(js::first(*d, {"time", "Time"}))});
  else if (topic.starts_with("/spotMarket/level1:")) {
    auto b = js::get(*d, "bids"), a = js::get(*d, "asks");
    o.push_back({"kucoin_l1", b ? js::top_level(*b) : std::nullopt, a ? js::top_level(*a) : std::nullopt,
                 js::ts_ms(js::get(*d, "timestamp"))});
  } else if (topic.starts_with("/contractMarket/tickerV2:") || topic.starts_with("/contractMarket/ticker:"))
    o.push_back({"kucoin_fut", js::pos_key(*d, "bestBidPrice"), js::pos_key(*d, "bestAskPrice"),
                 js::ts_ms(js::get(*d, "ts"))});
}

Parser p_bybit(const char* feed) {
  return [feed](el m, Out& o, double) {
    if (!js::str_or(m, "topic").starts_with("orderbook.1.")) return;
    auto d = js::get(m, "data");
    if (!d) return;
    o.push_back({feed, js::top(js::get(*d, "b")), js::top(js::get(*d, "a")), js::ts_ms(js::first(m, {"cts", "ts"}))});
  };
}

void p_okx(el m, Out& o, double) {
  auto arg = js::get(m, "arg");
  if (!arg || js::str_or(*arg, "channel") != "bbo-tbt") return;
  std::string_view inst = js::str_or(*arg, "instId");
  const char* feed = inst == "BTC-USDT-SWAP" ? "okx_fut" : inst == "BTC-USDT" ? "okx_spot" : nullptr;
  auto data = js::get(m, "data");
  if (!feed || !data || !js::is_arr(*data)) return;
  for (el d : data->get_array())
    o.push_back({feed, js::top(js::get(d, "bids")), js::top(js::get(d, "asks")), js::ts_ms(js::get(d, "ts"))});
}

void p_coinbase(el m, Out& o, double) {
  if (js::str_or(m, "type") != "ticker") return;
  o.push_back({"coinbase_spot", js::pos_key(m, "best_bid"), js::pos_key(m, "best_ask"), js::ts_ms(js::get(m, "time"))});
}

void p_kraken(el m, Out& o, double) {
  std::string_view ty = js::str_or(m, "type");
  if (js::str_or(m, "channel") != "ticker" || (ty != "snapshot" && ty != "update")) return;
  auto data = js::get(m, "data");
  if (!data || !js::is_arr(*data)) return;
  for (el d : data->get_array())
    o.push_back({"kraken_spot", js::pos_key(d, "bid"), js::pos_key(d, "ask"), js::ts_ms(js::get(d, "timestamp"))});
}

void p_kraken_fut(el m, Out& o, double) {
  std::string_view f = js::str_or(m, "feed");
  if (f != "ticker" && f != "ticker_lite") return;
  o.push_back({"kraken_fut", js::pos_key(m, "bid"), js::pos_key(m, "ask"), js::ts_ms(js::get(m, "time"))});
}

void p_bitstamp(el m, Out& o, double) {
  if (js::str_or(m, "event") != "data" || !js::str_or(m, "channel").starts_with("order_book")) return;
  auto d = js::get(m, "data");
  if (!d) return;
  o.push_back({"bitstamp_spot", js::top(js::get(*d, "bids")), js::top(js::get(*d, "asks")),
               js::ts_ms(js::first(*d, {"microtimestamp", "timestamp"}))});
}

void p_bitfinex(el m, Out& o, double) {
  if (!js::is_arr(m) || js::size(m) < 2) return;
  el x = *js::at(m, 1);
  if (!js::is_arr(x) || js::size(x) < 4) return;
  for (size_t i = 0; i < 4; ++i) {
    auto t = js::at(x, i)->type();
    if (t != js::element_type::INT64 && t != js::element_type::UINT64 && t != js::element_type::DOUBLE) return;
  }
  o.push_back({"bitfinex_spot", js::pos(*js::at(x, 0)), js::pos(*js::at(x, 2)), std::nullopt});
}

Parser p_gate(const char* feed, std::string channel) {
  return [feed, channel](el m, Out& o, double) {
    if (js::str_or(m, "channel") != channel || js::str_or(m, "event") != "update") return;
    auto r = js::get(m, "result");
    if (!r) return;
    o.push_back({feed, js::pos_key(*r, "b"), js::pos_key(*r, "a"), js::ts_ms(js::get(*r, "t"))});
  };
}

void p_mexc_fut(el m, Out& o, double) {
  if (js::str_or(m, "channel") != "push.ticker") return;
  auto d = js::get(m, "data");
  if (!d) return;
  auto ts = js::first(*d, {"timestamp"});
  o.push_back({"mexc_fut", js::pos_key(*d, "bid1"), js::pos_key(*d, "ask1"), js::ts_ms(ts ? ts : js::get(m, "ts"))});
}

Parser p_htx(const char* feed) {
  return [feed](el m, Out& o, double) {
    if (!js::str_or(m, "ch").ends_with(".bbo")) return;
    auto t = js::get(m, "tick");
    if (!t) return;
    auto side = [&](std::string_view k) -> std::optional<double> {
      auto v = js::get(*t, k);
      if (!v) return std::nullopt;
      return js::is_arr(*v) ? js::top_level(*v) : js::pos(*v);
    };
    auto ts = js::first(*t, {"quoteTime", "ts"});
    o.push_back({feed, side("bid"), side("ask"), js::ts_ms(ts ? ts : js::get(m, "ts"))});
  };
}

void p_bitget(el m, Out& o, double) {
  auto arg = js::get(m, "arg");
  if (!arg || js::str_or(*arg, "channel") != "books1") return;
  std::string_view it = js::str_or(*arg, "instType");
  const char* feed = it == "USDT-FUTURES" ? "bitget_fut" : it == "SPOT" ? "bitget_spot" : nullptr;
  auto data = js::get(m, "data");
  if (!feed || !data || !js::is_arr(*data)) return;
  for (el d : data->get_array())
    o.push_back({feed, js::top(js::get(d, "bids")), js::top(js::get(d, "asks")), js::ts_ms(js::get(d, "ts"))});
}

void p_deribit(el m, Out& o, double) {
  if (js::str_or(m, "method") != "subscription") return;
  auto pr = js::get(m, "params");
  if (!pr || !js::str_or(*pr, "channel").starts_with("quote.")) return;
  auto d = js::get(*pr, "data");
  if (!d) return;
  o.push_back({"deribit_fut", js::pos_key(*d, "best_bid_price"), js::pos_key(*d, "best_ask_price"),
               js::ts_ms(js::get(*d, "timestamp"))});
}

void p_bitmex(el m, Out& o, double) {
  if (js::str_or(m, "table") != "quote") return;
  auto data = js::get(m, "data");
  if (!data || !js::is_arr(*data)) return;
  for (el d : data->get_array())
    if (js::str_or(d, "symbol") == "XBTUSD")
      o.push_back({"bitmex_fut", js::pos_key(d, "bidPrice"), js::pos_key(d, "askPrice"), js::ts_ms(js::get(d, "timestamp"))});
}

void p_cryptocom(el m, Out& o, double) {
  auto r = js::get(m, "result");
  if (!r || js::str_or(*r, "channel") != "ticker") return;
  auto data = js::get(*r, "data");
  if (!data || !js::is_arr(*data)) return;
  for (el d : data->get_array())
    o.push_back({"cryptocom_fut", js::pos_key(d, "b"), js::pos_key(d, "k"), js::ts_ms(js::get(d, "t"))});
}

void p_hyperliquid(el m, Out& o, double) {
  if (js::str_or(m, "channel") != "bbo") return;
  auto d = js::get(m, "data");
  if (!d) return;
  std::optional<double> bid, ask;
  if (auto bbo = js::get(*d, "bbo"); bbo && js::is_arr(*bbo)) {
    if (auto b = js::at(*bbo, 0); b && js::is_obj(*b)) bid = js::pos_key(*b, "px");
    if (auto a = js::at(*bbo, 1); a && js::is_obj(*a)) ask = js::pos_key(*a, "px");
  }
  o.push_back({"hyperliquid_fut", bid, ask, js::ts_ms(js::get(*d, "time"))});
}

void p_gemini(el m, Out& o, double) {
  if (js::str_or(m, "type") != "update") return;
  std::optional<double> bid, ask;
  if (auto evs = js::get(m, "events"); evs && js::is_arr(*evs)) {
    for (el e : evs->get_array()) {
      if (js::str_or(e, "type") != "change" || !js::pos_key(e, "remaining")) continue;
      std::string_view s = js::str_or(e, "side");
      if (s == "bid") bid = js::pos_key(e, "price");
      else if (s == "ask") ask = js::pos_key(e, "price");
    }
  }
  if (!bid && !ask) return;
  o.push_back({"gemini_spot", bid, ask, js::ts_ms(js::get(m, "timestampms"))});
}

void p_bitvavo(el m, Out& o, double) {
  if (js::str_or(m, "event") != "ticker") return;
  o.push_back({"bitvavo_eur", js::pos_key(m, "bestBid"), js::pos_key(m, "bestAsk"), std::nullopt});
}

void p_upbit(el m, Out& o, double) {
  if (js::str_or(m, "type") != "orderbook") return;
  std::optional<double> bid, ask;
  if (auto u = js::get(m, "orderbook_units"); u && js::is_arr(*u) && js::size(*u) > 0) {
    el x = *js::at(*u, 0);
    bid = js::pos_key(x, "bid_price");
    ask = js::pos_key(x, "ask_price");
  }
  o.push_back({"upbit_krw", bid, ask, js::ts_ms(js::get(m, "timestamp"))});
}

void p_coinex(el m, Out& o, double) {
  if (js::str_or(m, "method") != "bbo.update") return;
  auto d = js::get(m, "data");
  if (!d) return;
  o.push_back({"coinex_fut", js::pos_key(*d, "best_bid_price"), js::pos_key(*d, "best_ask_price"),
               js::ts_ms(js::get(*d, "updated_at"))});
}

// Polymarket's relay of Chainlink BTC/USD (one price, recorded as bid = ask).
void p_chainlink(el m, Out& o, double now) {
  if (js::str_or(m, "topic") != "crypto_prices_chainlink") return;
  auto pl = js::get(m, "payload");
  if (!pl || !js::is_obj(*pl)) return;
  std::vector<el> xs;
  if (auto d = js::get(*pl, "data"); d && js::is_arr(*d))
    for (el x : d->get_array()) xs.push_back(x);
  else
    xs.push_back(*pl);
  if (xs.empty()) return;
  el x = xs.back();   // a list is history on subscribe: newest only
  auto v = js::pos(js::first(x, {"full_accuracy_value", "value", "price"}));
  if (!v) return;
  double val = *v > 1e12 ? *v / 1e18 : *v;
  auto t = js::ts_ms(js::get(x, "timestamp"));
  if (xs.size() > 1 && (!t || now - *t > 5000)) return;
  o.push_back({"poly_chainlink", val, val, t});
}

// ------------------------------------------------------------------ app-level replies
std::optional<std::string> r_htx(el m) {
  auto p = js::get(m, "ping");
  if (!p) return std::nullopt;
  return "{\"pong\":" + simdjson::minify(*p) + "}";
}
std::optional<std::string> r_cryptocom(el m) {
  if (js::str_or(m, "method") != "public/heartbeat") return std::nullopt;
  auto id = js::get(m, "id");
  return "{\"id\":" + (id ? simdjson::minify(*id) : std::string("null")) + ",\"method\":\"public/respond-heartbeat\"}";
}

std::function<aw<std::string>(State&)> kucoin_url(std::string bullet) {
  return [bullet](State& st) -> aw<std::string> {
    auto r = co_await https("POST", bullet, 10s, "", "application/json");
    simdjson::dom::parser p;
    el d;
    if (p.parse(r.body).get(d)) throw std::runtime_error("KuCoin token reply is not JSON");
    auto code = js::get(d, "code");
    std::string cs = code ? (js::str(*code) ? std::string(*js::str(*code)) : simdjson::minify(*code)) : "";
    if (cs != "200000") throw std::runtime_error("KuCoin token request refused: " + r.body.substr(0, 160));
    el data = *js::get(d, "data");
    el srv = *js::at(*js::get(data, "instanceServers"), 0);
    if (auto pi = js::get(srv, "pingInterval")) st.ping_s = js::any_num(*pi).value_or(18000) / 1000.0;
    co_return std::string(js::str_or(srv, "endpoint")) + "?token=" + std::string(js::str_or(data, "token")) +
        "&connectId=" + hex_id(32);
  };
}

Ping gate_ping(std::string ch) {
  return Ping{[](State&) { return 15.0; }, [ch] { return "{\"time\":" + now_s() + ",\"channel\":\"" + ch + "\"}"; }};
}
std::function<std::vector<std::string>()> gate_sub(std::string ch) {
  return [ch] {
    return std::vector<std::string>{"{\"time\":" + now_s() + ",\"channel\":\"" + ch +
                                    "\",\"event\":\"subscribe\",\"payload\":[\"BTC_USDT\"]}"};
  };
}

std::vector<Exchange> exchanges() {
  std::vector<Exchange> v;
  auto add = [&](Exchange e) { v.push_back(std::move(e)); };
  auto none = fixed({});
  Ping kucoin_ping{[](State& s) { return s.ping_s * 0.8; },
                   [] { return "{\"id\":\"" + std::to_string(static_cast<long long>(now_ms())) + "\",\"type\":\"ping\"}"; }};

  add({.name = "binance_fut", .url = "wss://fstream.binance.com/ws/btcusdt@bookTicker", .subs = none,
       .parse = p_binance("binance_fut"), .feeds = {"binance_fut"}});
  add({.name = "binance_spot", .url = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker", .subs = none,
       .parse = p_binance("binance_spot"), .feeds = {"binance_spot"}});
  add({.name = "kucoin_spot", .url_fn = kucoin_url("https://api.kucoin.com/api/v1/bullet-public"),
       .subs = fixed({R"({"id":"1","type":"subscribe","topic":"/market/ticker:BTC-USDT","response":true})",
                      R"({"id":"2","type":"subscribe","topic":"/spotMarket/level1:BTC-USDT","response":true})"}),
       .parse = p_kucoin, .feeds = {"kucoin_spot", "kucoin_l1"}, .ping = kucoin_ping});
  add({.name = "kucoin_fut", .url_fn = kucoin_url("https://api-futures.kucoin.com/api/v1/bullet-public"),
       .subs = fixed({R"({"id":"1","type":"subscribe","topic":"/contractMarket/tickerV2:XBTUSDTM","response":true})"}),
       .parse = p_kucoin, .feeds = {"kucoin_fut"}, .ping = kucoin_ping});
  add({.name = "bybit_fut", .url = "wss://stream.bybit.com/v5/public/linear",
       .subs = fixed({R"({"op":"subscribe","args":["orderbook.1.BTCUSDT"]})"}), .parse = p_bybit("bybit_fut"),
       .feeds = {"bybit_fut"}, .ping = every(20, R"({"op":"ping"})")});
  add({.name = "bybit_spot", .url = "wss://stream.bybit.com/v5/public/spot",
       .subs = fixed({R"({"op":"subscribe","args":["orderbook.1.BTCUSDT"]})"}), .parse = p_bybit("bybit_spot"),
       .feeds = {"bybit_spot"}, .ping = every(20, R"({"op":"ping"})")});
  add({.name = "okx", .url = "wss://ws.okx.com:8443/ws/v5/public",
       .subs = fixed({R"({"op":"subscribe","args":[{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},{"channel":"bbo-tbt","instId":"BTC-USDT"}]})"}),
       .parse = p_okx, .feeds = {"okx_fut", "okx_spot"}, .ping = every(25, "ping")});
  add({.name = "coinbase", .url = "wss://ws-feed.exchange.coinbase.com",
       .subs = fixed({R"({"type":"subscribe","product_ids":["BTC-USD"],"channels":["ticker"]})"}),
       .parse = p_coinbase, .feeds = {"coinbase_spot"}});
  add({.name = "kraken", .url = "wss://ws.kraken.com/v2",
       .subs = fixed({R"({"method":"subscribe","params":{"channel":"ticker","symbol":["BTC/USD"],"event_trigger":"bbo"}})"}),
       .parse = p_kraken, .feeds = {"kraken_spot"}, .ping = every(30, R"({"method":"ping"})")});
  add({.name = "kraken_fut", .url = "wss://futures.kraken.com/ws/v1",
       .subs = fixed({R"({"event":"subscribe","feed":"ticker","product_ids":["PF_XBTUSD"]})"}),
       .parse = p_kraken_fut, .feeds = {"kraken_fut"}});
  add({.name = "bitstamp", .url = "wss://ws.bitstamp.net",
       .subs = fixed({R"({"event":"bts:subscribe","data":{"channel":"order_book_btcusd"}})"}),
       .parse = p_bitstamp, .feeds = {"bitstamp_spot"}, .ping = every(30, R"({"event":"bts:heartbeat"})")});
  add({.name = "bitfinex", .url = "wss://api-pub.bitfinex.com/ws/2",
       .subs = fixed({R"({"event":"subscribe","channel":"ticker","symbol":"tBTCUSD"})"}),
       .parse = p_bitfinex, .feeds = {"bitfinex_spot"}});
  add({.name = "gate_fut", .url = "wss://fx-ws.gateio.ws/v4/ws/usdt", .subs = gate_sub("futures.book_ticker"),
       .parse = p_gate("gate_fut", "futures.book_ticker"), .feeds = {"gate_fut"}, .ping = gate_ping("futures.ping")});
  add({.name = "gate_spot", .url = "wss://api.gateio.ws/ws/v4/", .subs = gate_sub("spot.book_ticker"),
       .parse = p_gate("gate_spot", "spot.book_ticker"), .feeds = {"gate_spot"}, .ping = gate_ping("spot.ping")});
  add({.name = "mexc_fut", .url = "wss://contract.mexc.com/edge",
       .subs = fixed({R"({"method":"sub.ticker","param":{"symbol":"BTC_USDT"}})"}), .parse = p_mexc_fut,
       .feeds = {"mexc_fut"}, .ping = every(15, R"({"method":"ping"})")});
  add({.name = "htx_spot", .url = "wss://api.huobi.pro/ws", .subs = fixed({R"({"sub":"market.btcusdt.bbo","id":"1"})"}),
       .parse = p_htx("htx_spot"), .feeds = {"htx_spot"}, .reply = r_htx});
  add({.name = "htx_fut", .url = "wss://api.hbdm.com/linear-swap-ws",
       .subs = fixed({R"({"sub":"market.BTC-USDT.bbo","id":"1"})"}), .parse = p_htx("htx_fut"),
       .feeds = {"htx_fut"}, .reply = r_htx});
  add({.name = "bitget", .url = "wss://ws.bitget.com/v2/ws/public",
       .subs = fixed({R"({"op":"subscribe","args":[{"instType":"USDT-FUTURES","channel":"books1","instId":"BTCUSDT"},{"instType":"SPOT","channel":"books1","instId":"BTCUSDT"}]})"}),
       .parse = p_bitget, .feeds = {"bitget_fut", "bitget_spot"}, .ping = every(30, "ping")});
  add({.name = "deribit", .url = "wss://www.deribit.com/ws/api/v2",
       .subs = fixed({R"({"jsonrpc":"2.0","id":1,"method":"public/subscribe","params":{"channels":["quote.BTC-PERPETUAL"]}})"}),
       .parse = p_deribit, .feeds = {"deribit_fut"},
       .ping = every(30, R"({"jsonrpc":"2.0","id":9,"method":"public/test","params":{}})")});
  add({.name = "bitmex", .url = "wss://ws.bitmex.com/realtime?subscribe=quote:XBTUSD", .subs = none,
       .parse = p_bitmex, .feeds = {"bitmex_fut"}, .ping = every(30, "ping")});
  add({.name = "cryptocom", .url = "wss://stream.crypto.com/exchange/v1/market",
       .subs = fixed({R"({"id":1,"method":"subscribe","params":{"channels":["ticker.BTCUSD-PERP"]}})"}),
       .parse = p_cryptocom, .feeds = {"cryptocom_fut"}, .reply = r_cryptocom, .delay_subs = 1.0});
  add({.name = "hyperliquid", .url = "wss://api.hyperliquid.xyz/ws",
       .subs = fixed({R"({"method":"subscribe","subscription":{"type":"bbo","coin":"BTC"}})"}),
       .parse = p_hyperliquid, .feeds = {"hyperliquid_fut"}, .ping = every(30, R"({"method":"ping"})")});
  add({.name = "gemini", .url = "wss://api.gemini.com/v1/marketdata/BTCUSD?top_of_book=true&trades=false",
       .subs = none, .parse = p_gemini, .feeds = {"gemini_spot"}});
  add({.name = "bitvavo", .url = "wss://ws.bitvavo.com/v2/",
       .subs = fixed({R"({"action":"subscribe","channels":[{"name":"ticker","markets":["BTC-EUR"]}]})"}),
       .parse = p_bitvavo, .feeds = {"bitvavo_eur"}});
  add({.name = "upbit", .url = "wss://api.upbit.com/websocket/v1",
       .subs = [] { return std::vector<std::string>{"[{\"ticket\":\"" + hex_id(12) + "\"},{\"type\":\"orderbook\",\"codes\":[\"KRW-BTC\"]}]"}; },
       .parse = p_upbit, .feeds = {"upbit_krw"}});
  add({.name = "coinex_fut", .url = "wss://socket.coinex.com/v2/futures",
       .subs = fixed({R"({"method":"bbo.subscribe","params":{"market_list":["BTCUSDT"]},"id":1})"}),
       .parse = p_coinex, .feeds = {"coinex_fut"},
       .ping = every(30, R"({"method":"server.ping","params":{},"id":2})")});
  add({.name = "poly_chainlink", .url = "wss://ws-live-data.polymarket.com",
       .subs = fixed({R"({"action":"subscribe","subscriptions":[{"topic":"crypto_prices_chainlink","type":"*","filters":"{\"symbol\":\"btc/usd\"}"}]})"}),
       .parse = p_chainlink, .feeds = {"poly_chainlink"}, .ping = every(5, "PING")});
  return v;
}

// ------------------------------------------------------------------ recording
class Recorder {
 public:
  explicit Recorder(const std::string& path) {
    f_ = std::fopen(path.c_str(), "w");
    if (!f_) throw std::runtime_error("cannot write " + path);
    std::setvbuf(f_, nullptr, _IOFBF, 1 << 20);
    std::fputs("feed,recv_ms,exch_ms,bid,ask\n", f_);
  }
  ~Recorder() { close(); }
  void close() {
    if (f_) std::fclose(f_);
    f_ = nullptr;
  }

  void update(const char* feed, double recv, std::optional<double> bid, std::optional<double> ask,
              std::optional<double> exch) {
    msgs_[feed]++;
    auto& old = cur_[feed];
    std::pair<std::optional<double>, std::optional<double>> nw{bid ? bid : old.first, ask ? ask : old.second};
    if (nw == old || !nw.first || !nw.second || *nw.first > *nw.second * 1.01) {   // 1.01: crossed half-update
      old = nw;
      return;
    }
    old = nw;
    n_[feed]++;
    char ex[32] = "";
    if (exch) std::snprintf(ex, sizeof ex, "%.1f", *exch);
    std::fprintf(f_, "%s,%.1f,%s,%s,%s\n", feed, recv, ex, fmt_double(*nw.first).c_str(), fmt_double(*nw.second).c_str());
  }
  long changes(const std::string& feed) const {
    auto it = n_.find(feed);
    return it == n_.end() ? 0 : it->second;
  }
  long total() const {
    long s = 0;
    for (auto& [k, v] : n_) s += v;
    return s;
  }

 private:
  std::FILE* f_ = nullptr;
  std::unordered_map<std::string, std::pair<std::optional<double>, std::optional<double>>> cur_;
  std::unordered_map<std::string, long> n_, msgs_;
};

// How long our own code takes per message: frame fully read -> rows recorded.
std::map<std::string, std::vector<int64_t>> g_lat;

// Per-connection state, owned jointly by the reader and the supervisor (see run_conn in net.hpp).
struct ExConn {
  State st;
  simdjson::dom::parser parser;
  Out ups;
  bool got_price = false;
  int shown = 0;
  double t_open = now_ms();
};

aw<> run_exchange(Exchange& ex, Recorder& rec) {
  auto s = std::make_shared<ExConn>();
  std::string url = ex.url_fn ? co_await ex.url_fn(s->st) : ex.url;
  auto c = std::make_shared<Conn>();
  c->ws = std::make_shared<Ws>(co_await asio::this_coro::executor);
  co_await c->ws->connect(url, true, 40s);
  if (ex.delay_subs > 0) co_await sleep_ms(ex.delay_subs * 1000);
  for (auto& sub : ex.subs()) c->ws->send(sub);
  c->last_msg = now_ms();
  auto* lat = &g_lat[ex.name];
  Ws* ws = c->ws.get();   // the reader runs only while c (which owns the Ws) is alive

  auto on_msg = [s, ws, &ex, &rec, lat](const Ws::Meta& m, const std::string& txt) {
    if (txt == "ping" || txt == "PING") {
      ws->send("pong");
      return;
    }
    el doc;
    if (js::parse(s->parser, txt).get(doc)) return;   // not JSON ("pong" and the like)
    if (ex.reply) {
      if (auto r = ex.reply(doc)) {
        ws->send(*r);
        return;
      }
    }
    s->ups.clear();
    ex.parse(doc, s->ups, m.recv_ms);
    bool any = false;
    for (auto& u : s->ups)
      if (u.feed) {
        rec.update(u.feed, m.recv_ms, u.bid, u.ask, u.exch);
        any = true;
      }
    if (any) lat->push_back(mono_ns() - m.recv_ns);
    if (!s->ups.empty() && !s->got_price) {
      s->got_price = true;
      std::printf("[%s] receiving prices\n", ex.name.c_str());
      std::fflush(stdout);
    } else if (!s->got_price && s->shown < 2 && now_ms() - s->t_open > 3000) {
      ++s->shown;
      std::printf("[%s] no price yet; it sent: %.180s\n", ex.name.c_str(), txt.c_str());
      std::fflush(stdout);
    }
  };
  double next_ping = ex.ping ? now_ms() + ex.ping->every(s->st) * 1000 : INF;
  auto tick = [s, c, &ex, next_ping](double now) mutable {
    if (now >= next_ping) {
      c->ws->send(ex.ping->payload());
      next_ping = now + ex.ping->every(s->st) * 1000;
    }
    if (now - c->last_msg > 90000) throw std::runtime_error("nothing received for 90 s");
    return true;
  };
  co_await run_conn(c, std::move(on_msg), std::move(tick));
}

aw<> forever(Exchange& ex, Recorder& rec) {
  double backoff = 2.0;
  for (;;) {
    double t0 = now_ms();
    try {
      co_await run_exchange(ex, rec);
    } catch (const std::exception& e) {
      std::printf("[%s] disconnected: %.200s\n", ex.name.c_str(), e.what());
      std::fflush(stdout);
    }
    backoff = now_ms() - t0 > 120000 ? 2.0 : std::min(backoff * 2, 300.0);
    co_await sleep_ms((backoff + rand01()) * 1000);
  }
}

}  // namespace

int main(int argc, char** argv) {
  double minutes = 60;
  std::string feeds_arg;
  bool list = false;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--minutes" && i + 1 < argc) minutes = std::stod(argv[++i]);
    else if (a == "--feeds" && i + 1 < argc) feeds_arg = argv[++i];
    else if (a == "--list") list = true;
    else {
      std::fprintf(stderr, "usage: feedrace [--minutes N] [--feeds a,b,c] [--list]\n");
      return 2;
    }
  }
  auto all = exchanges();
  std::vector<std::string> all_feeds;
  for (auto& e : all)
    for (auto f : e.feeds) all_feeds.push_back(f);
  if (list) {
    for (auto& e : all) {
      std::string fs;
      for (auto f : e.feeds) fs += (fs.empty() ? "" : ", ") + std::string(f);
      std::printf("%-32s %s\n", fs.c_str(), e.url.empty() ? "(KuCoin token)" : e.url.c_str());
    }
    return 0;
  }
  std::set<std::string> want;
  if (feeds_arg.empty()) want.insert(all_feeds.begin(), all_feeds.end());
  else {
    size_t s = 0;
    while (s <= feeds_arg.size()) {
      size_t e = feeds_arg.find(',', s);
      std::string f = feeds_arg.substr(s, e == std::string::npos ? std::string::npos : e - s);
      if (!f.empty()) want.insert(f);
      if (e == std::string::npos) break;
      s = e + 1;
    }
  }
  std::vector<std::string> bad;
  for (auto& f : want)
    if (std::find(all_feeds.begin(), all_feeds.end(), f) == all_feeds.end()) bad.push_back(f);
  if (!bad.empty() || !want.count(REF)) {
    std::fprintf(stderr, "--feeds must include %s; unknown: %s (see --list)\n", REF, bad.empty() ? "none" : bad[0].c_str());
    return 2;
  }
  std::vector<Exchange*> chosen;
  std::vector<std::string> feeds;
  for (auto& e : all) {
    bool use = false;
    for (auto f : e.feeds) use |= want.count(f) > 0;
    if (!use) continue;
    chosen.push_back(&e);
    for (auto f : e.feeds) feeds.push_back(f);
  }

  char path[64];
  time_t now = time(nullptr);
  std::strftime(path, sizeof path, "feedrace_cpp_%Y%m%d_%H%M%S.csv", std::localtime(&now));
  Recorder rec(path);
  std::printf("Recording %zu connections (%zu feeds) for %g min into %s. Ctrl+C stops early.\n", chosen.size(),
              feeds.size(), minutes, path);
  std::fflush(stdout);

  asio::io_context ioc(1);
  for (auto* e : chosen) asio::co_spawn(ioc, forever(*e, rec), asio::detached);
  double t_end = now_ms() + minutes * 60000;
  asio::co_spawn(
      ioc,
      [&]() -> aw<> {
        while (now_ms() < t_end) {
          co_await sleep_ms(std::min(60000.0, std::max(1000.0, t_end - now_ms())));
          std::vector<std::string> silent;
          for (auto& f : feeds)
            if (!rec.changes(f)) silent.push_back(f);
          std::string s;
          for (auto& f : silent) s += (s.empty() ? "" : ", ") + f;
          std::printf("%s %s price changes from %zu/%zu feeds | %.0f min left%s%s\n", clock_hms().c_str(),
                      thousands(rec.total()).c_str(), feeds.size() - silent.size(), feeds.size(),
                      std::max(0.0, t_end - now_ms()) / 60000, silent.empty() ? "" : " | nothing yet from: ", s.c_str());
          std::fflush(stdout);
        }
        ioc.stop();
      },
      asio::detached);
  asio::signal_set sigs(ioc, SIGINT, SIGTERM);
  sigs.async_wait([&](auto, int) {
    std::printf("\nStopped early.\n");
    ioc.stop();
  });
  ioc.run();
  rec.close();

  std::printf("\nOur own processing time per message (frame read -> rows written), microseconds:\n");
  std::printf("   %-16s %9s %8s %8s %8s\n", "connection", "messages", "median", "p99", "max");
  for (auto& [name, v] : g_lat) {
    if (v.empty()) continue;
    std::printf("   %-16s %9zu %8.1f %8.1f %8.1f\n", name.c_str(), v.size(), pct(v, 0.5) / 1e3, pct(v, 0.99) / 1e3,
                static_cast<double>(*std::max_element(v.begin(), v.end())) / 1e3);
  }
  std::printf("\nAnalyse with the Python analysis (same CSV format):  python3 feedrace.py --analyze %s\n", path);
  return 0;
}
