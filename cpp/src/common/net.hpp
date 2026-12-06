// TLS WebSocket and HTTPS clients on Boost.Beast, driven by C++20 coroutines on one io_context thread
// (the same single-threaded model as the Python asyncio code, so the two compare like for like).
#pragma once

#include "common/util.hpp"

#include <boost/asio.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>

#include <chrono>
#include <deque>
#include <memory>
#include <string>

namespace pl {
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace ssl = asio::ssl;
using tcp = asio::ip::tcp;
template <class T = void>
using aw = asio::awaitable<T>;
using asio::use_awaitable;
using namespace std::chrono_literals;
using namespace asio::experimental::awaitable_operators;

struct Url {
  std::string host, port, target;
};
Url parse_url(std::string_view url);   // wss://host[:port]/path?query or https://...

ssl::context& tls_ctx();                // shared client context: system CAs, peer + host name verified

// Sleep on the current coroutine's executor.
aw<> sleep_ms(double ms);

// One WebSocket connection. Not copyable; hold it in a shared_ptr (the writer coroutine keeps it alive).
class Ws : public std::enable_shared_from_this<Ws> {
 public:
  explicit Ws(asio::any_io_executor ex);
  ~Ws();

  // ws_ping: send WebSocket pings when the line is idle (the Python clients' ping_interval).
  // idle_timeout: drop the connection when nothing at all arrives for this long (0 = never).
  aw<> connect(const std::string& url, bool ws_ping = true, std::chrono::seconds idle_timeout = 30s,
               bool deflate = false);

  // Queue a text frame. Frames never interleave; safe to call from any coroutine on this executor.
  void send(std::string msg);

  struct Meta {
    int64_t recv_ns;   // monotonic, when the whole frame had been read
    double recv_ms;    // wall clock at the same moment
    bool binary;
  };
  // Wait for the next frame; the text (gunzipped or inflated if it came compressed) is in msg() until
  // the next read. msg() always has simdjson's padding behind it. Throws when the connection ends.
  aw<Meta> read();
  const std::string& msg() const { return msg_; }

  // Abort the TCP connection at once: a pending read() then throws.
  void close_now();

 private:
  aw<> writer();
  websocket::stream<ssl::stream<beast::tcp_stream>> ws_;
  beast::flat_buffer buf_;
  std::string msg_;
  std::deque<std::string> outq_;
  bool writing_ = false;
};

// ------------------------------------------------------------------ one connection: reader + supervisor
// The reader runs as its own coroutine and handles each frame the moment it arrives. The connection's main
// coroutine (supervise) wakes every 100 ms for pings, deadlines and silence checks. When it decides the
// connection is over it closes the socket and returns at once: it never waits for the reader to unwind, so
// a read stuck inside the TLS / WebSocket layers cannot stall reconnection. The reader owns everything it
// touches (shared_ptr), and once the connection is abandoned it touches nothing.
struct Conn {
  std::shared_ptr<Ws> ws;
  double last_msg = now_ms();
  bool ended = false, abandoned = false;
  std::exception_ptr err;
};

// on_msg(const Ws::Meta&, const std::string& text) may throw to end the connection.
template <class OnMsg>
aw<> read_frames(std::shared_ptr<Conn> c, OnMsg on_msg) {
  try {
    for (;;) {
      auto m = co_await c->ws->read();
      if (c->abandoned) co_return;
      c->last_msg = m.recv_ms;
      on_msg(m, c->ws->msg());
    }
  } catch (...) {
    c->err = std::current_exception();
  }
  c->ended = true;
}

// tick(now_ms) runs every period: return false to end the connection quietly, throw to end it with an error.
template <class Tick>
aw<> supervise(std::shared_ptr<Conn> c, Tick tick, double period_ms = 100) {
  for (;;) {
    co_await sleep_ms(period_ms);
    if (c->ended) {
      if (c->err) std::rethrow_exception(c->err);
      co_return;
    }
    bool keep = true;
    std::exception_ptr fail;
    try {
      keep = tick(now_ms());
    } catch (...) {
      fail = std::current_exception();
    }
    if (fail || !keep) {
      c->abandoned = true;
      c->ws->close_now();
      if (fail) std::rethrow_exception(fail);
      co_return;
    }
  }
}

// Connect, start the reader, supervise until the connection ends.
template <class OnMsg, class Tick>
aw<> run_conn(std::shared_ptr<Conn> c, OnMsg on_msg, Tick tick) {
  asio::co_spawn(co_await asio::this_coro::executor, read_frames(c, std::move(on_msg)), asio::detached);
  try {
    co_await supervise(c, std::move(tick));
  } catch (...) {
    c->abandoned = true;   // whatever ended it, the reader must not act on this connection again
    c->ws->close_now();
    throw;
  }
  c->abandoned = true;
  c->ws->close_now();
}

struct HttpResult {
  int status = 0;
  std::string body;
};
// One HTTPS request on a fresh connection (as urllib does in the Python code). Throws on network errors.
aw<HttpResult> https(std::string method, const std::string& url, std::chrono::seconds timeout = 10s,
                     std::string body = "", std::string content_type = "");

// gzip / zlib / raw-deflate decoding for exchanges that send compressed binary frames.
bool gunzip(const char* p, size_t n, std::string& out);
bool inflate_raw(const char* p, size_t n, std::string& out);
}  // namespace pl
