#include "common/net.hpp"

#include <zlib.h>

#include <stdexcept>

namespace pl {
namespace http = beast::http;

Url parse_url(std::string_view url) {
  Url u;
  std::string_view rest = url;
  bool tls = true;
  for (std::string_view sch : {"wss://", "https://", "ws://", "http://"}) {
    if (rest.substr(0, sch.size()) == sch) {
      tls = sch == "wss://" || sch == "https://";
      rest.remove_prefix(sch.size());
      break;
    }
  }
  size_t cut = rest.find_first_of("/?");
  std::string_view hostport = rest.substr(0, cut);
  std::string_view target = cut == std::string_view::npos ? "/" : rest.substr(cut);
  size_t colon = hostport.find(':');
  u.host = std::string(hostport.substr(0, colon));
  u.port = colon == std::string_view::npos ? (tls ? "443" : "80") : std::string(hostport.substr(colon + 1));
  u.target = target[0] == '?' ? "/" + std::string(target) : std::string(target);
  return u;
}

ssl::context& tls_ctx() {
  static ssl::context ctx = [] {
    ssl::context c(ssl::context::tls_client);
    c.set_default_verify_paths();
    c.set_verify_mode(ssl::verify_peer);
    return c;
  }();
  return ctx;
}

aw<> sleep_ms(double ms) {
  asio::steady_timer t(co_await asio::this_coro::executor);
  t.expires_after(std::chrono::duration_cast<std::chrono::steady_clock::duration>(
      std::chrono::duration<double, std::milli>(std::max(0.0, ms))));
  co_await t.async_wait(use_awaitable);
}

// ------------------------------------------------------------------ compression
static bool zinflate(const char* p, size_t n, std::string& out, int window_bits) {
  z_stream zs{};
  if (inflateInit2(&zs, window_bits) != Z_OK) return false;
  zs.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(p));
  zs.avail_in = static_cast<uInt>(n);
  out.clear();
  char chunk[16384];
  int rc;
  do {
    zs.next_out = reinterpret_cast<Bytef*>(chunk);
    zs.avail_out = sizeof chunk;
    rc = inflate(&zs, Z_NO_FLUSH);
    if (rc != Z_OK && rc != Z_STREAM_END && rc != Z_BUF_ERROR) {
      inflateEnd(&zs);
      return false;
    }
    out.append(chunk, sizeof chunk - zs.avail_out);
    if (rc == Z_BUF_ERROR && zs.avail_in == 0) break;   // raw deflate without a final block: all of it read
  } while (rc != Z_STREAM_END);
  inflateEnd(&zs);
  return true;
}
bool gunzip(const char* p, size_t n, std::string& out) { return zinflate(p, n, out, 16 + MAX_WBITS); }
bool inflate_raw(const char* p, size_t n, std::string& out) { return zinflate(p, n, out, -MAX_WBITS); }

// ------------------------------------------------------------------ WebSocket
Ws::Ws(asio::any_io_executor ex) : ws_(ex, tls_ctx()) { msg_.reserve(1 << 16); }
Ws::~Ws() = default;

aw<> Ws::connect(const std::string& url, bool ws_ping, std::chrono::seconds idle_timeout, bool deflate) {
  Url u = parse_url(url);
  tcp::resolver res(co_await asio::this_coro::executor);
  auto eps = co_await res.async_resolve(u.host, u.port, use_awaitable);
  auto& low = beast::get_lowest_layer(ws_);
  low.expires_after(15s);
  co_await low.async_connect(eps, use_awaitable);
  low.socket().set_option(tcp::no_delay(true));
  if (!SSL_set_tlsext_host_name(ws_.next_layer().native_handle(), u.host.c_str()))
    throw std::runtime_error("could not set TLS server name");
  ws_.next_layer().set_verify_callback(ssl::host_name_verification(u.host));
  co_await ws_.next_layer().async_handshake(ssl::stream_base::client, use_awaitable);
  low.expires_never();   // the websocket layer runs its own timers from here

  websocket::stream_base::timeout to{};
  to.handshake_timeout = 15s;
  to.idle_timeout = idle_timeout.count() > 0 ? std::chrono::duration_cast<websocket::stream_base::duration>(idle_timeout)
                                             : websocket::stream_base::none();
  to.keep_alive_pings = ws_ping && idle_timeout.count() > 0;
  ws_.set_option(to);
  ws_.set_option(websocket::stream_base::decorator(
      [](websocket::request_type& req) { req.set(http::field::user_agent, "polylag-cpp/1.0"); }));
  websocket::permessage_deflate pmd;
  pmd.client_enable = deflate;
  ws_.set_option(pmd);
  ws_.read_message_max(1 << 23);
  std::string host = u.host + (u.port == "443" ? "" : ":" + u.port);
  co_await ws_.async_handshake(host, u.target, use_awaitable);
  ws_.text(true);
}

void Ws::send(std::string m) {
  outq_.push_back(std::move(m));
  if (writing_) return;
  writing_ = true;
  asio::co_spawn(ws_.get_executor(), [self = shared_from_this()]() -> aw<> { co_await self->writer(); },
                 asio::detached);
}

aw<> Ws::writer() {
  try {
    while (!outq_.empty()) {
      std::string m = std::move(outq_.front());
      outq_.pop_front();
      co_await ws_.async_write(asio::buffer(m), use_awaitable);
    }
  } catch (...) {
    outq_.clear();   // the reader sees the broken connection and reconnects
  }
  writing_ = false;
}

aw<Ws::Meta> Ws::read() {
  buf_.consume(buf_.size());
  co_await ws_.async_read(buf_, use_awaitable);
  Meta m{mono_ns(), now_ms(), !ws_.got_text()};
  auto d = buf_.cdata();
  const char* p = static_cast<const char*>(d.data());
  size_t n = d.size();
  bool done = false;
  if (m.binary && n >= 2 && static_cast<unsigned char>(p[0]) == 0x1f && static_cast<unsigned char>(p[1]) == 0x8b) {
    done = gunzip(p, n, msg_);
  } else if (m.binary && n > 0 && p[0] != '{' && p[0] != '[' && p[0] != '"') {
    done = inflate_raw(p, n, msg_);
  }
  if (!done) {
    if (msg_.capacity() < n + simdjson::SIMDJSON_PADDING) msg_.reserve(2 * n + simdjson::SIMDJSON_PADDING);
    msg_.assign(p, n);
  } else if (msg_.capacity() < msg_.size() + simdjson::SIMDJSON_PADDING) {
    msg_.reserve(msg_.size() + simdjson::SIMDJSON_PADDING);
  }
  co_return m;
}

void Ws::close_now() {
  beast::error_code ec;
  beast::get_lowest_layer(ws_).socket().close(ec);
}

// ------------------------------------------------------------------ HTTPS
aw<HttpResult> https(std::string method, const std::string& url, std::chrono::seconds timeout, std::string body,
                     std::string content_type) {
  auto ex = co_await asio::this_coro::executor;
  Url u = parse_url(url);
  tcp::resolver res(ex);
  auto eps = co_await res.async_resolve(u.host, u.port, use_awaitable);
  ssl::stream<beast::tcp_stream> st(ex, tls_ctx());
  if (!SSL_set_tlsext_host_name(st.native_handle(), u.host.c_str()))
    throw std::runtime_error("could not set TLS server name");
  st.set_verify_callback(ssl::host_name_verification(u.host));
  auto& low = beast::get_lowest_layer(st);
  low.expires_after(timeout);
  co_await low.async_connect(eps, use_awaitable);
  co_await st.async_handshake(ssl::stream_base::client, use_awaitable);

  http::request<http::string_body> req{method == "POST" ? http::verb::post : http::verb::get, u.target, 11};
  req.set(http::field::host, u.host);
  req.set(http::field::user_agent, "polylag-cpp/1.0");
  req.set(http::field::accept, "application/json");
  if (!content_type.empty()) req.set(http::field::content_type, content_type);
  req.body() = std::move(body);
  req.prepare_payload();
  co_await http::async_write(st, req, use_awaitable);

  beast::flat_buffer b;
  http::response_parser<http::string_body> parser;
  parser.body_limit(64u << 20);
  co_await http::async_read(st, b, parser, use_awaitable);
  auto resp = parser.release();
  beast::error_code ec;
  low.socket().close(ec);   // no TLS close_notify round trip: the connection is not reused
  co_return HttpResult{static_cast<int>(resp.result_int()), std::move(resp.body())};
}
}  // namespace pl
