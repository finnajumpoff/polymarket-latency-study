// Small shared helpers: clocks, Python-compatible rounding and number parsing, JSON access, stats.
#pragma once

#include <simdjson.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <initializer_list>
#include <limits>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace pl {

inline constexpr double INF = std::numeric_limits<double>::infinity();
inline constexpr double NaN = std::numeric_limits<double>::quiet_NaN();

// Wall clock in ms (like time.time() * 1000): comparable with exchange timestamps.
inline double now_ms() {
  using namespace std::chrono;
  return duration<double, std::milli>(system_clock::now().time_since_epoch()).count();
}

// Monotonic ns: only for measuring how long our own code takes.
inline int64_t mono_ns() {
  using namespace std::chrono;
  return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}

inline double rand01() {
  static thread_local std::mt19937_64 g{std::random_device{}()};
  return std::uniform_real_distribution<double>(0.0, 1.0)(g);
}

// "HH:MM:SS.mmm" in local time, as bot7's hms().
inline std::string hms(double t_ms) {
  time_t s = static_cast<time_t>(t_ms / 1000.0);
  std::tm tm{};
  localtime_r(&s, &tm);
  char buf[32];
  int ms = static_cast<int>(std::fmod(t_ms, 1000.0));
  std::snprintf(buf, sizeof buf, "%02d:%02d:%02d.%03d", tm.tm_hour, tm.tm_min, tm.tm_sec, ms);
  return buf;
}

inline std::string clock_hms() {
  time_t s = time(nullptr);
  std::tm tm{};
  localtime_r(&s, &tm);
  char buf[16];
  std::strftime(buf, sizeof buf, "%H:%M:%S", &tm);
  return buf;
}

// Python's round(x, n): glibc printf rounds the exact binary value, as Python does.
inline double py_round(double x, int n) {
  if (!std::isfinite(x)) return x;
  char buf[64];
  std::snprintf(buf, sizeof buf, "%.*f", n, x);
  return std::strtod(buf, nullptr);
}

// Shortest text that reads back as the same double (Python's repr of a float).
inline std::string fmt_double(double v) {
  char buf[64];
  auto r = std::to_chars(buf, buf + sizeof buf, v);
  return std::string(buf, r.ptr);
}

inline std::string thousands(long long n) {
  std::string s = std::to_string(n < 0 ? -n : n), out;
  int c = 0;
  for (auto it = s.rbegin(); it != s.rend(); ++it) {
    if (c && c % 3 == 0) out.push_back(',');
    out.push_back(*it);
    ++c;
  }
  if (n < 0) out.push_back('-');
  return {out.rbegin(), out.rend()};
}

// float(x) for text: Python accepts surrounding whitespace.
inline std::optional<double> parse_double(std::string_view s) {
  while (!s.empty() && std::isspace(static_cast<unsigned char>(s.front()))) s.remove_prefix(1);
  while (!s.empty() && std::isspace(static_cast<unsigned char>(s.back()))) s.remove_suffix(1);
  if (!s.empty() && s.front() == '+') s.remove_prefix(1);
  if (s.empty()) return std::nullopt;
  double v = 0;
  auto r = std::from_chars(s.data(), s.data() + s.size(), v);
  if (r.ec != std::errc() || r.ptr != s.data() + s.size()) return std::nullopt;
  return v;
}

// ------------------------------------------------------------------ statistics
inline double median(std::vector<double> v) {
  if (v.empty()) return NaN;
  std::sort(v.begin(), v.end());
  size_t n = v.size();
  return n % 2 ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2.0;
}

inline double pstdev(const std::vector<double>& v) {
  if (v.empty()) return NaN;
  double m = 0;
  for (double x : v) m += x;
  m /= static_cast<double>(v.size());
  double ss = 0;
  for (double x : v) ss += (x - m) * (x - m);
  return std::sqrt(ss / static_cast<double>(v.size()));
}

// Nearest-rank percentile on a copy (q in 0..1).
template <class T>
inline double pct(std::vector<T> v, double q) {
  if (v.empty()) return NaN;
  std::sort(v.begin(), v.end());
  size_t i = static_cast<size_t>(std::llround(q * static_cast<double>(v.size() - 1)));
  return static_cast<double>(v[std::min(i, v.size() - 1)]);
}

// ------------------------------------------------------------------ JSON (simdjson DOM)
namespace js {
using el = simdjson::dom::element;
using simdjson::dom::element_type;

inline bool is_obj(el e) { return e.type() == element_type::OBJECT; }
inline bool is_arr(el e) { return e.type() == element_type::ARRAY; }
inline bool is_null(el e) { return e.type() == element_type::NULL_VALUE; }

inline std::optional<el> get(el e, std::string_view k) {
  if (!is_obj(e)) return std::nullopt;
  el v;
  if (e.get_object().at_key(k).get(v)) return std::nullopt;
  return v;
}

inline std::optional<el> at(el e, size_t i) {
  if (!is_arr(e)) return std::nullopt;
  el v;
  if (e.get_array().at(i).get(v)) return std::nullopt;
  return v;
}

inline size_t size(el e) {
  if (is_arr(e)) return e.get_array().size();
  if (is_obj(e)) return e.get_object().size();
  return 0;
}

inline std::optional<std::string_view> str(el e) {
  std::string_view s;
  if (e.get_string().get(s)) return std::nullopt;
  return s;
}

inline std::string_view str_or(el e, std::string_view k, std::string_view dflt = "") {
  auto v = get(e, k);
  if (!v) return dflt;
  auto s = str(*v);
  return s ? *s : dflt;
}

// Python truthiness of a JSON value (None, 0, "", false, [] and {} are falsy).
inline bool truthy(el e) {
  switch (e.type()) {
    case element_type::NULL_VALUE: return false;
    case element_type::BOOL: return e.get_bool().value_unsafe();
    case element_type::INT64: return e.get_int64().value_unsafe() != 0;
    case element_type::UINT64: return e.get_uint64().value_unsafe() != 0;
    case element_type::DOUBLE: return e.get_double().value_unsafe() != 0.0;
    case element_type::STRING: return !e.get_string().value_unsafe().empty();
    case element_type::ARRAY: return e.get_array().size() != 0;
    case element_type::OBJECT: return e.get_object().size() != 0;
    default: return false;
  }
}

// obj.get(k1) or obj.get(k2) or ...: the first truthy value.
inline std::optional<el> first(el e, std::initializer_list<std::string_view> keys) {
  for (auto k : keys) {
    auto v = get(e, k);
    if (v && truthy(*v)) return v;
  }
  return std::nullopt;
}

// float(x) of a JSON number or numeric string.
inline std::optional<double> any_num(el e) {
  switch (e.type()) {
    case element_type::INT64: return static_cast<double>(e.get_int64().value_unsafe());
    case element_type::UINT64: return static_cast<double>(e.get_uint64().value_unsafe());
    case element_type::DOUBLE: return e.get_double().value_unsafe();
    case element_type::BOOL: return e.get_bool().value_unsafe() ? 1.0 : 0.0;
    case element_type::STRING: return parse_double(e.get_string().value_unsafe());
    default: return std::nullopt;
  }
}

inline std::optional<double> num_key(el e, std::string_view k) {
  auto v = get(e, k);
  return v ? any_num(*v) : std::nullopt;
}

// The value of a key as JSON text ("" when missing).
inline std::string raw_key(el e, std::string_view k) {
  auto v = get(e, k);
  return v ? simdjson::minify(*v) : std::string();
}

// feedrace's _f: a positive, finite price (or None).
inline std::optional<double> pos(el e) {
  auto v = any_num(e);
  if (v && *v > 0 && std::isfinite(*v)) return v;
  return std::nullopt;
}
inline std::optional<double> pos(std::optional<el> e) { return e ? pos(*e) : std::nullopt; }
inline std::optional<double> pos_key(el e, std::string_view k) { return pos(get(e, k)); }

// ISO-8601 text -> epoch ms (naive times are taken as UTC).
inline std::optional<double> iso_ms(std::string_view s) {
  int Y, M, D, h, m;
  double sec;
  std::string t(s);
  for (auto& c : t)
    if (c == 'T') c = ' ';
  int used = 0;
  if (std::sscanf(t.c_str(), "%d-%d-%d %d:%d:%lf%n", &Y, &M, &D, &h, &m, &sec, &used) < 6) return std::nullopt;
  std::tm tm{};
  tm.tm_year = Y - 1900;
  tm.tm_mon = M - 1;
  tm.tm_mday = D;
  tm.tm_hour = h;
  tm.tm_min = m;
  tm.tm_sec = 0;
  double ms = static_cast<double>(timegm(&tm)) * 1000.0 + sec * 1000.0;
  std::string_view rest = std::string_view(t).substr(static_cast<size_t>(used));
  if (!rest.empty() && (rest[0] == '+' || rest[0] == '-')) {
    int oh = 0, om = 0;
    std::sscanf(std::string(rest.substr(1)).c_str(), "%d:%d", &oh, &om);
    double off = (oh * 60.0 + om) * 60000.0;
    ms += rest[0] == '+' ? -off : off;
  }
  return ms;
}

// feedrace's _ms: an exchange timestamp in s, ms, us, ns or ISO text -> ms.
inline std::optional<double> ts_ms(el e) {
  std::optional<double> v;
  if (e.type() == element_type::STRING) {
    std::string_view s = e.get_string().value_unsafe();
    if (s.empty()) return std::nullopt;
    bool numeric = true, dot = false;
    for (char c : s) {
      if (c == '.' && !dot) dot = true;
      else if (!std::isdigit(static_cast<unsigned char>(c))) numeric = false;
    }
    if (!numeric) return iso_ms(s);
    v = parse_double(s);
  } else {
    v = any_num(e);
  }
  if (!v) return std::nullopt;
  double x = *v;
  if (x > 1e17) return x / 1e6;
  if (x > 1e14) return x / 1e3;
  if (x > 1e11) return x;
  if (x > 1e8) return x * 1000.0;
  return std::nullopt;
}
inline std::optional<double> ts_ms(std::optional<el> e) { return e ? ts_ms(*e) : std::nullopt; }

// One book level ([price, size, ...] or {"px"/"price": ...}): its price unless its size is 0.
inline std::optional<double> top_level(el x) {
  if (is_obj(x)) return pos(first(x, {"px", "price"}));
  if (is_arr(x) && size(x) > 0) {
    if (size(x) > 1) {
      el sz = *at(x, 1);
      bool none_like = is_null(sz) || (sz.type() == element_type::STRING && sz.get_string().value_unsafe().empty());
      if (!pos(sz) && !none_like) return std::nullopt;  // size 0: level removed
    }
    return pos(*at(x, 0));
  }
  return std::nullopt;
}

// feedrace's _top(levels): the first level of a list.
inline std::optional<double> top(std::optional<el> levels) {
  if (!levels || !is_arr(*levels) || size(*levels) == 0) return std::nullopt;
  return top_level(*at(*levels, 0));
}

// Parse a std::string that the caller keeps padded; falls back to a copy if it is not.
inline simdjson::simdjson_result<el> parse(simdjson::dom::parser& p, const std::string& s) {
  bool padded = s.capacity() - s.size() >= simdjson::SIMDJSON_PADDING;
  return p.parse(s.data(), s.size(), !padded);   // realloc (copy) only when the padding is missing
}
}  // namespace js
}  // namespace pl
