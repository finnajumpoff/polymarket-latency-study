// bot7's engine, method by method. Each function names the Python method it ports; comments that matter
// for the logic are carried over from bot7.py.
#include "bot/engine.hpp"

#include <cstdarg>
#include <filesystem>
#include <mutex>
#include <thread>

namespace pl {
namespace {
std::string f(const char* fmt, ...) {
  char buf[1024];
  va_list ap;
  va_start(ap, fmt);
  std::vsnprintf(buf, sizeof buf, fmt, ap);
  va_end(ap);
  return buf;
}
double ncdf(double x) { return 0.5 * (1.0 + std::erf(x / std::sqrt(2.0))); }
const char* pad4(int side) { return side == UP ? "Up  " : "Down"; }   // f"{side:4s}"
std::mutex g_save_lock;
}  // namespace

// ------------------------------------------------------------------ sizing helpers (LiveExecutor statics)
double tick_up(double px, double tick) { return py_round(std::ceil(px / tick - 1e-9) * tick, 6); }

// Fewest whole shares >= want that Polymarket accepts for a FAK buy at px: at least min_sh, at least $1,
// and a dollar amount with no fraction of a cent.
int valid_shares(double want, double px, double min_sh) {
  double n = std::max({std::ceil(want - 1e-6), std::ceil(min_sh - 1e-9), std::ceil(1.0 / px - 1e-9)});
  while (std::fabs(n * px * 100 - std::nearbyint(n * px * 100)) > 1e-6) n += 1;
  return static_cast<int>(n);
}

// ------------------------------------------------------------------ Book
void Book::finish(std::optional<double> before, double now) {
  if (best_ask() != before) ask_moved = now;
  t = now;
}
void Book::set_full(const std::vector<std::pair<double, double>>& b, const std::vector<std::pair<double, double>>& a,
                    double now) {
  auto before = best_ask();
  bids.clear();
  asks.clear();
  for (auto& [px, sz] : b) bids[px] = sz;   // a repeated price keeps its last size, as the Python dict does
  for (auto& [px, sz] : a) asks[px] = sz;
  std::erase_if(bids, [](auto& kv) { return !(kv.second > 0); });
  std::erase_if(asks, [](auto& kv) { return !(kv.second > 0); });
  finish(before, now);
}
void Book::apply(bool buy, double px, double sz, double now) {
  auto before = best_ask();
  auto& side = buy ? bids : asks;
  if (sz <= 0) side.erase(px);
  else side[px] = sz;
  finish(before, now);
}
double Book::spread() const {
  auto bb = best_bid(), ba = best_ask();
  if (!bb || !ba) return INF;
  return *ba - *bb;
}
std::optional<double> Book::mid(double max_spread) const {
  auto bb = best_bid(), ba = best_ask();
  if (!bb || !ba || (*ba - *bb) > max_spread) return std::nullopt;
  return (*ba + *bb) / 2.0;
}
std::pair<double, std::optional<double>> Book::take(double limit, double shares, double already) const {
  auto ba = best_ask();
  if (!ba || *ba > limit + 1e-9 || shares <= 0) return {0.0, std::nullopt};
  double got = 0, cost = 0;
  for (auto& [px, sz] : asks) {
    if (px > limit + 1e-9 || got >= shares) break;
    double there = std::max(sz - already, 0.0);
    already = std::max(already - sz, 0.0);
    if (there <= 0) continue;
    double q = std::min(there, shares - got);
    got += q;
    cost += q * px;
  }
  return {got, got > 0 ? std::optional(cost / got) : std::nullopt};
}

// ------------------------------------------------------------------ Bot: inputs
Bot::Bot(Params p, std::string out_dir) : p_(std::move(p)) {
  if (!out_dir.empty()) {
    std::filesystem::create_directories(out_dir);
    out_path_ = out_dir + "/trades.csv";
  }
}

void Bot::log(const std::string& s) const {
  if (p_.quiet) return;
  std::fputs(s.c_str(), stdout);
  std::fputc('\n', stdout);
  std::fflush(stdout);
}

void Bot::on_binance(double t, double bid, double ask) {
  if (!(bid > 0 && ask > 0)) return;
  if (t > traffic_t_) note_binance(t);   // the live feed reports every message itself
  integrate(t);
  sample(t - 1000);
  bin_ = {t, (bid + ask) / 2.0};
  sample(t);
  evaluate(t);
}

// Called for EVERY Binance message, price change or not. If the feed went silent, or this message is much
// later than usual, a price 'jump' seen now really happened a while ago and Polymarket has already reacted:
// block signals until the lookback window has passed.
void Bot::note_binance(double now, std::optional<double> event_ms) {
  double gap = traffic_t_ > -INF ? now - traffic_t_ : 0.0;
  traffic_t_ = now;
  bin_seen_ = now;
  double late = 0.0;
  if (event_ms && *event_ms != 0) {
    double d = now - *event_ms;
    bin_age_ = d;   // true age only if this machine's clock is synced
    bin_base_ = bin_base_ ? std::min(d, *bin_base_ + 0.02) : d;
    late = d - *bin_base_;
  }
  bin_late_ = late;
  if (gap > p_.max_feed_gap_ms || late > p_.max_feed_late_ms) feed_block_until_ = now + p_.lookback_ms + 300;
}

void Bot::on_chainlink(double t, std::optional<double> ts, bool spot, double value) {
  last_cl_ms_ = t;
  if (spot) {
    cl_spot_.emplace_back(t, value);
    if (cl_spot_.size() > 600) cl_spot_.pop_front();
  } else if (ts) {
    cl_twap_.emplace_back(*ts, value);
    if (cl_twap_.size() > 600) cl_twap_.pop_front();
  }
}

Window* Bot::on_window(Window w) {
  auto [it, inserted] = windows.try_emplace(w.start, std::move(w));
  return &it->second;
}

void Bot::on_outcome(int64_t start, const std::string& winner) {
  auto it = windows.find(start);
  if (it == windows.end() || it->second.winner) return;
  Window& w = it->second;
  w.winner = winner;
  for (auto& tr : trades) {
    if (tr.window != start || !tr.filled()) continue;
    double pay = winner == side_name(tr.side) ? 1.0 : 0.0;
    double cost = *tr.fill_px + fee(*tr.fill_px, w);
    tr.hold_usd = tr.filled() * (pay - cost);
    double rest = std::max(0.0, tr.filled() - tr.hedged());
    tr.settled_usd = tr.lock_usd.value_or(0.0) + rest * (pay - cost) + tr.hedge_extra_sh.value_or(0.0) * (1.0 - pay);
  }
}

// ------------------------------------------------------------------ state
void Bot::sample(double t) {
  if (!bin_) return;
  int64_t s = static_cast<int64_t>(std::floor(t / 1000));
  if (!sec_.empty() && sec_.back().s >= s) return;
  std::optional<double> cl;
  if (!cl_spot_.empty() && t - cl_spot_.back().first < 5000) cl = cl_spot_.back().second;
  auto push_sec = [&](SecRow r) {
    sec_.push_back(r);
    if (sec_.size() > 400) sec_.pop_front();
  };
  if (!sec_.empty() && s - sec_.back().s <= 600) {
    SecRow last = sec_.back();
    for (int64_t ss = last.s + 1; ss < s; ++ss) push_sec({ss, last.b, last.cl});
  }
  push_sec({s, bin_->second, cl});
  // basis and sigma once per second (O(1) reads on millisecond ticks)
  std::vector<double> r;
  size_t n = sec_.size();
  for (size_t i = n > 60 ? n - 60 : 0; i < n; ++i)
    if (sec_[i].cl && *sec_[i].cl != 0) r.push_back(*sec_[i].cl / sec_[i].b);
  if (r.size() >= 10) {
    double val = median(r);
    cached_basis_ = val;
    last_basis_ = {val, static_cast<double>(s) * 1000.0};
  } else {
    cached_basis_.reset();
  }
  if (n >= 61) {
    std::vector<double> rets;
    size_t from = n > 301 ? n - 301 : 0;
    rets.reserve(n - from);
    for (size_t i = from + 1; i < n; ++i) rets.push_back(std::log(sec_[i].b / sec_[i - 1].b));
    double sd = pstdev(rets);
    cached_sigma_ = sd != 0 ? std::optional(sd) : std::nullopt;
  } else {
    cached_sigma_.reset();
  }
}

std::optional<double> Bot::basis(std::optional<double> t) const {
  if (cached_basis_) return cached_basis_;
  auto [val, bt] = last_basis_;
  if (val && (!t || *t - bt <= 900000)) return val;
  return std::nullopt;
}

void Bot::integrate(double t) {
  for (auto& [s, w] : windows) {
    if (!w.K || !w.lastT || !w.lastD) continue;
    double a = std::max(*w.lastT, static_cast<double>(w.end) * 1000 - 60000);
    double b = std::min(t, static_cast<double>(w.end) * 1000);
    if (b > a) w.A += *w.lastD * (b - a) / 1000.0;
    w.lastT = std::max(*w.lastT, t);
  }
}

void Bot::set_K(Window& w, double now) {
  double s = static_cast<double>(w.start) * 1000;
  std::optional<std::pair<double, double>> best;
  for (auto& c : cl_twap_)
    if (s - 3000 <= c.first && c.first <= s && (!best || c > *best)) best = c;
  if (best) {
    w.K = best->second;
  } else if (now > s + 5000) {
    double sum = 0;
    int n = 0;
    for (auto& [ts, v] : cl_spot_)
      if (s - 60000 <= ts && ts <= s) sum += v, ++n;
    if (n) {
      w.K = sum / n;
    } else if (now > s + 8000) {
      auto bas = basis(now);
      double bs = 0;
      int bn = 0;
      if (bas)
        for (auto& row : sec_)
          if (w.start - 60 <= row.s && row.s <= w.start) bs += row.b * *bas, ++bn;
      if (bn >= 15) w.K = bs / bn;
    }
  }
}

std::optional<double> Bot::fair_up(const Window& w, double t, double S) const {
  double tau = (static_cast<double>(w.end) * 1000 - t) / 1000.0;
  auto sig = sigma();
  if (tau <= 0 || !sig) return std::nullopt;
  double D = S - *w.K, mean, var;
  if (tau > 60) {
    mean = D;
    var = std::max(tau - 40.0, 1e-9);
  } else {
    mean = (w.A + D * tau) / 60.0;
    var = tau * tau * tau / 10800.0;
  }
  double sd = std::max(*sig * S * std::sqrt(var), 1e-9);
  return ncdf(mean / sd);
}

// ------------------------------------------------------------------ decisions
void Bot::evaluate(double t) {
  auto bas = basis(t);
  if (!bin_ || !bas) return;
  double S = bin_->second * *bas;
  for (auto& [start, w] : windows) {
    if (!(static_cast<double>(w.start) * 1000 <= t && t < static_cast<double>(w.end) * 1000) || !w.K) continue;
    w.lastD = S - *w.K;
    w.lastT = t;
    auto fo = fair_up(w, t, S);
    if (!fo) continue;
    double fv = *fo;
    auto mu = w.books[UP].mid(p_.max_spread), md = w.books[DOWN].mid(p_.max_spread);
    if (w.hist.empty() || t - w.hist.back().t >= 25) w.hist.push_back({t, fv, mu, md});
    if (!p_.replay && !p_.no_feed_guard) {
      if (t < feed_block_until_) continue;   // Binance feed just stalled or is running late
      double seen = std::max({w.feed_t.value_or(-INF), w.books[UP].t.value_or(-INF), w.books[DOWN].t.value_or(-INF)});
      if (t - seen > p_.max_book_age_ms) continue;   // Polymarket book feed is silent: prices are stale
    }
    while (w.hist.size() > 2 && w.hist[1].t <= t - p_.lookback_ms) w.hist.pop_front();
    const HistRow then = w.hist.front();
    if (then.t > t - p_.lookback_ms + 1 || then.t < t - p_.lookback_ms - 200) continue;
    // recent ~150 ms peak of fair_up: don't fire if Binance already reversed off its spike
    size_t hn = w.hist.size();
    double peak_up = -INF, peak_down = -INF;
    for (size_t i = hn > 6 ? hn - 6 : 0; i < hn; ++i) {
      peak_up = std::max(peak_up, w.hist[i].f);
      peak_down = std::max(peak_down, 1.0 - w.hist[i].f);
    }
    double tau = (static_cast<double>(w.end) * 1000 - t) / 1000.0;
    for (int side : {UP, DOWN}) {
      double fn = side == UP ? fv : 1.0 - fv;
      double f0 = side == UP ? then.f : 1.0 - then.f;
      auto m_then = side == UP ? then.mu : then.md;
      if (!m_then || t < static_cast<double>(w.start) * 1000 + p_.skip_start_s * 1000) continue;
      if ((side == UP ? peak_up : peak_down) - fn > 0.015) continue;   // already retraced >= 1.5c
      const Book& book = w.books[side];
      auto ask = book.best_ask();
      if (!ask || !(p_.min_px <= *ask && *ask <= p_.max_px) || tau <= p_.min_tau) continue;
      if (book.spread() > p_.max_spread) continue;   // don't enter into a broken / one-sided book
      double jump = fn - f0;
      double left = *m_then + jump - *ask - fee(*ask, w);
      if (jump < p_.min_jump || left < p_.min_edge) continue;
      if (t - w.last_fire[side] < p_.cooldown_s * 1000) continue;
      w.last_fire[side] = t;
      fire(w, side, t, *ask, book, fn, jump, left, tau);
    }
  }
}

std::optional<std::string> Bot::risk_block(Window& w, int side, double usd, double t) {
  if (halted_) return halted_;
  if (std::filesystem::exists(p_.stop_file)) return "stop file " + p_.stop_file + " present";
  std::optional<double> seen = bin_seen_ ? bin_seen_ : (bin_ ? std::optional(bin_->first) : std::nullopt);
  if (!seen || t - *seen > p_.stale_ms) return std::string("stale Binance data");
  while (!order_times_.empty() && t - order_times_.front() > 60000) order_times_.pop_front();
  if (static_cast<double>(order_times_.size()) >= p_.max_orders_per_min) return std::string("order rate limit");
  if (w.spent[side] + usd > p_.max_window_usd + 1e-9) return std::string("window limit");
  if (day_spend_ + usd > p_.max_day_usd + 1e-9) return std::string("daily spend limit");
  return std::nullopt;
}

void Bot::fire(Window& w, int side, double t, double ask, const Book& book, double fair, double jump, double left,
               double tau) {
  auto it = book.asks.find(ask);
  double avail = it == book.asks.end() ? 0.0 : it->second;
  double raw_sh = p_.cap / ask;
  if (p_.max_shares > 0) raw_sh = std::min(raw_sh, p_.max_shares);
  double shares = std::floor(raw_sh * 100) / 100;   // dry run: hundredths of a share
  Trade tr;
  tr.t = t;
  tr.window = w.start;
  tr.side = side;
  tr.tau = py_round(tau, 1);
  tr.seen_ask = ask;
  tr.avail_usd = py_round(avail * ask, 2);
  tr.fair = py_round(fair, 4);
  tr.jump = py_round(jump, 4);
  tr.left = py_round(left, 4);
  tr.shares = shares;
  tr.bin_late_ms = py_round(bin_late_, 1);
  if (bin_age_) tr.bin_age_ms = py_round(*bin_age_, 1);
  trades.push_back(std::move(tr));
  Trade& T = trades.back();
  if (shares <= 0 || shares < w.min_size || avail * ask < p_.min_avail_usd) {
    T.status = f("skip: %.2f$ at price", avail * ask);
    log(f("%s SIGNAL %s ask %.2f only $%.2f there -> skip (too small)", hms(t).c_str(), pad4(side), ask, avail * ask));
    return;
  }
  // If the trade works, the opposite side gets cheaper; below $1 for these shares, the closing order must
  // buy extra shares to meet the $1 minimum, which costs more than the edge.
  if (p_.hedge_s > 0 && shares * (1.0 - ask - std::max(0.04, left)) < 1.0 - 1e-9) {
    T.status = "skip: winning close under $1";
    log(f("%s SIGNAL %s ask %.2f -> skip (%g sh: closing a winner would be under the $1 minimum)", hms(t).c_str(),
          pad4(side), ask, shares));
    return;
  }
  double lim = entry_limit(w, ask, left);
  T.limit = lim;
  double usd = shares * lim;
  double reserve = p_.hedge_s > 0 ? shares * 1.02 : usd;
  if (auto why = risk_block(w, side, reserve, t)) {
    T.status = "blocked: " + *why;
    log(f("%s SIGNAL %s ask %.2f -> blocked (%s)", hms(t).c_str(), pad4(side), ask, why->c_str()));
    return;
  }
  order_times_.push_back(t);
  w.spent[side] += reserve;
  day_spend_ += reserve;
  T.reserve = reserve;
  T.status = "dry";
  log(f("%s SIGNAL %s ask %.2f avail $%6.2f | fair jump %+.1fc, expected edge %+.1fc, %.0fs left -> would buy "
        "%.2f sh ($%.2f",
        hms(t).c_str(), pad4(side), ask, avail * ask, 100 * jump, 100 * left, tau, shares, usd) +
      (lim > ask + 1e-9 ? f(", up to %.2f)", lim) : std::string(")")));
  push(t + p_.assumed_latency, SHADOW, &T);
  push(t + p_.assumed_latency + p_.mtm_s * 1000, MARK, &T);
}

// Highest price the entry may pay: up to --entry-slip above the ask seen, in whole ticks, while the expected
// edge at that price (fee included) stays at least --min-edge.
double Bot::entry_limit(const Window& w, double ask, double left) const {
  double tick = std::max(w.tick != 0 ? w.tick : 0.01, 0.01);
  double lim = ask;
  int n = static_cast<int>(p_.entry_slip / tick + 1e-6);
  for (int k = 1; k <= n; ++k) {
    double px = py_round(ask + k * tick, 6);
    if (px > 0.99 || left + ask + fee(ask, w) - px - fee(px, w) < p_.min_edge - 1e-9) break;
    lim = px;
  }
  return lim;
}

// Dry run: the shadow fill decides how much of the reservation was used.
void Bot::release(Window& w, Trade& tr, double got) {
  double res = tr.reserve.value_or(0.0);
  tr.reserve.reset();
  if (res <= 0) return;
  double used = tr.shares ? res * std::min(1.0, got / tr.shares) : 0.0;
  tr.reserve_used = used;
  w.spent[tr.side] = std::max(0.0, w.spent[tr.side] - res + used);
  day_spend_ = std::max(0.0, day_spend_ - res + used);
}

// If we already hold unhedged opposite-side shares in this window, pair them off at once ($1.00 payout per
// Up+Down pair) instead of paying spread + fee twice.
void Bot::net_pair_on_fill(Window& w, Trade& tr, double t) {
  if (p_.hedge_s <= 0) return;
  int side = tr.side, opp = 1 - side;
  double need = tr.filled() - tr.hedged();
  double c_new = *tr.fill_px + fee(*tr.fill_px, w);
  double paired_total = 0;
  while (need > 1e-6 && !w.open_lots[opp].empty()) {
    Trade& other = *w.open_lots[opp].front();
    double other_open = other.filled() - other.hedged();
    if (other_open <= 1e-6) {
      w.open_lots[opp].pop_front();
      continue;
    }
    double q = py_round(std::min(need, other_open), 2);
    if (q <= 0) break;
    double c_old = *other.fill_px + fee(*other.fill_px, w);
    double pair_pnl = q * (1.0 - c_old - c_new);
    // split the exact pair PnL 50/50 between the two legs so the total locked is exact
    other.hedge_sh = py_round(other.hedged() + q, 2);
    other.lock_usd = other.lock_usd.value_or(0.0) + 0.5 * pair_pnl;
    other.hedge_px = tr.fill_px;
    tr.hedge_sh = py_round(tr.hedged() + q, 2);
    tr.lock_usd = tr.lock_usd.value_or(0.0) + 0.5 * pair_pnl;
    tr.hedge_px = other.fill_px;
    need = py_round(tr.filled() - tr.hedged(), 2);
    paired_total += q;
    if (other.filled() - other.hedged() <= 1e-6) w.open_lots[opp].pop_front();
  }
  if (paired_total > 0)
    log(f("%s   %s %s: auto-netted %.2f sh against open %s (0 extra fees) -> locked $%+.2f on this leg", hms(t).c_str(),
          pad4(side), hms(tr.t).c_str(), paired_total, side_name(opp), tr.lock_usd.value_or(0.0)));
  if (tr.filled() - tr.hedged() > 1e-6) w.open_lots[side].push_back(&tr);
}

// (ok, opposite ask): rejects blown-out or disconnected opposite books.
std::pair<bool, std::optional<double>> Bot::opp_quote_sane(const Window& w, int side) const {
  const Book& ob = w.books[1 - side];
  auto ask = ob.best_ask();
  if (!ask) return {false, std::nullopt};
  if (ob.spread() > p_.max_close_spread) return {false, ask};
  // cross-book sanity: with a healthy bid bb on our side, the opposite should not cost much more than 1 - bb
  auto own_bb = w.books[side].best_bid();
  if (own_bb && w.books[side].spread() <= p_.max_spread && *ask > (1.0 - *own_bb) + p_.max_close_spread)
    return {false, ask};
  return {true, ask};
}

// (shares, uneconomic) for a closing order covering `want` shares at `limit`, sized as the live bot sizes it.
std::pair<int, bool> Bot::close_size(const Window& w, double want, double limit) const {
  int n = valid_shares(want, limit, w.min_size != 0 ? w.min_size : 5.0);
  return {n, n * (limit + fee(limit, w)) >= want - 1e-9};
}

void Bot::ride(Window& w, Trade& tr, double t, double limit) {
  if (tr.riding) return;
  tr.riding = true;
  double want = tr.filled() - tr.hedged();
  if (!p_.quiet) {
    int n = close_size(w, want, limit).first;
    log(f("%s   %s %s: shadow can't close %.2f sh (minimum order %d sh @%.2f costs more than it locks) -> rides to "
          "settlement",
          hms(t).c_str(), pad4(tr.side), hms(tr.t).c_str(), want, n, limit));
  }
}

// If Polymarket already repriced early, lock the profit right away instead of waiting 5 s.
void Bot::early_check(Window& w, Trade& tr, double t) {
  double want = tr.filled() - tr.hedged();
  if (want <= 0.01 || tr.riding || t >= tr.hedge_due.value_or(INF) - 200) return;
  auto [ok, ask] = opp_quote_sane(w, tr.side);
  if (ok && ask) {
    double cin = *tr.fill_px + fee(*tr.fill_px, w);
    int n = close_size(w, want, std::min(py_round(*ask + 0.01, 6), 0.99)).first;
    double est_per_sh = (want * (1.0 - cin) - n * (*ask + fee(*ask, w))) / want;   // extra shares included
    double target_lock = std::max(p_.early_lock_min, tr.left * 0.85);
    if (est_per_sh >= target_lock) {
      double tick = std::max(w.tick != 0 ? w.tick : 0.01, 0.01);
      tr.hedge_limit = std::min(tick_up(*ask + tick, tick), py_round(1 - tick, 6));
      tr.early_closed = true;
      push(t + p_.assumed_latency, HEDGE_FILL, &tr);
      return;
    }
  }
  push(t + 500, EARLY, &tr);
}

void Bot::hedge_decide(Window& w, Trade& tr, double t) {
  double want = tr.filled() - tr.hedged();
  if (want <= 0.01) return;
  auto [ok, ask] = opp_quote_sane(w, tr.side);
  if (!ok) {
    if (t < static_cast<double>(w.end - 3) * 1000) {
      if (!tr.hedge_tries) tr.hedge_tries = 0;
      if (*tr.hedge_tries < p_.hedge_tries) {
        ++*tr.hedge_tries;
        push(t + 250, HEDGE, &tr);
      }
    }
    // never dump into a blown-out spread when retries run out: the rest settles
    return;
  }
  double tick = std::max(w.tick != 0 ? w.tick : 0.01, 0.01);
  double slip = std::max(tick_up(p_.hedge_slip, tick), tick);
  double limit = std::min(tick_up(*ask + slip, tick), py_round(1 - tick, 6));
  if (close_size(w, want, limit).second) {
    ride(w, tr, t, limit);
    return;
  }
  tr.hedge_limit = limit;
  push(t + p_.assumed_latency, HEDGE_FILL, &tr);
}

void Bot::hedge_fill(Window& w, Trade& tr, double t) {
  int opp = 1 - tr.side;
  double want = tr.filled() - tr.hedged();
  if (want <= 0.01) return;
  auto [n, uneconomic] = close_size(w, want, *tr.hedge_limit);
  if (uneconomic) {
    ride(w, tr, t, *tr.hedge_limit);
    return;
  }
  bool ok = opp_quote_sane(w, tr.side).first;
  auto [got, px] = ok ? w.books[opp].take(*tr.hedge_limit, n) : std::pair<double, std::optional<double>>{0.0, std::nullopt};
  if (got > 0) {
    double cin = *tr.fill_px + fee(*tr.fill_px, w);
    double q = std::min(got, want);
    tr.hedge_sh = py_round(tr.hedged() + q, 2);
    tr.hedge_extra_sh = py_round(tr.hedge_extra_sh.value_or(0.0) + got - q, 2);
    // the whole closing order is paid for; extra shares pay out only at settlement (as in live)
    tr.lock_usd = tr.lock_usd.value_or(0.0) + q * (1.0 - cin) - got * (*px + fee(*px, w));
    tr.hedge_px = px;
  }
  double rem = tr.filled() - tr.hedged();
  bool retry = false;
  if (rem > 0.01 && t < static_cast<double>(w.end - 3) * 1000) {
    if (!tr.hedge_tries) tr.hedge_tries = 0;
    retry = *tr.hedge_tries < p_.hedge_tries;
  }
  if (retry) {
    ++*tr.hedge_tries;
    push(t + 250, HEDGE, &tr);
  } else if (!p_.quiet && tr.hedged() && px) {
    log(f("%s   %s %s: %s %.2f of %.2f sh (@%.3f %s) -> locked $%+.2f", hms(t).c_str(), pad4(tr.side), hms(tr.t).c_str(),
          tr.early_closed ? "early-closed" : "closed", tr.hedged(), tr.filled(), *px, side_name(opp),
          tr.lock_usd.value_or(0.0)));
  }
}

void Bot::push(double due, Kind kind, Trade* tr) { pending_.push({due, ++seq_, kind, tr}); }

void Bot::tick(double t) {
  for (auto& [s, w] : windows)
    if (!w.K && t >= static_cast<double>(w.start) * 1000 + 1500) set_K(w, t);
  if (bin_ && t - last_rec_ >= 50) {
    last_rec_ = t;
    integrate(t);
    sample(t);
    evaluate(t);
  }
  while (!pending_.empty() && pending_.top().due <= t) {
    Pending pe = pending_.top();
    pending_.pop();
    Trade& tr = *pe.tr;
    auto wit = windows.find(tr.window);
    if (wit == windows.end()) continue;
    Window& w = wit->second;
    Book& book = w.books[tr.side];
    if (pe.kind == SHADOW) {
      auto ba_now = book.best_ask();
      auto& tk = w.took[tr.side];
      bool same = tk.px && ba_now == tk.px && book.ask_moved <= tk.t;
      auto [got, px] = book.take(tr.limit.value_or(tr.seen_ask), tr.shares, same ? tk.sh : 0.0);
      if (p_.entry_fok && 0 < got && got < tr.shares - 1e-6) {
        tr.fok_short = py_round(got, 2);   // a fill-or-kill order would have been killed
        got = 0;
        px.reset();
      }
      tr.fill_sh = py_round(got, 2);
      tr.fill_px = px;
      release(w, tr, got);
      if (got > 0) {
        tk = {ba_now, (same ? tk.sh : 0.0) + got, t};
        net_pair_on_fill(w, tr, t);
        double rem = tr.filled() - tr.hedged();
        if (rem > 0.01 && p_.hedge_s > 0) {
          // price dropped >= 1.5c during our flight: close faster (1.5 s) instead of 5 s
          double wait_s = *px < tr.seen_ask - 0.015 ? std::min(p_.hedge_s, 1.5) : p_.hedge_s;
          tr.hedge_due = t + wait_s * 1000;
          if (p_.early_lock_min > 0 && wait_s > 1.5) push(t + 1200, EARLY, &tr);
          push(*tr.hedge_due, HEDGE, &tr);
        }
      }
    } else if (pe.kind == EARLY) {
      early_check(w, tr, t);
    } else if (pe.kind == HEDGE) {
      hedge_decide(w, tr, t);
    } else if (pe.kind == HEDGE_FILL) {
      hedge_fill(w, tr, t);
    } else if (pe.kind == MARK && tr.filled()) {
      auto m = book.mid(p_.max_spread);
      if (!m) {
        if (!tr.mark_tries) tr.mark_tries = 0;
        if (*tr.mark_tries < 120 && t < static_cast<double>(w.end) * 1000) {
          ++*tr.mark_tries;
          push(t + 250, MARK, &tr);
          continue;
        }
      }
      if (m) {
        tr.mark_usd = tr.filled() * (*m - *tr.fill_px - fee(*tr.fill_px, w));
        log(f("%s   %s %s: shadow filled %.2f sh @%.3f, %.0fs later mid %.3f -> $%+.2f", hms(t).c_str(), pad4(tr.side),
              hms(tr.t).c_str(), tr.filled(), *tr.fill_px, p_.mtm_s, *m, *tr.mark_usd));
      }
    } else if (pe.kind == MARK) {
      std::string why = tr.fok_short ? f("only %.2f of %g sh there, FOK killed", *tr.fok_short, tr.shares) : "price gone";
      log(f("%s   %s %s: shadow NOT filled (%s)", hms(t).c_str(), pad4(tr.side), hms(tr.t).c_str(), why.c_str()));
    }
  }
  std::erase_if(windows, [&](auto& kv) { return t > static_cast<double>(kv.second.end + 4000) * 1000; });
  loss_check();
  if (!last_summary_) {
    last_summary_ = t;
  } else if (t - *last_summary_ >= p_.summary_s * 1000) {
    last_summary_ = t;
    summary(t);
  }
}

void Bot::loss_check() {
  double pnl = 0;
  for (auto& tr : trades) {
    if (tr.settled_usd) pnl += *tr.settled_usd;
    else if (tr.lock_usd) pnl += *tr.lock_usd;
  }
  if (!halted_ && pnl < -p_.max_day_loss) {
    halted_ = f("daily loss limit ($%.2f)", pnl);
    log("*** HALTED: " + *halted_ + ". No new orders. ***");
  }
}

void Bot::summary(double t, bool final) {
  long signals = static_cast<long>(trades.size()), placed = 0, filled = 0, n_settled = 0, skipped = 0, blocked = 0;
  double sh = 0, hsh = 0, lock = 0, fill_total = 0, rode = 0, hold = 0, usd_in = 0, marked = 0, settled = 0;
  for (auto& tr : trades) {
    if (tr.status.starts_with("skip")) ++skipped;
    if (tr.status.starts_with("blocked")) ++blocked;
    if (tr.status != "dry" && tr.status != "live order") continue;
    ++placed;
    if (!tr.filled()) continue;
    ++filled;
    fill_total += tr.filled();
    if (tr.mark_usd) marked += *tr.mark_usd, sh += tr.filled();
    if (tr.settled_usd) settled += *tr.settled_usd, ++n_settled;
    hsh += tr.hedged();
    lock += tr.lock_usd.value_or(0.0);
    if (tr.riding) rode += tr.filled() - tr.hedged();
    hold += tr.hold_usd.value_or(0.0);
    usd_in += tr.filled() * *tr.fill_px;
  }
  double c_per_share = sh ? 100 * marked / sh : NaN, lock_c = hsh ? 100 * lock / hsh : NaN;
  double closed_pct = filled ? 100 * hsh / fill_total : 0.0, fill_pct = placed ? 100.0 * filled / placed : 0.0;
  std::string line = f("%s == %ld signals, %ld orders (%ld too small, %ld blocked), shadow fills %ld (%.0f%%), $%.2f bought "
                       "| value +%.0fs $%+.2f (%+.2fc/sh)",
                       hms(t).c_str(), signals, placed, skipped, blocked, filled, fill_pct, usd_in, p_.mtm_s, marked,
                       c_per_share);
  if (p_.hedge_s > 0)
    line += f(" | CLOSED %.0f%% of shares (%.2f sh too few to close, riding), locked $%+.2f (%+.2fc/sh) | final result "
              "$%+.2f on %ld settled fills (holding instead: $%+.2f)",
              closed_pct, rode, lock, lock_c, settled, n_settled, hold);
  else
    line += f(" | settled $%+.2f on %ld fills", settled, n_settled);
  if (lag_n) {
    double avg = lag_sum / static_cast<double>(lag_n);
    line += f(" | loop lag avg %.0f ms, max %.0f ms", avg, lag_max) + (avg > 20 ? "  <-- TOO SLOW, results unreliable" : "");
    lag_max = lag_sum = 0;
    lag_n = 0;
  }
  if (!p_.replay) {
    std::optional<double> seen = bin_seen_ ? bin_seen_ : (bin_ ? std::optional(bin_->first) : std::nullopt);
    double bin_age = seen ? (t - *seen) / 1000.0 : INF;
    double cl_age = last_cl_ms_ > 0 ? (t - last_cl_ms_) / 1000.0 : INF;
    if (bin_age > 5.0 || cl_age > 10.0) line += f(" | WARN stale feed (bin=%.0fs, cl=%.0fs)", bin_age, cl_age);
  }
  std::printf("%s%s\n", final ? "\nFINAL " : "", line.c_str());
  if (extra_summary) {
    std::string x = extra_summary();
    if (!x.empty()) std::printf("%s\n", x.c_str());
  }
  std::fflush(stdout);
  save(final);
}

// trades.csv: every column bot7 can write, in bot7's sorted-key order; empty where the dict had no key.
void Bot::save(bool wait) {
  if (out_path_.empty() || trades.empty()) return;
  auto o = [](const std::optional<double>& v) { return v ? fmt_double(*v) : std::string(); };
  auto oi = [](const std::optional<int>& v) { return v ? std::to_string(*v) : std::string(); };
  std::string csv =
      "avail_usd,bin_age_ms,bin_late_ms,early_closed,fair,fill_px,fill_sh,fok_short,hedge_due,hedge_extra_sh,"
      "hedge_limit,hedge_px,hedge_sh,hedge_tries,hold_usd,jump,left,limit,lock_usd,mark_tries,mark_usd,reserve,"
      "reserve_used,riding,seen_ask,settled_usd,shares,side,status,t,tau,window\n";
  for (auto& tr : trades) {
    std::string row;
    for (const std::string& c :
         {fmt_double(tr.avail_usd), o(tr.bin_age_ms), fmt_double(tr.bin_late_ms), std::string(tr.early_closed ? "True" : ""),
          fmt_double(tr.fair), o(tr.fill_px), o(tr.fill_sh), o(tr.fok_short), o(tr.hedge_due), o(tr.hedge_extra_sh),
          o(tr.hedge_limit), o(tr.hedge_px), o(tr.hedge_sh), oi(tr.hedge_tries), o(tr.hold_usd), fmt_double(tr.jump),
          fmt_double(tr.left), o(tr.limit), o(tr.lock_usd), oi(tr.mark_tries), o(tr.mark_usd), o(tr.reserve),
          o(tr.reserve_used), std::string(tr.riding ? "True" : ""), fmt_double(tr.seen_ask), o(tr.settled_usd),
          fmt_double(tr.shares), std::string(side_name(tr.side)), tr.status, fmt_double(tr.t), fmt_double(tr.tau),
          std::to_string(tr.window)})
      row += (row.empty() ? "" : ",") + (c.find(',') == std::string::npos ? c : "\"" + c + "\"");
    csv += row + "\n";
  }
  auto write = [csv = std::move(csv), path = out_path_] {
    std::lock_guard<std::mutex> lk(g_save_lock);   // two writers on one temp file would break the rename
    std::string tmp = path + ".tmp";
    if (std::FILE* fp = std::fopen(tmp.c_str(), "w")) {
      std::fwrite(csv.data(), 1, csv.size(), fp);
      std::fclose(fp);
      std::filesystem::rename(tmp, path);
    }
  };
  // written off the event loop, like bot7 (a long run's file froze its loop ~350 ms a minute)
  if (wait) write();
  else std::thread(std::move(write)).detach();
}
}  // namespace pl
