// The bot7 decision engine, ported line by line from bot7.py's Book / Window / Bot classes (dry-run path):
// fair value of "Up" from Binance + Chainlink, the jump signal against Polymarket's book, risk limits,
// shadow (paper) fills that walk the real book, netting, closing legs, marks and settlement.
// Live order placement (LiveExecutor) is NOT ported; see README.md.
#pragma once

#include "common/util.hpp"

#include <array>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <queue>
#include <string>
#include <vector>

namespace pl {

enum Side : int { UP = 0, DOWN = 1 };
inline const char* side_name(int s) { return s == UP ? "Up" : "Down"; }
inline constexpr int WINDOW_S = 300;

struct Params {
  double cap = 25, max_shares = -1, max_window_usd = 1e9, max_day_usd = 1e12, max_day_loss = 1e12;
  double max_orders_per_min = 1e6;
  double min_jump = 0.04, lookback_ms = 500, min_edge = 0.018, min_tau = 45, min_px = 0.08, max_px = 0.92;
  double max_spread = 0.10, max_close_spread = 0.06, skip_start_s = 3.0, min_avail_usd = 5.0;
  double max_price_drop = 0.02, cooldown_s = 1.0, assumed_latency = 300, hedge_s = 5.0, early_lock_min = 0.03;
  double entry_slip = 0.0;
  bool entry_fok = true;
  double hedge_slip = 0.01;
  int hedge_tries = 20;
  double mtm_s = 5.0, summary_s = 60, stale_ms = 3000;
  double max_feed_gap_ms = 150, max_feed_late_ms = 100, max_book_age_ms = 500;
  bool no_feed_guard = false;
  std::string stop_file = "STOP";
  bool quiet = false;
  bool replay = false;   // bot7's --replay semantics (feed guards off); the capture replay keeps it false
};

// One outcome's book. std::map keeps prices sorted, so best bid / ask are O(1) (rbegin / begin).
struct Book {
  std::map<double, double> bids, asks;
  std::optional<double> t;
  double ask_moved = -INF;

  std::optional<double> best_bid() const { return bids.empty() ? std::nullopt : std::optional(bids.rbegin()->first); }
  std::optional<double> best_ask() const { return asks.empty() ? std::nullopt : std::optional(asks.begin()->first); }
  double spread() const;
  std::optional<double> mid(double max_spread) const;
  void set_full(const std::vector<std::pair<double, double>>& b, const std::vector<std::pair<double, double>>& a, double t);
  void apply(bool buy, double px, double sz, double t);
  // Shares fillable at or below limit and their average price, walking the asks; `already` = shares this
  // bot already took from the current resting quote.
  std::pair<double, std::optional<double>> take(double limit, double shares, double already = 0.0) const;

 private:
  void finish(std::optional<double> before, double t);
};

// A trade record: bot7's trade dict. Optional fields are the dict keys that are not always present.
struct Trade {
  double t = 0;
  int64_t window = 0;
  int side = UP;
  double tau = 0, seen_ask = 0, avail_usd = 0, fair = 0, jump = 0, left = 0, shares = 0, bin_late_ms = 0;
  std::string status;
  std::optional<double> bin_age_ms, limit, reserve, reserve_used, fill_sh, fill_px, fok_short;
  std::optional<double> hedge_sh, hedge_px, hedge_extra_sh, lock_usd, hedge_due, hedge_limit;
  std::optional<double> mark_usd, hold_usd, settled_usd;
  std::optional<int> hedge_tries, mark_tries;
  bool early_closed = false, riding = false;

  double filled() const { return fill_sh.value_or(0.0); }   // tr.get("fill_sh") as a number
  double hedged() const { return hedge_sh.value_or(0.0); }
};

struct HistRow {
  double t, f;
  std::optional<double> mu, md;
};

struct Window {
  int64_t start = 0, end = 0;
  std::array<std::string, 2> tokens;   // token id of Up / Down
  std::string slug;
  double min_size = 0, tick = 0.01, fee_rate = 0.07;
  bool neg_risk = false;
  std::optional<double> K;             // price to beat
  double A = 0;
  std::optional<double> lastD, lastT;
  std::deque<HistRow> hist;            // (t, fair_up, mid_up, mid_down)
  std::array<double, 2> last_fire{-INF, -INF};
  std::array<double, 2> spent{0, 0};
  struct Took {
    std::optional<double> px;
    double sh = 0, t = -INF;
  };
  std::array<Took, 2> took;
  std::array<std::deque<Trade*>, 2> open_lots;   // unhedged shadow trades with open shares
  std::array<Book, 2> books;
  std::optional<double> feed_t;
  std::optional<std::string> winner;
};

class Bot {
 public:
  explicit Bot(Params p, std::string out_dir = "");

  // inputs
  void on_binance(double t, double bid, double ask);
  void note_binance(double now, std::optional<double> event_ms = std::nullopt);
  void on_chainlink(double t, std::optional<double> ts, bool spot, double value);
  Window* on_window(Window w);
  void on_outcome(int64_t start, const std::string& winner);
  void tick(double t);

  void summary(double t, bool final = false);
  void save(bool wait = false);   // wait: write before returning (the final save)

  std::map<int64_t, Window> windows;
  std::deque<Trade> trades;
  double lag_max = 0, lag_sum = 0;
  long lag_n = 0;
  std::function<std::string()> extra_summary;   // text the driver prints under each summary (latency figures)

 private:
  double fee(double px, const Window& w) const { return w.fee_rate * px * (1.0 - px); }
  void sample(double t);
  std::optional<double> basis(std::optional<double> t = std::nullopt) const;
  std::optional<double> sigma() const { return cached_sigma_; }
  void integrate(double t);
  void set_K(Window& w, double now);
  std::optional<double> fair_up(const Window& w, double t, double S) const;
  void evaluate(double t);
  std::optional<std::string> risk_block(Window& w, int side, double usd, double t);
  void fire(Window& w, int side, double t, double ask, const Book& book, double fair, double jump, double left, double tau);
  double entry_limit(const Window& w, double ask, double left) const;
  void release(Window& w, Trade& tr, double got);
  void net_pair_on_fill(Window& w, Trade& tr, double t);
  std::pair<bool, std::optional<double>> opp_quote_sane(const Window& w, int side) const;
  std::pair<int, bool> close_size(const Window& w, double want, double limit) const;
  void ride(Window& w, Trade& tr, double t, double limit);
  void early_check(Window& w, Trade& tr, double t);
  void hedge_decide(Window& w, Trade& tr, double t);
  void hedge_fill(Window& w, Trade& tr, double t);
  enum Kind { SHADOW, MARK, EARLY, HEDGE, HEDGE_FILL };
  void push(double due, Kind kind, Trade* tr);
  void loss_check();
  void log(const std::string& s) const;

  Params p_;
  std::string out_path_;
  std::optional<std::pair<double, double>> bin_;   // (t_ms, mid)
  std::deque<std::pair<double, double>> cl_spot_, cl_twap_;
  struct SecRow {
    int64_t s;
    double b;
    std::optional<double> cl;
  };
  std::deque<SecRow> sec_;
  std::optional<double> cached_basis_, cached_sigma_;
  std::pair<std::optional<double>, double> last_basis_{std::nullopt, -INF};
  double last_cl_ms_ = -INF;
  std::optional<std::string> halted_;
  std::deque<double> order_times_;
  double day_spend_ = 0;
  std::optional<double> last_summary_;
  double last_rec_ = -INF;
  std::optional<double> bin_seen_, bin_base_, bin_age_;
  double bin_late_ = 0;
  double traffic_t_ = -INF, feed_block_until_ = -INF;
  struct Pending {
    double due;
    uint64_t seq;
    Kind kind;
    Trade* tr;
    bool operator>(const Pending& o) const { return due != o.due ? due > o.due : seq > o.seq; }
  };
  std::priority_queue<Pending, std::vector<Pending>, std::greater<Pending>> pending_;
  uint64_t seq_ = 0;
};

// Polymarket's FAK/FOK sizing rules (bot7's LiveExecutor static helpers, used by the shadow too).
double tick_up(double px, double tick);
int valid_shares(double want, double px, double min_sh = 0.0);
}  // namespace pl
