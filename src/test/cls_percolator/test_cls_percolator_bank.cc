// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
//
// Bank Conservation & Snapshot-Isolation Stress Workload over cls_percolator
//
// Designed for standalone vstart runs and teuthology thrashosds + PG-growth +
// msgr-failures runs (on both replicated and 2+1 erasure-coded omap pools):
//   - N account objects (default 256: bank.acct.0000 .. bank.acct.0255), spread
//     across RADOS PGs so the vast majority of 2- and 3-account transfers cross PGs.
//   - Each account object holds two Percolator keys ("checking" + "savings"),
//     enabling realistic single-object 1PC transfers alongside 2- and 3-account
//     cross-object 2PC and TiKV Async Commit transfers under a single global
//     conservation-of-money invariant.
//   - Writer threads transfer random amounts across 2 or 3 accounts (2PC & Async
//     Commit) or between checking/savings on 1 account (1PC).
//   - Reader threads take a full-bank Snapshot Isolation read of every account
//     and verify conservation of money (sum == initial_total) and non-negativity.
//   - Every client logs every operation as invoked, acknowledged, failed, or
//     unknown (with start_ts, commit_ts, wall_ns, and commit mode) to a JSONL
//     history file, alongside the PRNG seed for deterministic replay.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "include/rados/librados.hpp"
#include "cls/percolator/cls_percolator_client.h"

using namespace cls::percolator;

namespace {

struct Config {
  std::string conf;
  std::string pool = "percolator_bank";
  std::string history_path = "bank_history.jsonl";
  std::string seed_path = "seed.txt";
  bool create_pool = true;
  int num_accounts = 256;
  int64_t initial_checking = 500;
  int64_t initial_savings = 500;
  int num_writers = 8;
  int num_readers = 4;
  int duration_sec = 60;
  uint64_t seed = 0;
  uint64_t txn_ttl_ms = 2000;
  bool require_all_modes = true;
};

uint64_t now_wall_ns() {
  using namespace std::chrono;
  return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}

std::string acct_oid(int idx) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "bank.acct.%04d", idx);
  return std::string(buf);
}

bool parse_i64(const ceph::bufferlist& bl, int64_t& out) {
  std::string s = bl.to_str();
  if (s.empty()) return false;
  char* endp = nullptr;
  long long v = std::strtoll(s.c_str(), &endp, 10);
  if (endp == s.c_str() || *endp != '\0') return false;
  out = static_cast<int64_t>(v);
  return true;
}

struct CompletedOpRecord {
  uint64_t op_id = 0;
  bool is_write = false;
  uint64_t invoke_ns = 0;
  uint64_t end_ns = 0;
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;
};

class HistoryLogger {
 public:
  explicit HistoryLogger(const std::string& path) : out_(path, std::ios::out | std::ios::trunc) {
    if (!out_.is_open()) {
      std::cerr << "ERROR: cannot open history file: " << path << std::endl;
      std::exit(2);
    }
  }

  void write_line(const std::string& json_line, bool flush_now = false) {
    std::lock_guard<std::mutex> lk(mu_);
    out_ << json_line << "\n";
    line_count_++;
    if (flush_now || (line_count_ % 32 == 0)) {
      out_.flush();
    }
  }

  void record_completed(const CompletedOpRecord& rec) {
    std::lock_guard<std::mutex> lk(rec_mu_);
    completed_.push_back(rec);
  }

  std::vector<CompletedOpRecord> snapshot_completed() {
    std::lock_guard<std::mutex> lk(rec_mu_);
    return completed_;
  }

  void flush() {
    std::lock_guard<std::mutex> lk(mu_);
    out_.flush();
  }

 private:
  std::mutex mu_;
  std::ofstream out_;
  uint64_t line_count_ = 0;
  std::mutex rec_mu_;
  std::vector<CompletedOpRecord> completed_;
};

std::string json_int_vec(const std::vector<int>& v) {
  std::ostringstream oss;
  oss << "[";
  for (size_t i = 0; i < v.size(); ++i) {
    if (i > 0) oss << ",";
    oss << v[i];
  }
  oss << "]";
  return oss.str();
}

struct BankMetrics {
  std::atomic<uint64_t> ops_2pc_ok{0};
  std::atomic<uint64_t> ops_async_ok{0};
  std::atomic<uint64_t> ops_1pc_ok{0};
  std::atomic<uint64_t> ops_2pc_fallback_ok{0};
  std::atomic<uint64_t> ops_write_failed{0};
  std::atomic<uint64_t> ops_write_unknown{0};
  std::atomic<uint64_t> ops_cross_pg_writes{0};
  std::atomic<uint64_t> ops_multi_acct_writes{0};
  std::atomic<uint64_t> ops_reads_ok{0};
  std::atomic<uint64_t> ops_reads_failed{0};
  std::atomic<uint64_t> total_locks_resolved{0};
  std::atomic<uint64_t> violations{0};
};

// Track per-thread active start_ts so background MVCC GC never trims below any live reader/writer!
struct ActiveTsTracker {
  std::mutex mu;
  std::vector<uint64_t> active_ts;

  explicit ActiveTsTracker(size_t n) : active_ts(n, UINT64_MAX) {}

  void set(size_t slot, uint64_t ts) {
    std::lock_guard<std::mutex> lk(mu);
    active_ts[slot] = ts;
  }
  void clear(size_t slot) {
    std::lock_guard<std::mutex> lk(mu);
    active_ts[slot] = UINT64_MAX;
  }
  uint64_t min_active() {
    std::lock_guard<std::mutex> lk(mu);
    uint64_t m = UINT64_MAX;
    for (uint64_t v : active_ts) {
      if (v < m) m = v;
    }
    return m;
  }
};

bool verify_external_consistency(const std::vector<CompletedOpRecord>& recs,
                                 std::string& err_out) {
  // For every acknowledged write W (end_ns, commit_ts) and every subsequent op O
  // with O.invoke_ns > W.end_ns, External Consistency requires W.commit_ts < O.start_ts!
  // Check in O(N log N) by tracking max(commit_ts) of all writes that finished strictly
  // before O.invoke_ns.
  std::vector<std::pair<uint64_t, uint64_t>> write_ends;
  write_ends.reserve(recs.size());
  for (const auto& r : recs) {
    if (r.is_write && r.commit_ts > 0) {
      write_ends.emplace_back(r.end_ns, r.commit_ts);
    }
  }
  std::sort(write_ends.begin(), write_ends.end());
  // Prefix max of commit_ts by end_ns
  for (size_t i = 1; i < write_ends.size(); ++i) {
    if (write_ends[i - 1].second > write_ends[i].second) {
      write_ends[i].second = write_ends[i - 1].second;
    }
  }
  for (const auto& op : recs) {
    auto it = std::lower_bound(
        write_ends.begin(), write_ends.end(),
        std::make_pair(op.invoke_ns, static_cast<uint64_t>(0)));
    if (it != write_ends.begin()) {
      --it;
      if (it->first < op.invoke_ns && it->second >= op.start_ts) {
        std::ostringstream oss;
        oss << "ExternalConsistency violation: op_id=" << op.op_id
            << " invoked at wall_ns=" << op.invoke_ns << " got start_ts=" << op.start_ts
            << " <= prior acknowledged write commit_ts=" << it->second
            << " (finished at wall_ns=" << it->first << ")";
        err_out = oss.str();
        return false;
      }
    }
  }
  return true;
}

} // namespace

int main(int argc, char** argv) {
  Config cfg;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) {
        std::cerr << "Missing value for " << a << "\n";
        std::exit(2);
      }
      return argv[++i];
    };
    if (a == "-c" || a == "--conf") cfg.conf = next();
    else if (a == "-p" || a == "--pool") cfg.pool = next();
    else if (a == "--accounts") cfg.num_accounts = std::stoi(next());
    else if (a == "--writers") cfg.num_writers = std::stoi(next());
    else if (a == "--readers") cfg.num_readers = std::stoi(next());
    else if (a == "--duration") cfg.duration_sec = std::stoi(next());
    else if (a == "--seed") cfg.seed = std::stoull(next());
    else if (a == "--history") cfg.history_path = next();
    else if (a == "--seed-file") cfg.seed_path = next();
    else if (a == "--ttl-ms") cfg.txn_ttl_ms = std::stoull(next());
    else if (a == "--no-create-pool") cfg.create_pool = false;
    else if (a == "--allow-missing-modes") cfg.require_all_modes = false;
    else {
      std::cerr << "Unknown arg: " << a << "\n";
      return 2;
    }
  }

  if (cfg.seed == 0) {
    std::random_device rd;
    cfg.seed = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    if (cfg.seed == 0) cfg.seed = 0x51a7c0de12345678ULL;
  }

  // Archive seed immediately so even a mid-run crash leaves the exact replay seed!
  {
    std::ofstream sf(cfg.seed_path, std::ios::out | std::ios::trunc);
    if (!sf.is_open()) {
      std::cerr << "ERROR: cannot open seed file: " << cfg.seed_path << "\n";
      return 2;
    }
    sf << cfg.seed << "\n";
    sf.flush();
  }

  librados::Rados rados;
  const char* cid = std::getenv("CEPH_CLIENT_ID");
  if (rados.init(cid && cid[0] ? cid : "admin") != 0 ||
      rados.conf_parse_env(nullptr) != 0 ||
      rados.conf_read_file(cfg.conf.empty() ? nullptr : cfg.conf.c_str()) != 0 ||
      rados.connect() != 0) {
    std::cerr << "ERROR: failed to connect to RADOS\n";
    return 2;
  }

  if (cfg.create_pool) {
    int pr = rados.pool_create(cfg.pool.c_str());
    if (pr != 0 && pr != -EEXIST) {
      std::cerr << "ERROR: pool_create(" << cfg.pool << ") failed: " << pr << "\n";
      return 2;
    }
  }

  librados::IoCtx probe_io;
  if (rados.ioctx_create(cfg.pool.c_str(), probe_io) != 0) {
    std::cerr << "ERROR: ioctx_create(" << cfg.pool << ") failed\n";
    return 2;
  }

  // Record each account's hash position (mod 64 proxy for PG spread measurement)
  std::vector<uint32_t> acct_pg_bucket(cfg.num_accounts, 0);
  for (int i = 0; i < cfg.num_accounts; ++i) {
    uint32_t pos = 0;
    if (probe_io.get_object_hash_position2(acct_oid(i), &pos) == 0) {
      acct_pg_bucket[i] = pos;
    }
  }

  const int64_t expected_total =
      static_cast<int64_t>(cfg.num_accounts) * (cfg.initial_checking + cfg.initial_savings);

  HistoryLogger logger(cfg.history_path);
  {
    std::ostringstream meta;
    meta << "{\"event\":\"meta\",\"seed\":" << cfg.seed
         << ",\"pool\":\"" << cfg.pool << "\""
         << ",\"accounts\":" << cfg.num_accounts
         << ",\"writers\":" << cfg.num_writers
         << ",\"readers\":" << cfg.num_readers
         << ",\"duration_s\":" << cfg.duration_sec
         << ",\"total_initial\":" << expected_total
         << ",\"ttl_ms\":" << cfg.txn_ttl_ms << "}";
    logger.write_line(meta.str(), true);
  }

  PercolatorClient cli(&rados, cfg.pool, "bank.tso", cfg.txn_ttl_ms);

  // Phase 1: Seed all N account objects in parallel batches + sync max_ts so
  // Async Commit and 1PC are immediately active (and auto-recover after any thrash/failover!)
  std::cout << "[bank] Seeding " << cfg.num_accounts << " account objects in pool '"
            << cfg.pool << "' (seed=" << cfg.seed
            << ", expected_total=" << expected_total << ")..." << std::endl;
  {
    const int init_threads = std::min(8, cfg.num_accounts);
    std::atomic<int> next_acct{0};
    std::atomic<int> seed_err{0};
    std::vector<std::thread> workers;
    for (int t = 0; t < init_threads; ++t) {
      workers.emplace_back([&]() {
        while (true) {
          int idx = next_acct.fetch_add(1);
          if (idx >= cfg.num_accounts) break;
          std::string oid = acct_oid(idx);
          int rc = run_percolator_txn(
              cli,
              [&](PercolatorTxn& tx) -> int {
                tx.put_str(cfg.pool, oid, "checking", std::to_string(cfg.initial_checking));
                tx.put_str(cfg.pool, oid, "savings", std::to_string(cfg.initial_savings));
                return 0;
              },
              30, /*use_async_commit=*/false, /*allow_one_pc=*/false);
          if (rc != 0) {
            seed_err.store(rc);
            return;
          }
          // Sync max_ts in current PG interval now that the account object exists!
          uint64_t fresh = 0;
          if (cli.alloc_ts(fresh) == 0) {
            (void)cli.sync_max_ts(cfg.pool, oid, fresh, false, nullptr, 0, 0, nullptr, false);
          }
        }
      });
    }
    for (auto& th : workers) th.join();
    if (seed_err.load() != 0) {
      std::cerr << "ERROR: seeding failed rc=" << seed_err.load() << "\n";
      return 1;
    }
  }
  std::cout << "[bank] Seed complete. Starting " << cfg.num_writers << " writers + "
            << cfg.num_readers << " snapshot readers for " << cfg.duration_sec << "s..."
            << std::endl;

  BankMetrics metrics;
  ActiveTsTracker tracker(cfg.num_writers + cfg.num_readers);
  std::atomic<uint64_t> next_op_id{1};
  std::atomic<bool> stop_flag{false};

  auto t_start = std::chrono::steady_clock::now();
  auto deadline = t_start + std::chrono::seconds(cfg.duration_sec);

  // Writer threads: mix 2PC (35%, 2-3 accts), Async Commit (45%, 2-3 accts), and 1PC (20%, 1 acct checking<->savings)
  std::vector<std::thread> threads;
  for (int w = 0; w < cfg.num_writers; ++w) {
    threads.emplace_back([&, w]() {
      const size_t slot = static_cast<size_t>(w);
      std::mt19937_64 rng(cfg.seed ^ (static_cast<uint64_t>(w + 1) * 0x9e3779b97f4a7c15ULL));
      std::uniform_int_distribution<int> pct_dist(0, 99);
      std::uniform_int_distribution<int> acct_dist(0, cfg.num_accounts - 1);
      std::uniform_int_distribution<int> amt_dist(1, 50);

      while (!stop_flag.load() && std::chrono::steady_clock::now() < deadline) {
        int roll = pct_dist(rng);
        std::string req_mode;
        bool use_async = false;
        bool allow_1pc = false;
        int n_accts = 2;

        if (roll < 20) {
          req_mode = "1pc";
          use_async = true;
          allow_1pc = true;
          n_accts = 1;
        } else if (roll < 65) {
          req_mode = "async_commit";
          use_async = true;
          allow_1pc = false;
          n_accts = (pct_dist(rng) < 55) ? 2 : 3;
        } else {
          req_mode = "2pc";
          use_async = false;
          allow_1pc = false;
          n_accts = (pct_dist(rng) < 55) ? 2 : 3;
        }
        if (n_accts > cfg.num_accounts) n_accts = cfg.num_accounts;

        std::vector<int> accts;
        while (static_cast<int>(accts.size()) < n_accts) {
          int cand = acct_dist(rng);
          if (std::find(accts.begin(), accts.end(), cand) == accts.end()) {
            accts.push_back(cand);
          }
        }

        bool cross_pg = false;
        if (accts.size() >= 2) {
          uint32_t b0 = acct_pg_bucket[accts[0]] & 31U;
          for (size_t i = 1; i < accts.size(); ++i) {
            if ((acct_pg_bucket[accts[i]] & 31U) != b0) {
              cross_pg = true;
              break;
            }
          }
        }

        const uint64_t op_id = next_op_id.fetch_add(1);
        const uint64_t invoke_ns = now_wall_ns();
        PercolatorTxn tx(cli, use_async, allow_1pc, cfg.txn_ttl_ms, /*auto_sync=*/true);
        int rc = tx.begin();
        uint64_t start_ts = tx.start_ts();
        if (rc == 0) {
          tracker.set(slot, start_ts);
        }

        {
          std::ostringstream inv;
          inv << "{\"event\":\"invoked\",\"op_id\":" << op_id
              << ",\"client_id\":\"writer-" << w << "\""
              << ",\"kind\":\"transfer\",\"mode\":\"" << req_mode << "\""
              << ",\"wall_ns\":" << invoke_ns
              << ",\"start_ts\":" << start_ts
              << ",\"accounts\":" << json_int_vec(accts)
              << ",\"cross_pg\":" << (cross_pg ? "true" : "false") << "}";
          logger.write_line(inv.str());
        }

        bool committed_noop = false;
        if (rc == 0) {
          if (n_accts == 1) {
            // 1PC single-object transfer: checking <-> savings on accts[0]
            std::string oid = acct_oid(accts[0]);
            ceph::bufferlist bc, bs;
            bool fc = false, fs = false;
            rc = tx.get(cfg.pool, oid, "checking", bc, fc);
            if (rc == 0) rc = tx.get(cfg.pool, oid, "savings", bs, fs);
            int64_t vc = 0, vs = 0;
            if (rc == 0 && (!fc || !fs || !parse_i64(bc, vc) || !parse_i64(bs, vs))) {
              metrics.violations.fetch_add(1);
              stop_flag.store(true);
              rc = -EIO;
            }
            if (rc == 0) {
              bool c_to_s = (pct_dist(rng) < 50);
              int64_t src = c_to_s ? vc : vs;
              int64_t amt = amt_dist(rng);
              if (src < amt) {
                // Flip direction if source is low
                c_to_s = !c_to_s;
                src = c_to_s ? vc : vs;
                amt = std::min<int64_t>(amt, src);
              }
              if (amt > 0) {
                if (c_to_s) { vc -= amt; vs += amt; }
                else { vs -= amt; vc += amt; }
                tx.put_str(cfg.pool, oid, "checking", std::to_string(vc));
                tx.put_str(cfg.pool, oid, "savings", std::to_string(vs));
                rc = tx.commit();
              } else {
                committed_noop = true;
              }
            }
          } else {
            // 2- or 3-account cross-object transfer on "checking" (2PC or Async Commit)
            std::vector<int64_t> bals(n_accts, 0);
            for (int i = 0; i < n_accts && rc == 0; ++i) {
              ceph::bufferlist bl;
              bool found = false;
              rc = tx.get(cfg.pool, acct_oid(accts[i]), "checking", bl, found);
              if (rc == 0 && (!found || !parse_i64(bl, bals[i]))) {
                metrics.violations.fetch_add(1);
                stop_flag.store(true);
                rc = -EIO;
              }
            }
            if (rc == 0) {
              // Pick the richest of the selected accounts as donor so transfers succeed frequently
              int donor = 0;
              for (int i = 1; i < n_accts; ++i) {
                if (bals[i] > bals[donor]) donor = i;
              }
              if (donor != 0) {
                std::swap(accts[0], accts[donor]);
                std::swap(bals[0], bals[donor]);
              }
              if (bals[0] >= (n_accts - 1)) {
                int64_t total_move = std::min<int64_t>(bals[0], amt_dist(rng) * (n_accts - 1));
                int64_t rem = total_move;
                bals[0] -= total_move;
                for (int i = 1; i < n_accts; ++i) {
                  int64_t share = (i + 1 == n_accts) ? rem : std::max<int64_t>(1, rem / (n_accts - i));
                  bals[i] += share;
                  rem -= share;
                }
                for (int i = 0; i < n_accts; ++i) {
                  tx.put_str(cfg.pool, acct_oid(accts[i]), "checking", std::to_string(bals[i]));
                }
                rc = tx.commit();
              } else {
                committed_noop = true;
              }
            }
          }
        }

        const uint64_t end_ns = now_wall_ns();
        tracker.clear(slot);

        const TxnStats& st = tx.stats();
        metrics.total_locks_resolved.fetch_add(st.locks_resolved);

        std::string ev = "failed";
        std::string actual_mode = req_mode;
        if (rc == 0 && !committed_noop) {
          ev = "acknowledged";
          if (st.used_one_pc) {
            actual_mode = "1pc";
            metrics.ops_1pc_ok.fetch_add(1);
          } else if (st.used_async_commit) {
            actual_mode = "async_commit";
            metrics.ops_async_ok.fetch_add(1);
          } else if (st.fell_back_2pc) {
            actual_mode = "2pc_fallback";
            metrics.ops_2pc_fallback_ok.fetch_add(1);
          } else {
            actual_mode = "2pc";
            metrics.ops_2pc_ok.fetch_add(1);
          }
          if (n_accts >= 2) {
            metrics.ops_multi_acct_writes.fetch_add(1);
            if (cross_pg) metrics.ops_cross_pg_writes.fetch_add(1);
          }
          logger.record_completed(CompletedOpRecord{
              op_id, true, invoke_ns, end_ns, st.start_ts, st.commit_ts});
        } else if (committed_noop) {
          ev = "failed";
          rc = -EAGAIN;
          metrics.ops_write_failed.fetch_add(1);
        } else if (st.outcome == TxnOutcome::UNKNOWN) {
          ev = "unknown";
          metrics.ops_write_unknown.fetch_add(1);
        } else {
          ev = "failed";
          metrics.ops_write_failed.fetch_add(1);
        }

        {
          std::ostringstream res;
          res << "{\"event\":\"" << ev << "\",\"op_id\":" << op_id
              << ",\"client_id\":\"writer-" << w << "\""
              << ",\"kind\":\"transfer\",\"requested_mode\":\"" << req_mode << "\""
              << ",\"actual_mode\":\"" << actual_mode << "\""
              << ",\"wall_ns\":" << end_ns
              << ",\"start_ts\":" << st.start_ts
              << ",\"commit_ts\":" << st.commit_ts
              << ",\"rc\":" << rc
              << ",\"locks_resolved\":" << st.locks_resolved
              << ",\"fell_back_2pc\":" << (st.fell_back_2pc ? "true" : "false")
              << ",\"cross_pg\":" << (cross_pg ? "true" : "false") << "}";
          logger.write_line(res.str());
        }
      }
    });
  }

  // Reader threads: take a full-bank snapshot read of EVERY account and verify sum == expected_total!
  for (int r = 0; r < cfg.num_readers; ++r) {
    threads.emplace_back([&, r]() {
      const size_t slot = static_cast<size_t>(cfg.num_writers + r);
      std::mt19937_64 rng(cfg.seed ^ (static_cast<uint64_t>(r + 101) * 0xbf58476d1ce4e5b9ULL));
      std::vector<int> order(cfg.num_accounts);
      for (int i = 0; i < cfg.num_accounts; ++i) order[i] = i;

      while (!stop_flag.load() && std::chrono::steady_clock::now() < deadline) {
        std::shuffle(order.begin(), order.end(), rng);
        const uint64_t op_id = next_op_id.fetch_add(1);
        const uint64_t invoke_ns = now_wall_ns();
        PercolatorTxn rtx(cli, false, false, cfg.txn_ttl_ms, false);
        int rc = rtx.begin();
        uint64_t start_ts = rtx.start_ts();
        if (rc == 0) {
          tracker.set(slot, start_ts);
        }

        {
          std::ostringstream inv;
          inv << "{\"event\":\"invoked\",\"op_id\":" << op_id
              << ",\"client_id\":\"reader-" << r << "\""
              << ",\"kind\":\"snapshot_read\",\"mode\":\"read\""
              << ",\"wall_ns\":" << invoke_ns
              << ",\"start_ts\":" << start_ts << "}";
          logger.write_line(inv.str());
        }

        int64_t sum = 0;
        bool negative_seen = false;
        int bad_acct = -1;
        if (rc == 0) {
          for (int idx : order) {
            if (stop_flag.load()) { rc = -EINTR; break; }
            std::string oid = acct_oid(idx);
            ceph::bufferlist bc, bs;
            bool fc = false, fs = false;
            rc = rtx.get(cfg.pool, oid, "checking", bc, fc);
            if (rc != 0) break;
            rc = rtx.get(cfg.pool, oid, "savings", bs, fs);
            if (rc != 0) break;
            int64_t vc = 0, vs = 0;
            if (!fc || !fs || !parse_i64(bc, vc) || !parse_i64(bs, vs)) {
              bad_acct = idx;
              rc = -EIO;
              break;
            }
            if (vc < 0 || vs < 0) {
              negative_seen = true;
              bad_acct = idx;
            }
            sum += vc + vs;
          }
        }

        const uint64_t end_ns = now_wall_ns();
        tracker.clear(slot);
        metrics.total_locks_resolved.fetch_add(rtx.stats().locks_resolved);

        if (rc == 0) {
          bool ok = (!negative_seen && sum == expected_total);
          if (!ok) {
            metrics.violations.fetch_add(1);
            stop_flag.store(true);
            std::ostringstream viol;
            viol << "{\"event\":\"violation\",\"op_id\":" << op_id
                 << ",\"client_id\":\"reader-" << r << "\""
                 << ",\"start_ts\":" << start_ts
                 << ",\"sum\":" << sum
                 << ",\"expected_total\":" << expected_total
                 << ",\"negative_seen\":" << (negative_seen ? "true" : "false")
                 << ",\"bad_acct\":" << bad_acct << "}";
            logger.write_line(viol.str(), true);
            std::cerr << "VIOLATION: reader-" << r << " snapshot start_ts=" << start_ts
                      << " sum=" << sum << " != expected=" << expected_total
                      << " negative=" << negative_seen << " bad_acct=" << bad_acct << std::endl;
          } else {
            metrics.ops_reads_ok.fetch_add(1);
            logger.record_completed(CompletedOpRecord{
                op_id, false, invoke_ns, end_ns, start_ts, 0});
          }
          std::ostringstream res;
          res << "{\"event\":\"acknowledged\",\"op_id\":" << op_id
              << ",\"client_id\":\"reader-" << r << "\""
              << ",\"kind\":\"snapshot_read\",\"requested_mode\":\"read\",\"actual_mode\":\"read\""
              << ",\"wall_ns\":" << end_ns
              << ",\"start_ts\":" << start_ts
              << ",\"commit_ts\":0,\"rc\":0,\"sum\":" << sum
              << ",\"locks_resolved\":" << rtx.stats().locks_resolved << "}";
          logger.write_line(res.str());
        } else {
          if (bad_acct >= 0) {
            metrics.violations.fetch_add(1);
            stop_flag.store(true);
            std::cerr << "VIOLATION: reader-" << r << " missing/corrupt account " << bad_acct
                      << " at start_ts=" << start_ts << std::endl;
          }
          metrics.ops_reads_failed.fetch_add(1);
          std::ostringstream res;
          res << "{\"event\":\"failed\",\"op_id\":" << op_id
              << ",\"client_id\":\"reader-" << r << "\""
              << ",\"kind\":\"snapshot_read\",\"requested_mode\":\"read\",\"actual_mode\":\"read\""
              << ",\"wall_ns\":" << end_ns
              << ",\"start_ts\":" << start_ts
              << ",\"commit_ts\":0,\"rc\":" << rc << "}";
          logger.write_line(res.str());
        }
      }
    });
  }

  // Optional periodic safe MVCC GC thread (trims strictly below min_active start_ts!)
  std::thread gc_thread([&]() {
    int cursor = 0;
    while (!stop_flag.load() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(500));
      if (stop_flag.load()) break;
      uint64_t safe_pt = tracker.min_active();
      uint64_t now_ts = 0;
      if (cli.alloc_ts(now_ts) != 0) continue;
      if (safe_pt == UINT64_MAX) {
        safe_pt = (now_ts > (2000ULL << 18)) ? (now_ts - (2000ULL << 18)) : 0;
      } else if (safe_pt > (1000ULL << 18)) {
        safe_pt -= (1000ULL << 18);
      } else {
        continue;
      }
      for (int k = 0; k < 16 && !stop_flag.load(); ++k) {
        std::string oid = acct_oid(cursor % cfg.num_accounts);
        cursor++;
        GcOp g1{"checking", safe_pt}, g2{"savings", safe_pt};
        GcReply gr;
        (void)cli.rpc_gc(cfg.pool, oid, g1, gr);
        (void)cli.rpc_gc(cfg.pool, oid, g2, gr);
      }
    }
  });

  for (auto& th : threads) th.join();
  stop_flag.store(true);
  gc_thread.join();

  // Phase 3: Quiesced final snapshot audit across ALL N accounts!
  int64_t final_sum = 0;
  bool final_ok = true;
  {
    PercolatorTxn ftx(cli, false, false, cfg.txn_ttl_ms, false);
    if (ftx.begin() != 0) {
      std::cerr << "FAIL: final snapshot begin failed\n";
      final_ok = false;
    } else {
      for (int i = 0; i < cfg.num_accounts; ++i) {
        ceph::bufferlist bc, bs;
        bool fc = false, fs = false;
        int rc1 = ftx.get(cfg.pool, acct_oid(i), "checking", bc, fc);
        int rc2 = ftx.get(cfg.pool, acct_oid(i), "savings", bs, fs);
        int64_t vc = 0, vs = 0;
        if (rc1 != 0 || rc2 != 0 || !fc || !fs || !parse_i64(bc, vc) || !parse_i64(bs, vs) || vc < 0 || vs < 0) {
          std::cerr << "FAIL: final account " << i << " corrupt/negative (rc1=" << rc1
                    << " rc2=" << rc2 << " vc=" << vc << " vs=" << vs << ")\n";
          final_ok = false;
          break;
        }
        final_sum += vc + vs;
      }
      if (final_ok && final_sum != expected_total) {
        std::cerr << "FAIL: final quiesced sum=" << final_sum
                  << " != expected_total=" << expected_total << "\n";
        final_ok = false;
      }
    }
  }

  // Phase 4: Offline External Consistency check over recorded history!
  std::string ec_err;
  bool ec_ok = verify_external_consistency(logger.snapshot_completed(), ec_err);
  if (!ec_ok) {
    std::cerr << "FAIL: " << ec_err << "\n";
  }

  logger.flush();

  const uint64_t n_2pc = metrics.ops_2pc_ok.load();
  const uint64_t n_async = metrics.ops_async_ok.load();
  const uint64_t n_1pc = metrics.ops_1pc_ok.load();
  const uint64_t n_fb = metrics.ops_2pc_fallback_ok.load();
  const uint64_t n_multi = metrics.ops_multi_acct_writes.load();
  const uint64_t n_cross = metrics.ops_cross_pg_writes.load();
  const double cross_pct = n_multi > 0 ? (100.0 * n_cross / n_multi) : 0.0;

  std::cout << "=== cls_percolator Bank Summary ===\n"
            << "  pool=" << cfg.pool << " seed=" << cfg.seed
            << " accounts=" << cfg.num_accounts << " expected_total=" << expected_total
            << " final_sum=" << final_sum << "\n"
            << "  writes_ok: 2pc=" << n_2pc
            << " async_commit=" << n_async
            << " 1pc=" << n_1pc
            << " 2pc_fallback=" << n_fb
            << " (failed=" << metrics.ops_write_failed.load()
            << " unknown=" << metrics.ops_write_unknown.load() << ")\n"
            << "  multi_acct_writes=" << n_multi
            << " cross_pg_writes=" << n_cross << " (" << std::fixed << std::setprecision(1)
            << cross_pct << "%)\n"
            << "  snapshot_reads_ok=" << metrics.ops_reads_ok.load()
            << " failed=" << metrics.ops_reads_failed.load()
            << " locks_resolved=" << metrics.total_locks_resolved.load() << "\n"
            << "  external_consistency=" << (ec_ok ? "PASS" : "FAIL")
            << " violations=" << metrics.violations.load() << "\n"
            << "  history=" << cfg.history_path << " seed_file=" << cfg.seed_path << std::endl;

  bool modes_ok = !cfg.require_all_modes || (n_2pc > 0 && n_async > 0 && n_1pc > 0);
  if (!modes_ok) {
    std::cerr << "FAIL: expected all 3 commit modes to commit >0 txns (2pc=" << n_2pc
              << " async=" << n_async << " 1pc=" << n_1pc << ")\n";
  }

  rados.shutdown();
  if (!final_ok || !ec_ok || metrics.violations.load() > 0 || !modes_ok || metrics.ops_reads_ok.load() == 0) {
    return 1;
  }
  return 0;
}
