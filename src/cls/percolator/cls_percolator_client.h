// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
//
// Header-only Ceph RADOS Percolator Client & Transaction Coordinator
// Implements linearizable TSO, 1PC, TiKV Async Commit (with peering-interval-guarded
// max_ts sync and max_commit_ts bounding), 2PC, Snapshot Isolation reads, automatic
// crash/lock recovery (including STATUS_NON_ASYNC_LOCK -> fallback_2pc=true), and
// explicit TxnOutcome (COMMITTED / ABORTED / UNKNOWN) reporting.

#ifndef CEPH_CLS_PERCOLATOR_CLIENT_H
#define CEPH_CLS_PERCOLATOR_CLIENT_H

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <errno.h>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "include/rados/librados.hpp"
#include "cls/percolator/cls_percolator_types.h"

namespace cls::percolator {

struct ObjLoc {
  std::string pool;
  std::string oid;
  bool operator<(const ObjLoc& o) const {
    return std::tie(pool, oid) < std::tie(o.pool, o.oid);
  }
  bool operator==(const ObjLoc& o) const {
    return pool == o.pool && oid == o.oid;
  }
};

struct FullKey {
  std::string pool;
  std::string oid;
  std::string key;
  bool operator<(const FullKey& o) const {
    return std::tie(pool, oid, key) < std::tie(o.pool, o.oid, o.key);
  }
  bool operator==(const FullKey& o) const {
    return pool == o.pool && oid == o.oid && key == o.key;
  }
};

enum class TxnOutcome {
  COMMITTED,
  ABORTED,
  UNKNOWN,
};

struct TxnStats {
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;
  bool used_one_pc = false;
  bool used_async_commit = false;
  bool fell_back_2pc = false;
  uint32_t locks_resolved = 0;
  uint32_t retries = 0;
  TxnOutcome outcome = TxnOutcome::ABORTED;
};

class PercolatorClient {
 public:
  PercolatorClient(librados::Rados* rados, std::string tso_pool,
                   std::string tso_oid = "percolator.tso",
                   uint64_t default_ttl_ms = 2000)
      : rados_(rados),
        tso_pool_(std::move(tso_pool)),
        tso_oid_(std::move(tso_oid)),
        default_ttl_ms_(default_ttl_ms) {}

  int get_ioctx(const std::string& pool, librados::IoCtx& out_ioctx) {
    std::lock_guard<std::mutex> lk(io_mu_);
    auto it = ioctxs_.find(pool);
    if (it != ioctxs_.end()) {
      out_ioctx = it->second;
      return 0;
    }
    librados::IoCtx ctx;
    int r = rados_->ioctx_create(pool.c_str(), ctx);
    if (r < 0) return r;
    ioctxs_[pool] = ctx;
    out_ioctx = ctx;
    return 0;
  }

  // Linearizable monotonic TSO allocation via dedicated RADOS object
  int alloc_ts(uint64_t& out_ts, uint64_t min_ts = 0) {
    librados::IoCtx ioctx;
    int r = get_ioctx(tso_pool_, ioctx);
    if (r < 0) return r;

    TsoAllocOp op_req;
    op_req.batch_size = 1;
    op_req.min_ts = min_ts;
    ceph::bufferlist in, out;
    encode(op_req, in);

    librados::ObjectWriteOperation wop;
    wop.create(false);
    int rval = 0;
    wop.exec(method::tso_alloc, in, &out, &rval);
    r = ioctx.operate(tso_oid_, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;

    TsoAllocReply reply;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    out_ts = reply.base_ts;
    return 0;
  }

  // Sync OSD Concurrency Manager max_ts for an object in a specific PG peering interval.
  // When expected_interval > 0 and !reset_to_zero, asserts the object already exists so
  // sync_max_ts cannot pre-sync an uncreated object ahead of a concurrent -ENOENT reader!
  int sync_max_ts(const std::string& pool, const std::string& oid,
                  uint64_t new_max_ts, bool reset_to_zero,
                  uint64_t* out_cur = nullptr,
                  uint32_t expected_pg_seed = 0,
                  uint32_t expected_interval = 0,
                  uint8_t* out_status = nullptr,
                  bool allow_create = false) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;

    SyncMaxTsOp req;
    req.new_max_ts = new_max_ts;
    req.reset_to_zero = reset_to_zero;
    req.expected_pg_seed = expected_pg_seed;
    req.expected_interval = expected_interval;
    ceph::bufferlist in, out;
    encode(req, in);

    librados::ObjectWriteOperation wop;
    if (allow_create || (expected_interval == 0 && !reset_to_zero)) {
      wop.create(false);
    } else {
      wop.assert_exists();
    }
    int rval = 0;
    wop.exec(method::sync_max_ts, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;

    SyncMaxTsReply reply;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    if (out_cur) *out_cur = reply.current_max_ts;
    if (out_status) *out_status = reply.status;
    return 0;
  }

  // Safe post-interval max_ts sync helper: MUST be called ONLY AFTER observing that
  // `oid` already exists in RADOS during (pg_seed, interval) (e.g. from PrewriteReply)!
  // Allocates a fresh TSO timestamp AFTER observing interval, then sends sync_max_ts
  // with assert_exists() + expected_interval match.
  int sync_object_interval(const std::string& pool, const std::string& oid,
                           uint32_t expected_pg_seed, uint32_t expected_interval) {
    if (expected_interval == 0) return 0;
    uint64_t fresh_ts = 0;
    int r = alloc_ts(fresh_ts);
    if (r < 0) return r;
    uint8_t st = STATUS_OK;
    r = sync_max_ts(pool, oid, fresh_ts, /*reset_to_zero=*/false, nullptr,
                    expected_pg_seed, expected_interval, &st, /*allow_create=*/false);
    if (r < 0) return r;
    return (st == STATUS_OK) ? 0 : -EAGAIN;
  }

  int rpc_prewrite(const std::string& pool, const std::string& oid,
                   const PrewriteOp& req, PrewriteReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectWriteOperation wop;
    wop.create(false);
    int rval = 0;
    wop.exec(method::prewrite, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  int rpc_commit(const std::string& pool, const std::string& oid,
                 const CommitOp& req, CommitReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectWriteOperation wop;
    wop.create(false);
    int rval = 0;
    wop.exec(method::commit, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  int rpc_rollback(const std::string& pool, const std::string& oid,
                   const RollbackOp& req, RollbackReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectWriteOperation wop;
    wop.create(false);
    int rval = 0;
    wop.exec(method::rollback, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  // NOTE: Snapshot reads MUST target the PG primary (never BALANCE_READS / LOCALIZE_READS)
  // so that the primary OSD's Concurrency Manager updates max_ts before returning.
  int rpc_get(const std::string& pool, const std::string& oid,
              const GetOp& req, GetReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(method::get, in, &out, &rval);
    ceph::bufferlist dummy;
    r = ioctx.operate(oid, &rop, &dummy);
    if (r == -ENOENT) {
      reply.status = STATUS_NOT_FOUND;
      reply.commit_ts = 0;
      reply.value.clear();
      return 0;
    }
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  int rpc_scan(const std::string& pool, const std::string& oid,
               const ScanOp& req, ScanReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(method::scan, in, &out, &rval);
    ceph::bufferlist dummy;
    r = ioctx.operate(oid, &rop, &dummy);
    if (r == -ENOENT) {
      reply.status = STATUS_OK;
      reply.items.clear();
      return 0;
    }
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  int rpc_check_txn_status(const std::string& pool, const std::string& oid,
                           const CheckTxnStatusOp& req, CheckTxnStatusReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectWriteOperation wop;
    wop.create(false);
    int rval = 0;
    wop.exec(method::check_txn_status, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  int rpc_check_secondary_locks(const std::string& pool, const std::string& oid,
                                const CheckSecondaryLocksOp& req,
                                CheckSecondaryLocksReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectWriteOperation wop;
    wop.create(false);
    int rval = 0;
    wop.exec(method::check_secondary_locks, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  int rpc_resolve_lock(const std::string& pool, const std::string& oid,
                       const ResolveLockOp& req, ResolveLockReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectWriteOperation wop;
    wop.create(false);
    int rval = 0;
    wop.exec(method::resolve_lock, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  int rpc_gc(const std::string& pool, const std::string& oid,
             const GcOp& req, GcReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    encode(req, in);
    librados::ObjectWriteOperation wop;
    wop.create(false);
    int rval = 0;
    wop.exec(method::gc, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    try {
      auto it = out.cbegin();
      decode(reply, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    return 0;
  }

  // Full Percolator + TiKV Async Commit crash/lock resolver (handles M5 STATUS_NON_ASYNC_LOCK!)
  int resolve_blocking_lock(const KeyRef& blocked_key, const LockRecord& lk,
                            uint64_t caller_start_ts, bool force_expire = false) {
    bool fallback_2pc = false;
    for (int round = 0; round < 2; ++round) {
      CheckTxnStatusOp cts_op;
      cts_op.key = lk.primary.key;
      cts_op.start_ts = lk.start_ts;
      cts_op.caller_start_ts = caller_start_ts;
      cts_op.force_rollback_if_expired = true;
      cts_op.rollback_if_not_exist = true;
      cts_op.fallback_2pc = fallback_2pc;

      CheckTxnStatusReply cts_rep;
      int r = rpc_check_txn_status(lk.primary.pool, lk.primary.oid, cts_op, cts_rep);
      if (r < 0) return r;

      uint64_t resolved_commit_ts = 0; // 0 => rollback
      if (cts_rep.status == STATUS_COMMITTED) {
        resolved_commit_ts = cts_rep.commit_ts;
      } else if (cts_rep.status == STATUS_ROLLED_BACK) {
        resolved_commit_ts = 0;
      } else if (cts_rep.status == STATUS_LOCKED) {
        if (!fallback_2pc && cts_rep.lock.use_async_commit &&
            (cts_rep.lock_ttl_ms == 0 || force_expire)) {
          // TiKV Async Commit recovery: inspect ALL secondaries!
          uint64_t max_min_ts = cts_rep.lock.min_commit_ts;
          bool all_present = true;
          bool saw_non_async = false;
          uint64_t already_committed_ts = 0;
          for (const auto& sec : cts_rep.lock.secondaries) {
            CheckSecondaryLocksOp csl;
            csl.key = sec.key;
            csl.start_ts = lk.start_ts;
            CheckSecondaryLocksReply csl_rep;
            r = rpc_check_secondary_locks(sec.pool, sec.oid, csl, csl_rep);
            if (r < 0) return r;
            if (csl_rep.status == STATUS_NON_ASYNC_LOCK) {
              // Secondary fell back to 2PC! Re-check primary with fallback_2pc=true
              // so primary atomically decides commit vs rollback (no split-brain!).
              saw_non_async = true;
              break;
            } else if (csl_rep.status == STATUS_COMMITTED) {
              already_committed_ts = csl_rep.commit_ts;
              break;
            } else if (csl_rep.status == STATUS_LOCKED) {
              max_min_ts = std::max(max_min_ts, csl_rep.min_commit_ts);
            } else {
              // MISSING or ROLLED_BACK -> Async Commit failed, MUST roll back all!
              all_present = false;
              break;
            }
          }
          if (saw_non_async) {
            fallback_2pc = true;
            continue;
          }
          if (already_committed_ts > 0) {
            resolved_commit_ts = already_committed_ts;
          } else if (all_present) {
            resolved_commit_ts = max_min_ts;
          } else {
            resolved_commit_ts = 0;
          }
          // Resolve primary and all secondaries cleanly
          ResolveLockOp rl;
          rl.key = lk.primary.key;
          rl.start_ts = lk.start_ts;
          rl.commit_ts = resolved_commit_ts;
          ResolveLockReply rl_rep;
          r = rpc_resolve_lock(lk.primary.pool, lk.primary.oid, rl, rl_rep);
          if (r < 0) return r;
          for (const auto& sec : cts_rep.lock.secondaries) {
            ResolveLockOp srl;
            srl.key = sec.key;
            srl.start_ts = lk.start_ts;
            srl.commit_ts = resolved_commit_ts;
            ResolveLockReply srl_rep;
            (void)rpc_resolve_lock(sec.pool, sec.oid, srl, srl_rep);
          }
          return 0;
        }
        // Lock still live and unexpired: wait briefly and let caller retry
        uint64_t wait_ms = std::min<uint64_t>(20, std::max<uint64_t>(2, cts_rep.lock_ttl_ms));
        std::this_thread::sleep_for(std::chrono::milliseconds(wait_ms));
        return -EAGAIN;
      }

      // Resolve the blocked secondary key (if distinct from primary)
      ResolveLockOp rl;
      rl.key = blocked_key.key;
      rl.start_ts = lk.start_ts;
      rl.commit_ts = resolved_commit_ts;
      ResolveLockReply rl_rep;
      return rpc_resolve_lock(blocked_key.pool, blocked_key.oid, rl, rl_rep);
    }
    return -EAGAIN;
  }

  uint64_t default_ttl_ms() const { return default_ttl_ms_; }

 private:
  librados::Rados* rados_;
  std::string tso_pool_;
  std::string tso_oid_;
  uint64_t default_ttl_ms_;
  std::mutex io_mu_;
  std::unordered_map<std::string, librados::IoCtx> ioctxs_;
};

class PercolatorTxn {
 public:
  explicit PercolatorTxn(PercolatorClient& client,
                         bool use_async_commit = true,
                         bool allow_one_pc = true,
                         uint64_t ttl_ms = 0,
                         bool auto_sync_after_fallback = true)
      : client_(client),
        use_async_commit_(use_async_commit),
        allow_one_pc_(allow_one_pc),
        ttl_ms_(ttl_ms > 0 ? ttl_ms : client.default_ttl_ms()),
        auto_sync_after_fallback_(auto_sync_after_fallback) {}

  int begin(uint64_t explicit_start_ts = 0) {
    if (explicit_start_ts > 0) {
      start_ts_ = explicit_start_ts;
      stats_.start_ts = start_ts_;
      return 0;
    }
    int r = client_.alloc_ts(start_ts_);
    if (r < 0) return r;
    stats_.start_ts = start_ts_;
    return 0;
  }

  uint64_t start_ts() const { return start_ts_; }
  const TxnStats& stats() const { return stats_; }

  void put(const std::string& pool, const std::string& oid,
           const std::string& key, ceph::bufferlist val,
           uint8_t assert_mode = ASSERT_NONE) {
    PrewriteMutation m;
    m.key = key;
    m.lock_type = LOCK_PUT;
    m.assert_mode = assert_mode;
    m.value = std::move(val);
    writes_[FullKey{pool, oid, key}] = std::move(m);
  }

  void put_str(const std::string& pool, const std::string& oid,
               const std::string& key, const std::string& s,
               uint8_t assert_mode = ASSERT_NONE) {
    ceph::bufferlist bl;
    bl.append(s);
    put(pool, oid, key, std::move(bl), assert_mode);
  }

  void del(const std::string& pool, const std::string& oid,
           const std::string& key, uint8_t assert_mode = ASSERT_NONE) {
    PrewriteMutation m;
    m.key = key;
    m.lock_type = LOCK_DELETE;
    m.assert_mode = assert_mode;
    writes_[FullKey{pool, oid, key}] = std::move(m);
  }

  void lock_key(const std::string& pool, const std::string& oid,
                const std::string& key) {
    FullKey fk{pool, oid, key};
    if (writes_.count(fk)) return;
    PrewriteMutation m;
    m.key = key;
    m.lock_type = LOCK_ONLY;
    writes_[fk] = std::move(m);
  }

  int get_with_ts(const std::string& pool, const std::string& oid,
                  const std::string& key, ceph::bufferlist& out_val,
                  bool& found, uint64_t& out_commit_ts) {
    out_commit_ts = 0;
    FullKey fk{pool, oid, key};
    auto wit = writes_.find(fk);
    if (wit != writes_.end() && wit->second.lock_type != LOCK_ONLY) {
      if (wit->second.lock_type == LOCK_DELETE) {
        found = false;
        out_val.clear();
        out_commit_ts = start_ts_;
        return 0;
      }
      found = true;
      out_val = wit->second.value;
      out_commit_ts = start_ts_;
      return 0;
    }

    for (int attempt = 0; attempt < 400; ++attempt) {
      GetOp op;
      op.key = key;
      op.read_ts = start_ts_;
      GetReply rep;
      int r = client_.rpc_get(pool, oid, op, rep);
      if (r < 0) return r;
      if (rep.status == STATUS_FOUND) {
        found = true;
        out_commit_ts = rep.commit_ts;
        out_val = std::move(rep.value);
        return 0;
      }
      if (rep.status == STATUS_NOT_FOUND) {
        found = false;
        out_commit_ts = rep.commit_ts;
        out_val.clear();
        return 0;
      }
      if (rep.status == STATUS_LOCKED) {
        stats_.locks_resolved++;
        int rr = client_.resolve_blocking_lock(KeyRef{pool, oid, key},
                                               rep.blocking_lock, start_ts_);
        if (rr < 0 && rr != -EAGAIN) return rr;
        continue;
      }
      return -EIO;
    }
    return -ETIMEDOUT;
  }

  int get(const std::string& pool, const std::string& oid,
          const std::string& key, ceph::bufferlist& out_val, bool& found) {
    uint64_t ignored_cts = 0;
    return get_with_ts(pool, oid, key, out_val, found, ignored_cts);
  }

  int scan(const std::string& pool, const std::string& oid,
           const std::string& prefix,
           std::map<std::string, ceph::bufferlist>& out_items,
           uint32_t max_items = 1000) {
    out_items.clear();
    for (int attempt = 0; attempt < 400; ++attempt) {
      ScanOp op;
      op.prefix = prefix;
      op.read_ts = start_ts_;
      op.max_items = max_items;
      ScanReply rep;
      int r = client_.rpc_scan(pool, oid, op, rep);
      if (r < 0) return r;
      if (rep.status == STATUS_LOCKED) {
        stats_.locks_resolved++;
        int rr = client_.resolve_blocking_lock(KeyRef{pool, oid, rep.locked_key},
                                               rep.blocking_lock, start_ts_);
        if (rr < 0 && rr != -EAGAIN) return rr;
        continue;
      }
      out_items = std::move(rep.items);
      for (const auto& [fk, mut] : writes_) {
        if (fk.pool == pool && fk.oid == oid && fk.key.rfind(prefix, 0) == 0) {
          if (mut.lock_type == LOCK_DELETE) {
            out_items.erase(fk.key);
          } else if (mut.lock_type == LOCK_PUT) {
            out_items[fk.key] = mut.value;
          }
        }
      }
      return 0;
    }
    return -ETIMEDOUT;
  }

  // Commit with 1PC fast path, TiKV Async Commit (+ max_commit_ts bound), or 2PC.
  // Sets stats_.outcome accurately to COMMITTED, ABORTED, or UNKNOWN.
  int commit(std::function<void()> after_primary_prewrite = nullptr) {
    if (writes_.empty()) {
      stats_.outcome = TxnOutcome::COMMITTED;
      return 0;
    }

    std::map<ObjLoc, std::vector<PrewriteMutation>> by_obj;
    for (const auto& [fk, mut] : writes_) {
      by_obj[ObjLoc{fk.pool, fk.oid}].push_back(mut);
    }

    auto first_it = by_obj.begin();
    ObjLoc primary_loc = first_it->first;
    KeyRef primary_ref{primary_loc.pool, primary_loc.oid, first_it->second[0].key};

    std::vector<KeyRef> secondaries;
    for (const auto& [loc, muts] : by_obj) {
      for (const auto& m : muts) {
        if (loc == primary_loc && m.key == primary_ref.key) continue;
        secondaries.push_back(KeyRef{loc.pool, loc.oid, m.key});
      }
    }

    const bool single_obj = (by_obj.size() == 1);
    const bool try_1pc = single_obj && allow_one_pc_;
    const bool try_async = (!try_1pc) && use_async_commit_;

    // Fetch max_commit_ts bound from TSO whenever using Async Commit or 1PC
    uint64_t max_commit_ts = 0;
    if (try_1pc || try_async) {
      int r = client_.alloc_ts(max_commit_ts);
      if (r < 0) {
        stats_.outcome = TxnOutcome::ABORTED;
        return r;
      }
    }

    std::vector<ObjLoc> ordered_objs;
    ordered_objs.push_back(primary_loc);
    for (const auto& [loc, _] : by_obj) {
      if (!(loc == primary_loc)) ordered_objs.push_back(loc);
    }

    std::vector<ObjLoc> prewritten_objs;
    std::map<ObjLoc, std::pair<uint32_t, uint32_t>> unsynced_objs;
    uint64_t final_min_commit_ts = start_ts_ + 1;
    bool fell_back_2pc = false;

    for (size_t idx = 0; idx < ordered_objs.size(); ++idx) {
      const ObjLoc& loc = ordered_objs[idx];
      bool done = false;
      for (int attempt = 0; attempt < 400 && !done; ++attempt) {
        PrewriteOp pop;
        pop.mutations = by_obj[loc];
        pop.primary = primary_ref;
        pop.start_ts = start_ts_;
        pop.ttl_ms = ttl_ms_;
        pop.use_async_commit = try_async && !fell_back_2pc;
        pop.try_one_pc = try_1pc && !fell_back_2pc;
        pop.min_commit_ts = final_min_commit_ts;
        pop.max_commit_ts = max_commit_ts;
        if (loc == primary_loc && pop.use_async_commit) {
          pop.secondaries = secondaries;
        }

        PrewriteReply prep;
        int r = client_.rpc_prewrite(loc.pool, loc.oid, pop, prep);
        if (r < 0) {
          const bool ambiguous_commit_point =
              pop.try_one_pc ||
              (pop.use_async_commit && idx + 1 == ordered_objs.size());
          if (ambiguous_commit_point) {
            stats_.outcome = TxnOutcome::UNKNOWN;
            return r;
          }
          bool committed_anyway = rollback_objs(prewritten_objs, by_obj);
          stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
          return r;
        }
        if (prep.status == STATUS_ONE_PC_COMMITTED || prep.status == STATUS_ALREADY_COMMITTED) {
          stats_.used_one_pc = (prep.status == STATUS_ONE_PC_COMMITTED);
          stats_.commit_ts = prep.one_pc_commit_ts;
          stats_.outcome = TxnOutcome::COMMITTED;
          return 0;
        }
        if (prep.status == STATUS_OK) {
          if (prep.fell_back_2pc) {
            fell_back_2pc = true;
            stats_.fell_back_2pc = true;
            if (prep.cur_interval > 0) {
              unsynced_objs[loc] = {prep.cur_pg_seed, prep.cur_interval};
            }
          }
          final_min_commit_ts = std::max(final_min_commit_ts, prep.min_commit_ts);
          prewritten_objs.push_back(loc);
          if (idx == 0 && after_primary_prewrite) {
            after_primary_prewrite();
          }
          done = true;
          break;
        }
        if (prep.status == STATUS_LOCKED) {
          stats_.locks_resolved++;
          int rr = client_.resolve_blocking_lock(
              KeyRef{loc.pool, loc.oid, prep.conflict_key},
              prep.blocking_lock, start_ts_);
          if (rr < 0 && rr != -EAGAIN) {
            bool committed_anyway = rollback_objs(prewritten_objs, by_obj);
            stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
            return rr;
          }
          continue;
        }
        // Definite conflict / assertion failure -> rollback any already-prewritten objects
        bool committed_anyway = rollback_objs(prewritten_objs, by_obj);
        stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
        if (prep.status == STATUS_ALREADY_EXISTS) return -EEXIST;
        if (prep.status == STATUS_NOT_EXISTS) return -ENOENT;
        return -ECANCELED;
      }
      if (!done) {
        bool committed_anyway = rollback_objs(prewritten_objs, by_obj);
        stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
        return -ETIMEDOUT;
      }
    }

    // Phase 2: Commit!
    uint64_t commit_ts = 0;
    if (try_async && !fell_back_2pc && final_min_commit_ts <= max_commit_ts) {
      commit_ts = final_min_commit_ts;
      stats_.used_async_commit = true;
      stats_.commit_ts = commit_ts;
    } else {
      int r = client_.alloc_ts(commit_ts, final_min_commit_ts);
      if (r < 0) {
        bool committed_anyway = rollback_objs(prewritten_objs, by_obj);
        stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
        return r;
      }
      stats_.commit_ts = commit_ts;
    }

    // Commit primary first (linearization point for 2PC; finalizes lock cleanup for Async Commit)
    {
      CommitOp cop;
      for (const auto& m : by_obj[primary_loc]) cop.keys.push_back(m.key);
      cop.start_ts = start_ts_;
      cop.commit_ts = commit_ts;
      CommitReply crep;
      int r = client_.rpc_commit(primary_loc.pool, primary_loc.oid, cop, crep);
      if (r < 0) {
        // Under Async Commit all prewrites already succeeded; under 2PC primary commit
        // reply was lost in flight -> outcome is UNKNOWN to the client!
        stats_.outcome = TxnOutcome::UNKNOWN;
        return r;
      }
      if (crep.status == STATUS_ROLLED_BACK || crep.status == STATUS_LOCK_NOT_FOUND) {
        (void)rollback_objs(prewritten_objs, by_obj);
        stats_.outcome = TxnOutcome::ABORTED;
        return -ECANCELED;
      }
      if (crep.status == STATUS_ALREADY_COMMITTED) {
        commit_ts = crep.commit_ts;
        stats_.commit_ts = commit_ts;
      }
    }

    // Primary is durably committed!
    stats_.outcome = TxnOutcome::COMMITTED;

    // Commit secondaries (best-effort; readers resolve any straggler via CheckTxnStatus)
    for (size_t idx = 1; idx < ordered_objs.size(); ++idx) {
      const ObjLoc& loc = ordered_objs[idx];
      CommitOp cop;
      for (const auto& m : by_obj[loc]) cop.keys.push_back(m.key);
      cop.start_ts = start_ts_;
      cop.commit_ts = commit_ts;
      CommitReply crep;
      (void)client_.rpc_commit(loc.pool, loc.oid, cop, crep);
    }

    // Lazily re-sync any objects that fell back due to an unsynced PG peering interval
    // so subsequent transactions automatically regain 1PC / Async Commit fast path!
    if (auto_sync_after_fallback_ && !unsynced_objs.empty()) {
      for (const auto& [loc, seed_iv] : unsynced_objs) {
        (void)client_.sync_object_interval(loc.pool, loc.oid, seed_iv.first, seed_iv.second);
      }
    }

    return 0;
  }

 private:
  // Returns true if any object reported STATUS_ALREADY_COMMITTED during rollback.
  bool rollback_objs(const std::vector<ObjLoc>& objs,
                     const std::map<ObjLoc, std::vector<PrewriteMutation>>& by_obj) {
    bool saw_committed = false;
    for (const auto& loc : objs) {
      RollbackOp rop;
      for (const auto& m : by_obj.at(loc)) rop.keys.push_back(m.key);
      rop.start_ts = start_ts_;
      RollbackReply rrep;
      int r = client_.rpc_rollback(loc.pool, loc.oid, rop, rrep);
      if (r == 0 && rrep.status == STATUS_ALREADY_COMMITTED) {
        saw_committed = true;
      }
    }
    return saw_committed;
  }

  PercolatorClient& client_;
  bool use_async_commit_;
  bool allow_one_pc_;
  uint64_t ttl_ms_;
  bool auto_sync_after_fallback_;
  uint64_t start_ts_ = 0;
  std::map<FullKey, PrewriteMutation> writes_;
  TxnStats stats_;
};

// Automatic Snapshot Isolation conflict-retry runner
template <typename Fn>
inline int run_percolator_txn(PercolatorClient& client, Fn&& fn,
                              int max_retries = 20,
                              bool use_async_commit = true,
                              bool allow_one_pc = true,
                              TxnStats* out_stats = nullptr) {
  for (int attempt = 0; attempt < max_retries; ++attempt) {
    PercolatorTxn txn(client, use_async_commit, allow_one_pc);
    int r = txn.begin();
    if (r < 0) return r;
    r = fn(txn);
    if (r == -ECANCELED || r == -EAGAIN) {
      std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (r < 0) return r;
    r = txn.commit();
    if (r == -ECANCELED || r == -EAGAIN) {
      std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (out_stats) {
      *out_stats = txn.stats();
      out_stats->retries = static_cast<uint32_t>(attempt);
    }
    return r;
  }
  return -ECANCELED;
}

} // namespace cls::percolator

#endif // CEPH_CLS_PERCOLATOR_CLIENT_H
