// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
//
// Multi-RADOS Percolator OSD Object Class (cls_percolator)
// Implements TiKV-inspired Percolator 2PC, Async Commit (with peering-interval-tagged
// Concurrency Manager max_ts and max_commit_ts TSO bounding), 1PC, Overlapped Rollback
// protection, crash recovery (CheckTxnStatus / CheckSecondaryLocks / ResolveLock),
// MVCC GC, and linearizable RADOS-backed TSO allocation.

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <errno.h>
#include <limits>
#include <map>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "objclass/objclass.h"
#include "osd/osd_types.h"
#include "cls/percolator/cls_percolator_types.h"

CLS_VER(1, 0)
CLS_NAME(percolator)

using ceph::bufferlist;
using namespace cls::percolator;

namespace {

constexpr size_t SHORT_VALUE_LIMIT = 256;
constexpr const char* TSO_STATE_KEY = "T:state";

// Per-OSD in-memory Concurrency Manager tracking (pg_seed, synced_interval, max_ts)
// per (pool, oid).
//
// Safety invariant (verified in OctoStrange rados_percolator P model):
//   - Async Commit and 1PC are permitted ONLY when:
//       entry.pg_seed == cur_pg_seed && entry.synced_interval == cur_interval (&& cur_interval > 0).
//   - Reads (get/scan) and commits update max_ts = max(max_ts, ts), but NEVER flip
//     synced_interval! Thus stale readers (M1), in-flight 2PC commits (M3), A->B->A
//     failovers with stale RAM (M2), PG splits (morepggrow), and newly created objects
//     after -ENOENT reads (M4) all safely fall back to 2PC until an explicit post-interval
//     sync_max_ts(expected_pg_seed, expected_interval, fresh_tso) succeeds.
struct CmEntry {
  uint32_t pg_seed = 0;
  uint32_t synced_interval = 0;
  uint64_t max_ts = 0;
};

std::mutex g_cm_mu;
std::unordered_map<std::string, CmEntry> g_cm_map;

uint64_t now_epoch_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

std::string obj_cm_key(cls_method_context_t hctx) {
  const object_info_t& oi = cls_get_object_info(hctx);
  return std::to_string(oi.soid.pool) + "/" + oi.soid.oid.name;
}

void current_pg_interval(cls_method_context_t hctx, uint32_t& pg_seed, uint32_t& interval) {
  int64_t pool = 0;
  pg_seed = 0;
  interval = 0;
  cls_get_pg_interval(hctx, &pool, &pg_seed, &interval);
}

// Inspect current Concurrency Manager state for this object in the active PG interval.
bool cm_check_synced(cls_method_context_t hctx, uint32_t& cur_seed,
                     uint32_t& cur_interval, uint64_t& out_max_ts) {
  current_pg_interval(hctx, cur_seed, cur_interval);
  std::lock_guard<std::mutex> lk(g_cm_mu);
  auto it = g_cm_map.find(obj_cm_key(hctx));
  if (it == g_cm_map.end()) {
    out_max_ts = 0;
    return false;
  }
  const CmEntry& e = it->second;
  if (e.pg_seed == cur_seed && e.synced_interval == cur_interval && cur_interval > 0) {
    out_max_ts = e.max_ts;
    return true;
  }
  // Unsynced in the current PG interval (restart, A->B->A failover, PG split, or fresh obj)
  out_max_ts = (e.pg_seed == cur_seed && e.synced_interval == 0) ? e.max_ts : 0;
  return false;
}

// Update max_ts on read/commit/1PC WITHOUT flipping synced_interval.
uint64_t cm_update_max_ts(cls_method_context_t hctx, uint64_t ts) {
  uint32_t cur_seed = 0, cur_interval = 0;
  current_pg_interval(hctx, cur_seed, cur_interval);
  std::lock_guard<std::mutex> lk(g_cm_mu);
  CmEntry& e = g_cm_map[obj_cm_key(hctx)];
  // If this object belongs to a different PG interval than previously synced, clear
  // stale synced state so we never accidentally treat stale RAM as synced.
  if (e.synced_interval != 0 &&
      (e.pg_seed != cur_seed || e.synced_interval != cur_interval)) {
    e.pg_seed = cur_seed;
    e.synced_interval = 0;
    e.max_ts = 0;
  } else if (e.synced_interval == 0) {
    e.pg_seed = cur_seed;
  }
  if (ts > e.max_ts) {
    e.max_ts = ts;
  }
  return e.max_ts;
}

uint64_t cm_reset_unsynced(cls_method_context_t hctx) {
  uint32_t cur_seed = 0, cur_interval = 0;
  current_pg_interval(hctx, cur_seed, cur_interval);
  std::lock_guard<std::mutex> lk(g_cm_mu);
  CmEntry& e = g_cm_map[obj_cm_key(hctx)];
  e.pg_seed = cur_seed;
  e.synced_interval = 0;
  e.max_ts = 0;
  return 0ULL;
}

std::string hex_inv_ts(uint64_t ts) {
  char buf[17];
  std::snprintf(buf, sizeof(buf), "%016llx",
                static_cast<unsigned long long>(~ts));
  return std::string(buf, 16);
}

bool parse_inv_ts(const std::string& suffix, uint64_t& out_ts) {
  if (suffix.size() != 16) return false;
  unsigned long long inv = 0;
  if (std::sscanf(suffix.c_str(), "%16llx", &inv) != 1) return false;
  out_ts = ~static_cast<uint64_t>(inv);
  return true;
}

std::string len_key(const std::string& key) {
  char buf[12];
  std::snprintf(buf, sizeof(buf), "%08zx:", key.size());
  return std::string(buf) + key;
}

std::string lock_omap_key(const std::string& key) {
  return "L:" + len_key(key);
}

std::string write_prefix(const std::string& key) {
  return "W:" + len_key(key) + ":";
}

std::string write_omap_key(const std::string& key, uint64_t commit_ts) {
  return write_prefix(key) + hex_inv_ts(commit_ts);
}

std::string data_prefix(const std::string& key) {
  return "D:" + len_key(key) + ":";
}

std::string data_omap_key(const std::string& key, uint64_t start_ts) {
  return data_prefix(key) + hex_inv_ts(start_ts);
}

std::string dir_omap_key(const std::string& key) {
  return "K:" + key;
}

int read_lock(cls_method_context_t hctx, const std::string& key,
              LockRecord& out_lock, bool& exists) {
  bufferlist bl;
  int r = cls_cxx_map_get_val(hctx, lock_omap_key(key), &bl);
  if (r == -ENOENT || r == -ENODATA) {
    exists = false;
    return 0;
  }
  if (r < 0) return r;
  try {
    auto it = bl.cbegin();
    decode(out_lock, it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  exists = true;
  return 0;
}

int write_lock(cls_method_context_t hctx, const std::string& key,
               const LockRecord& lock) {
  bufferlist bl;
  encode(lock, bl);
  return cls_cxx_map_set_val(hctx, lock_omap_key(key), &bl);
}

int read_write_at(cls_method_context_t hctx, const std::string& key,
                  uint64_t ts, WriteRecord& out_w, bool& exists) {
  bufferlist bl;
  int r = cls_cxx_map_get_val(hctx, write_omap_key(key, ts), &bl);
  if (r == -ENOENT || r == -ENODATA) {
    exists = false;
    return 0;
  }
  if (r < 0) return r;
  try {
    auto it = bl.cbegin();
    decode(out_w, it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  exists = true;
  return 0;
}

int put_write_at(cls_method_context_t hctx, const std::string& key,
                 uint64_t ts, const WriteRecord& w) {
  bufferlist bl;
  encode(w, bl);
  int r = cls_cxx_map_set_val(hctx, write_omap_key(key, ts), &bl);
  if (r < 0) return r;
  bufferlist mark;
  mark.append("1", 1);
  return cls_cxx_map_set_val(hctx, dir_omap_key(key), &mark);
}

// Stream writes in descending commit_ts order starting strictly after `start_after`.
// Calls `visitor(commit_ts, WriteRecord)` and stops immediately when visitor returns false.
// Unbounded across arbitrary MVCC history depth (O(1) for point reads and recent checks).
template <typename Visitor>
int visit_writes_desc(cls_method_context_t hctx, const std::string& key,
                      std::string start_after, Visitor&& visitor,
                      uint64_t batch_size = 64) {
  const std::string pfx = write_prefix(key);
  bool more = true;
  while (more) {
    std::map<std::string, bufferlist> vals;
    int r = cls_cxx_map_get_vals(hctx, start_after, pfx, batch_size, &vals, &more);
    if (r == -ENOENT || r == -ENODATA) return 0;
    if (r < 0) return r;
    if (vals.empty()) break;
    for (const auto& [ok, bl] : vals) {
      start_after = ok;
      if (ok.size() != pfx.size() + 16) continue;
      uint64_t cts = 0;
      if (!parse_inv_ts(ok.substr(pfx.size()), cts)) continue;
      WriteRecord w;
      try {
        auto it = bl.cbegin();
        decode(w, it);
      } catch (const ceph::buffer::error&) {
        return -EIO;
      }
      if (!visitor(cts, w)) {
        return 0;
      }
    }
  }
  return 0;
}

// Find whether a transaction with `start_ts` already committed or rolled back.
// Because commit_ts > start_ts always and rollback records live at cts == start_ts,
// we stop immediately once cts < start_ts!
enum class TxnRecordKind { NONE, COMMITTED, ROLLED_BACK };

int find_txn_write_record(cls_method_context_t hctx, const std::string& key,
                          uint64_t start_ts, TxnRecordKind& out_kind,
                          uint64_t& out_commit_ts) {
  out_kind = TxnRecordKind::NONE;
  out_commit_ts = 0;
  return visit_writes_desc(hctx, key, "", [&](uint64_t cts, const WriteRecord& w) -> bool {
    if (cts < start_ts) {
      return false; // past start_ts: no commit or rollback for start_ts can exist older than this
    }
    if (w.start_ts == start_ts) {
      if (w.write_type == WRITE_ROLLBACK) {
        out_kind = TxnRecordKind::ROLLED_BACK;
      } else {
        out_kind = TxnRecordKind::COMMITTED;
        out_commit_ts = cts;
      }
      return false;
    }
    if (cts == start_ts && w.overlapped_rollback) {
      out_kind = TxnRecordKind::ROLLED_BACK;
      return false;
    }
    return true;
  });
}

// O(1) Snapshot Isolation read at `read_ts`: seeks directly to `write_omap_key(key, read_ts)`!
int resolve_visible_value(cls_method_context_t hctx, const std::string& key,
                          uint64_t read_ts, bool& found, uint64_t& out_commit_ts,
                          bufferlist& out_val) {
  found = false;
  out_commit_ts = 0;
  out_val.clear();

  // Fast exact check at cts == read_ts (since map_get_vals start_after is strictly >)
  WriteRecord exact;
  bool has_exact = false;
  int r = read_write_at(hctx, key, read_ts, exact, has_exact);
  if (r < 0) return r;
  if (has_exact && exact.write_type != WRITE_ROLLBACK) {
    out_commit_ts = read_ts;
    if (exact.write_type == WRITE_DELETE) {
      found = false;
      return 0;
    }
    if (exact.write_type == WRITE_PUT) {
      found = true;
      if (exact.has_short_value) {
        out_val = exact.short_value;
        return 0;
      }
      int dr = cls_cxx_map_get_val(hctx, data_omap_key(key, exact.start_ts), &out_val);
      if (dr == -ENOENT || dr == -ENODATA) {
        out_val.clear();
        return 0;
      }
      return dr;
    }
  }

  // Seek directly to entries strictly older than read_ts (larger inverted key!)
  int data_err = 0;
  r = visit_writes_desc(
      hctx, key, write_omap_key(key, read_ts),
      [&](uint64_t cts, const WriteRecord& w) -> bool {
        if (cts > read_ts) return true;
        if (w.write_type == WRITE_ROLLBACK) return true;
        out_commit_ts = cts;
        if (w.write_type == WRITE_DELETE) {
          found = false;
          return false;
        }
        if (w.write_type == WRITE_PUT) {
          found = true;
          if (w.has_short_value) {
            out_val = w.short_value;
            return false;
          }
          int dr = cls_cxx_map_get_val(hctx, data_omap_key(key, w.start_ts), &out_val);
          if (dr == -ENOENT || dr == -ENODATA) {
            out_val.clear();
          } else if (dr < 0) {
            data_err = dr;
          }
          return false;
        }
        return true;
      },
      16);
  if (r < 0) return r;
  return data_err;
}

bool lock_blocks_read(const LockRecord& lk, uint64_t read_ts) {
  if (lk.lock_type == LOCK_NONE) return false;
  if (lk.use_async_commit) {
    return lk.min_commit_ts <= read_ts || lk.start_ts <= read_ts;
  }
  return lk.start_ts <= read_ts;
}

// Helper for single-key rollback (shared by rollback, resolve_lock, check_txn_status, check_secondary_locks)
int do_rollback_key(cls_method_context_t hctx, const std::string& key,
                    uint64_t start_ts, bool skip_tombstone_bug,
                    bool clobber_overlapped_bug, uint8_t& out_status,
                    uint64_t& out_existing_commit_ts) {
  out_status = STATUS_OK;
  out_existing_commit_ts = 0;

  // 1. Check if already committed (non-rollback write with w.start_ts == start_ts)
  TxnRecordKind kind = TxnRecordKind::NONE;
  uint64_t existing_cts = 0;
  int r = find_txn_write_record(hctx, key, start_ts, kind, existing_cts);
  if (r < 0) return r;
  if (kind == TxnRecordKind::COMMITTED) {
    out_status = STATUS_ALREADY_COMMITTED;
    out_existing_commit_ts = existing_cts;
    return 0;
  }

  // 2. Remove our lock & uncommitted data if held by start_ts
  LockRecord lk;
  bool has_lock = false;
  r = read_lock(hctx, key, lk, has_lock);
  if (r < 0) return r;
  if (has_lock && lk.start_ts == start_ts) {
    r = cls_cxx_map_remove_key(hctx, lock_omap_key(key));
    if (r < 0 && r != -ENOENT) return r;
    int dr = cls_cxx_map_remove_key(hctx, data_omap_key(key, start_ts));
    if (dr < 0 && dr != -ENOENT) return dr;
  }

  if (skip_tombstone_bug) {
    return 0;
  }

  // 3. Protect against Overlapped Rollback (preserve committed Write at commit_ts == start_ts)
  WriteRecord at_ts;
  bool has_at_ts = false;
  r = read_write_at(hctx, key, start_ts, at_ts, has_at_ts);
  if (r < 0) return r;
  if (has_at_ts && at_ts.write_type != WRITE_ROLLBACK && !clobber_overlapped_bug) {
    at_ts.overlapped_rollback = true;
    return put_write_at(hctx, key, start_ts, at_ts);
  }

  WriteRecord rb;
  rb.write_type = WRITE_ROLLBACK;
  rb.start_ts = start_ts;
  return put_write_at(hctx, key, start_ts, rb);
}

// Helper for single-key commit (shared by commit & resolve_lock)
int do_commit_key(cls_method_context_t hctx, const std::string& key,
                  uint64_t start_ts, uint64_t commit_ts,
                  uint8_t& out_status, uint64_t& out_commit_ts) {
  out_status = STATUS_OK;
  out_commit_ts = commit_ts;

  // 1. Check if lock belongs to start_ts
  LockRecord lk;
  bool has_lock = false;
  int r = read_lock(hctx, key, lk, has_lock);
  if (r < 0) return r;

  if (!has_lock || lk.start_ts != start_ts) {
    TxnRecordKind kind = TxnRecordKind::NONE;
    uint64_t existing_cts = 0;
    r = find_txn_write_record(hctx, key, start_ts, kind, existing_cts);
    if (r < 0) return r;
    if (kind == TxnRecordKind::ROLLED_BACK) {
      out_status = STATUS_ROLLED_BACK;
      return 0;
    }
    if (kind == TxnRecordKind::COMMITTED) {
      out_status = STATUS_ALREADY_COMMITTED;
      out_commit_ts = existing_cts;
      return 0;
    }
    out_status = STATUS_LOCK_NOT_FOUND;
    return 0;
  }

  // 2. Preserve any pre-existing rollback tombstone sitting at commit_ts
  bool overlap = false;
  WriteRecord existing;
  bool has_existing = false;
  r = read_write_at(hctx, key, commit_ts, existing, has_existing);
  if (r < 0) return r;
  if (has_existing && existing.write_type == WRITE_ROLLBACK) {
    overlap = true;
  }

  // 3. Remove lock and install WriteRecord atomically in this OSD op
  r = cls_cxx_map_remove_key(hctx, lock_omap_key(key));
  if (r < 0 && r != -ENOENT) return r;

  if (lk.lock_type != LOCK_ONLY) {
    WriteRecord w;
    w.write_type = (lk.lock_type == LOCK_DELETE) ? WRITE_DELETE : WRITE_PUT;
    w.start_ts = start_ts;
    w.overlapped_rollback = overlap;
    w.has_short_value = lk.has_short_value;
    w.short_value = lk.short_value;
    r = put_write_at(hctx, key, commit_ts, w);
    if (r < 0) return r;
  }
  // Updates max_ts WITHOUT flipping synced_interval (fixes M3!)
  cm_update_max_ts(hctx, commit_ts);
  return 0;
}

// ---- Class Method Implementations ----

int cls_percolator_tso_alloc(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  TsoAllocOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
  uint32_t batch = std::max<uint32_t>(1, std::min<uint32_t>(op.batch_size, 65536));

  uint64_t last_ts = 0;
  bufferlist bl;
  int r = cls_cxx_map_get_val(hctx, TSO_STATE_KEY, &bl);
  if (r == 0) {
    try {
      auto it = bl.cbegin();
      decode(last_ts, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
  } else if (r != -ENOENT && r != -ENODATA) {
    return r;
  }

  // Hybrid physical_ms << 18 | logical (TiKV PD TSO format), strictly monotonic
  uint64_t phys_base = now_epoch_ms() << 18;
  uint64_t start = std::max({last_ts + 1, phys_base, op.min_ts + 1});
  uint64_t next_last = start + batch - 1;

  bufferlist out_state;
  encode(next_last, out_state);
  r = cls_cxx_map_set_val(hctx, TSO_STATE_KEY, &out_state);
  if (r < 0) return r;

  TsoAllocReply reply;
  reply.base_ts = start;
  reply.count = batch;
  encode(reply, *out);
  return 0;
}

int cls_percolator_sync_max_ts(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  SyncMaxTsOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  uint32_t cur_seed = 0, cur_interval = 0;
  current_pg_interval(hctx, cur_seed, cur_interval);

  SyncMaxTsReply reply;
  reply.pg_seed = cur_seed;
  reply.interval = cur_interval;
  reply.status = STATUS_OK;

  if (op.reset_to_zero) {
    reply.current_max_ts = cm_reset_unsynced(hctx);
    encode(reply, *out);
    return 0;
  }

  // If caller supplied an expected PG peering interval (captured AFTER object existed
  // and BEFORE alloc_ts()), verify the PG has not changed interval in the meantime!
  if (op.expected_interval > 0 &&
      (op.expected_pg_seed != cur_seed || op.expected_interval != cur_interval)) {
    reply.status = STATUS_EPOCH_MISMATCH;
    uint32_t tmp_s = 0, tmp_i = 0;
    (void)cm_check_synced(hctx, tmp_s, tmp_i, reply.current_max_ts);
    encode(reply, *out);
    return 0;
  }

  if (op.new_max_ts > 0) {
    std::lock_guard<std::mutex> lk(g_cm_mu);
    CmEntry& e = g_cm_map[obj_cm_key(hctx)];
    if (e.synced_interval != 0 &&
        (e.pg_seed != cur_seed || e.synced_interval != cur_interval)) {
      e.max_ts = 0;
    }
    e.pg_seed = cur_seed;
    e.synced_interval = cur_interval;
    if (op.new_max_ts > e.max_ts) {
      e.max_ts = op.new_max_ts;
    }
    reply.current_max_ts = e.max_ts;
  } else {
    uint32_t tmp_s = 0, tmp_i = 0;
    (void)cm_check_synced(hctx, tmp_s, tmp_i, reply.current_max_ts);
  }

  encode(reply, *out);
  return 0;
}

int cls_percolator_prewrite(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  PrewriteOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  uint32_t cur_seed = 0, cur_interval = 0;
  uint64_t cur_max = 0;
  bool cm_synced = cm_check_synced(hctx, cur_seed, cur_interval, cur_max);

  PrewriteReply reply;
  reply.status = STATUS_OK;
  reply.cur_pg_seed = cur_seed;
  reply.cur_interval = cur_interval;

  // Phase A: Validate ALL mutations in this object atomically before mutating anything!
  bool all_already_committed = !op.mutations.empty();
  uint64_t idempotent_commit_ts = 0;

  for (const auto& mut : op.mutations) {
    // 1. Check existing lock
    LockRecord cur_lk;
    bool has_lk = false;
    int r = read_lock(hctx, mut.key, cur_lk, has_lk);
    if (r < 0) return r;
    if (has_lk) {
      if (cur_lk.start_ts == op.start_ts) {
        all_already_committed = false;
        continue; // idempotent retry of our own prewrite
      }
      reply.status = STATUS_LOCKED;
      reply.conflict_key = mut.key;
      reply.blocking_lock = cur_lk;
      encode(reply, *out);
      return 0;
    }

    // 2. Scan descending writes >= start_ts (plus 1 older non-rollback entry for ASSERT_*)
    bool found_rollback = false;
    bool found_own_commit = false;
    uint64_t own_commit_ts = 0;
    bool found_ww_conflict = false;
    bool latest_exists = false;
    bool latest_resolved = false;

    r = visit_writes_desc(
        hctx, mut.key, "",
        [&](uint64_t cts, const WriteRecord& w) -> bool {
          if (cts >= op.start_ts) {
            if (w.write_type == WRITE_ROLLBACK && w.start_ts == op.start_ts) {
              found_rollback = true;
              return false;
            }
            if (cts == op.start_ts && w.overlapped_rollback) {
              found_rollback = true;
              return false;
            }
            if (w.write_type != WRITE_ROLLBACK) {
              if (w.start_ts == op.start_ts) {
                found_own_commit = true;
                own_commit_ts = cts;
                return false;
              }
              found_ww_conflict = true;
              return false;
            }
            return true;
          }
          // cts < op.start_ts: only need the newest non-rollback write if assert_mode != NONE
          if (mut.assert_mode == ASSERT_NONE) {
            return false;
          }
          if (w.write_type != WRITE_ROLLBACK) {
            latest_exists = (w.write_type == WRITE_PUT);
            latest_resolved = true;
            return false;
          }
          return true;
        },
        32);
    if (r < 0) return r;

    if (found_rollback) {
      reply.status = STATUS_ROLLBACK_EXISTS;
      reply.conflict_key = mut.key;
      encode(reply, *out);
      return 0;
    }
    if (found_own_commit) {
      idempotent_commit_ts = own_commit_ts;
      continue;
    }
    all_already_committed = false;

    if (found_ww_conflict) {
      reply.status = STATUS_WRITE_CONFLICT;
      reply.conflict_key = mut.key;
      encode(reply, *out);
      return 0;
    }

    // 3. Check optional existence assertion against snapshot
    if (mut.assert_mode == ASSERT_NOT_EXISTS && latest_exists) {
      reply.status = STATUS_ALREADY_EXISTS;
      reply.conflict_key = mut.key;
      encode(reply, *out);
      return 0;
    }
    if (mut.assert_mode == ASSERT_EXISTS && (!latest_resolved || !latest_exists)) {
      reply.status = STATUS_NOT_EXISTS;
      reply.conflict_key = mut.key;
      encode(reply, *out);
      return 0;
    }
  }

  // Idempotent retry of an already-committed 1PC or 2PC/Async prewrite (safe under msgr-failures!)
  if (all_already_committed && idempotent_commit_ts > 0) {
    reply.status = op.try_one_pc ? STATUS_ONE_PC_COMMITTED : STATUS_ALREADY_COMMITTED;
    reply.one_pc_commit_ts = idempotent_commit_ts;
    reply.min_commit_ts = idempotent_commit_ts;
    encode(reply, *out);
    return 0;
  }

  // Phase B: Compute min_commit_ts from Concurrency Manager max_ts for Async Commit / 1PC
  uint64_t calc_min_ts = std::max({op.min_commit_ts, op.start_ts + 1, cur_max + 1});
  bool do_async = op.use_async_commit;
  bool do_1pc = op.try_one_pc;

  // Ceph PG peering-interval max_ts guard (fixes M1, M2 A->B->A, M3, M4 -ENOENT, and PG splits!):
  // If Concurrency Manager has not been explicitly synced from TSO in the current PG interval,
  // fall back safely to 2PC!
  if ((do_async || do_1pc) && !cm_synced && !op.allow_zero_max_ts_bug) {
    do_async = false;
    do_1pc = false;
    reply.fell_back_2pc = true;
  }

  // Enforce TiKV max_commit_ts TSO clock bound (ExternalConsistency invariant!)
  if ((do_async || do_1pc) && op.max_commit_ts > 0 && calc_min_ts > op.max_commit_ts) {
    do_async = false;
    do_1pc = false;
    reply.fell_back_2pc = true;
  }

  // Phase C: Apply 1PC direct commit OR write locks + data
  if (do_1pc) {
    uint64_t commit_ts = calc_min_ts;
    for (const auto& mut : op.mutations) {
      if (mut.lock_type == LOCK_ONLY) continue;
      bool overlap = false;
      WriteRecord existing;
      bool has_existing = false;
      int r = read_write_at(hctx, mut.key, commit_ts, existing, has_existing);
      if (r < 0) return r;
      if (has_existing && existing.write_type == WRITE_ROLLBACK) {
        overlap = true;
      }

      WriteRecord w;
      w.write_type = (mut.lock_type == LOCK_DELETE) ? WRITE_DELETE : WRITE_PUT;
      w.start_ts = op.start_ts;
      w.overlapped_rollback = overlap;
      if (mut.lock_type == LOCK_PUT) {
        if (mut.value.length() <= SHORT_VALUE_LIMIT) {
          w.has_short_value = true;
          w.short_value = mut.value;
        } else {
          w.has_short_value = false;
          bufferlist vcopy = mut.value;
          r = cls_cxx_map_set_val(hctx, data_omap_key(mut.key, op.start_ts), &vcopy);
          if (r < 0) return r;
        }
      }
      r = put_write_at(hctx, mut.key, commit_ts, w);
      if (r < 0) return r;
    }
    cm_update_max_ts(hctx, commit_ts);
    reply.status = STATUS_ONE_PC_COMMITTED;
    reply.one_pc_commit_ts = commit_ts;
    reply.min_commit_ts = commit_ts;
    encode(reply, *out);
    return 0;
  }

  const uint64_t now_ms = now_epoch_ms();
  for (const auto& mut : op.mutations) {
    LockRecord lk;
    lk.primary = op.primary;
    lk.start_ts = op.start_ts;
    lk.ttl_ms = op.ttl_ms;
    lk.created_ms = now_ms;
    lk.lock_type = mut.lock_type;
    lk.min_commit_ts = do_async ? calc_min_ts : std::max(op.min_commit_ts, op.start_ts + 1);
    lk.use_async_commit = do_async;
    if (do_async && mut.key == op.primary.key) {
      lk.secondaries = op.secondaries;
    }
    if (mut.lock_type == LOCK_PUT) {
      if (mut.value.length() <= SHORT_VALUE_LIMIT) {
        lk.has_short_value = true;
        lk.short_value = mut.value;
      } else {
        lk.has_short_value = false;
        bufferlist vcopy = mut.value;
        int dr = cls_cxx_map_set_val(hctx, data_omap_key(mut.key, op.start_ts), &vcopy);
        if (dr < 0) return dr;
      }
    }
    int lr = write_lock(hctx, mut.key, lk);
    if (lr < 0) return lr;
  }

  if (do_async) {
    cm_update_max_ts(hctx, calc_min_ts);
  }
  reply.min_commit_ts = do_async ? calc_min_ts : std::max(op.min_commit_ts, op.start_ts + 1);
  encode(reply, *out);
  return 0;
}

int cls_percolator_commit(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  CommitOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  CommitReply reply;
  reply.status = STATUS_OK;
  reply.commit_ts = op.commit_ts;

  for (const auto& k : op.keys) {
    uint8_t st = STATUS_OK;
    uint64_t cts = op.commit_ts;
    int r = do_commit_key(hctx, k, op.start_ts, op.commit_ts, st, cts);
    if (r < 0) return r;
    if (st != STATUS_OK && st != STATUS_ALREADY_COMMITTED) {
      reply.status = st;
      reply.failed_key = k;
      encode(reply, *out);
      return 0;
    }
    if (st == STATUS_ALREADY_COMMITTED) {
      reply.commit_ts = cts;
    }
  }
  encode(reply, *out);
  return 0;
}

int cls_percolator_rollback(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  RollbackOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  RollbackReply reply;
  reply.status = STATUS_OK;
  for (const auto& k : op.keys) {
    uint8_t st = STATUS_OK;
    uint64_t existing_cts = 0;
    int r = do_rollback_key(hctx, k, op.start_ts, op.skip_tombstone_bug,
                            op.clobber_overlapped_bug, st, existing_cts);
    if (r < 0) return r;
    if (st == STATUS_ALREADY_COMMITTED) {
      reply.status = STATUS_ALREADY_COMMITTED;
      reply.existing_commit_ts = existing_cts;
      encode(reply, *out);
      return 0;
    }
  }
  encode(reply, *out);
  return 0;
}

int cls_percolator_get(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  GetOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  // Update Concurrency Manager max_ts BEFORE checking locks/versions (NEVER flips synced_interval!)
  if (!op.skip_max_ts_update_bug) {
    cm_update_max_ts(hctx, op.read_ts);
  }

  GetReply reply;
  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;
  if (has_lk && lock_blocks_read(lk, op.read_ts)) {
    reply.status = STATUS_LOCKED;
    reply.blocking_lock = lk;
    encode(reply, *out);
    return 0;
  }

  bool found = false;
  uint64_t cts = 0;
  bufferlist val;
  r = resolve_visible_value(hctx, op.key, op.read_ts, found, cts, val);
  if (r < 0) return r;
  reply.status = found ? STATUS_FOUND : STATUS_NOT_FOUND;
  reply.commit_ts = cts;
  reply.value = std::move(val);
  encode(reply, *out);
  return 0;
}

int cls_percolator_scan(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  ScanOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  cm_update_max_ts(hctx, op.read_ts);

  ScanReply reply;
  reply.status = STATUS_OK;

  // Check any active locks matching prefix (even for keys never previously committed)
  {
    std::string start_after;
    bool more = true;
    while (more) {
      std::map<std::string, bufferlist> lvals;
      int r = cls_cxx_map_get_vals(hctx, start_after, "L:", 256, &lvals, &more);
      if (r == -ENOENT || r == -ENODATA) break;
      if (r < 0) return r;
      if (lvals.empty()) break;
      for (const auto& [lk_key, bl] : lvals) {
        start_after = lk_key;
        if (lk_key.size() < 11) continue;
        std::string raw_k = lk_key.substr(11);
        if (raw_k.rfind(op.prefix, 0) != 0) continue;
        LockRecord lk;
        try {
          auto it = bl.cbegin();
          decode(lk, it);
        } catch (const ceph::buffer::error&) {
          return -EIO;
        }
        if (lock_blocks_read(lk, op.read_ts)) {
          reply.status = STATUS_LOCKED;
          reply.locked_key = raw_k;
          reply.blocking_lock = lk;
          encode(reply, *out);
          return 0;
        }
      }
    }
  }

  // Enumerate all known keys under K:<prefix>
  const std::string dpfx = dir_omap_key(op.prefix);
  std::string start_after;
  bool more = true;
  while (more && reply.items.size() < op.max_items) {
    std::map<std::string, bufferlist> dvals;
    int r = cls_cxx_map_get_vals(hctx, start_after, dpfx, 256, &dvals, &more);
    if (r == -ENOENT || r == -ENODATA) break;
    if (r < 0) return r;
    if (dvals.empty()) break;
    for (const auto& [dk, _] : dvals) {
      start_after = dk;
      if (dk.size() < 2) continue;
      std::string raw_k = dk.substr(2);
      bool found = false;
      uint64_t cts = 0;
      bufferlist val;
      r = resolve_visible_value(hctx, raw_k, op.read_ts, found, cts, val);
      if (r < 0) return r;
      if (found) {
        reply.items[raw_k] = std::move(val);
        if (reply.items.size() >= op.max_items) break;
      }
    }
  }

  encode(reply, *out);
  return 0;
}

int cls_percolator_check_txn_status(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  CheckTxnStatusOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  CheckTxnStatusReply reply;

  // 1. Check primary lock
  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;

  if (has_lk && lk.start_ts == op.start_ts) {
    const uint64_t now_ms = now_epoch_ms();
    bool expired = (lk.ttl_ms == 0) || (now_ms >= lk.created_ms + lk.ttl_ms);
    // Allow expired rollback for normal 2PC locks OR when caller proved via
    // STATUS_NON_ASYNC_LOCK that a secondary fell back to 2PC (op.fallback_2pc == true)!
    bool treat_as_2pc = (!lk.use_async_commit) || op.fallback_2pc;
    if (expired && op.force_rollback_if_expired && treat_as_2pc) {
      uint8_t rb_st = STATUS_OK;
      uint64_t ex_cts = 0;
      r = do_rollback_key(hctx, op.key, op.start_ts, false, false, rb_st, ex_cts);
      if (r < 0) return r;
      if (rb_st == STATUS_ALREADY_COMMITTED) {
        reply.status = STATUS_COMMITTED;
        reply.commit_ts = ex_cts;
      } else {
        reply.status = STATUS_ROLLED_BACK;
      }
      encode(reply, *out);
      return 0;
    }
    if (treat_as_2pc && op.caller_start_ts > 0 &&
        lk.min_commit_ts < op.caller_start_ts + 1) {
      lk.min_commit_ts = op.caller_start_ts + 1;
      if (op.fallback_2pc) {
        lk.use_async_commit = false;
      }
      r = write_lock(hctx, op.key, lk);
      if (r < 0) return r;
    }
    reply.status = STATUS_LOCKED;
    reply.lock_ttl_ms = expired ? 0 : (lk.created_ms + lk.ttl_ms - now_ms);
    reply.min_commit_ts = lk.min_commit_ts;
    reply.lock = lk;
    encode(reply, *out);
    return 0;
  }

  // 2. Primary lock absent: inspect write log for committed or rolled-back status
  TxnRecordKind kind = TxnRecordKind::NONE;
  uint64_t existing_cts = 0;
  r = find_txn_write_record(hctx, op.key, op.start_ts, kind, existing_cts);
  if (r < 0) return r;
  if (kind == TxnRecordKind::COMMITTED) {
    reply.status = STATUS_COMMITTED;
    reply.commit_ts = existing_cts;
    encode(reply, *out);
    return 0;
  }
  if (kind == TxnRecordKind::ROLLED_BACK) {
    reply.status = STATUS_ROLLED_BACK;
    encode(reply, *out);
    return 0;
  }

  // 3. Neither locked nor in write log: install rollback tombstone to fence late primary prewrite!
  if (op.rollback_if_not_exist) {
    uint8_t rb_st = STATUS_OK;
    uint64_t ex_cts = 0;
    r = do_rollback_key(hctx, op.key, op.start_ts, false, false, rb_st, ex_cts);
    if (r < 0) return r;
    reply.status = STATUS_ROLLED_BACK;
  } else {
    reply.status = STATUS_NOT_FOUND;
  }
  encode(reply, *out);
  return 0;
}

int cls_percolator_check_secondary_locks(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  CheckSecondaryLocksOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  CheckSecondaryLocksReply reply;
  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;

  if (has_lk && lk.start_ts == op.start_ts) {
    if (!lk.use_async_commit) {
      // M5 fix (verified in rados_percolator P model):
      // Secondary fell back to 2PC! Do NOT roll it back here (primary may have already
      // committed via 2PC -> rolling back secondary here would violate Atomicity!).
      // Return STATUS_NON_ASYNC_LOCK so the resolver re-checks primary with fallback_2pc=true.
      reply.status = STATUS_NON_ASYNC_LOCK;
      encode(reply, *out);
      return 0;
    }
    reply.status = STATUS_LOCKED;
    reply.min_commit_ts = lk.min_commit_ts;
    encode(reply, *out);
    return 0;
  }

  TxnRecordKind kind = TxnRecordKind::NONE;
  uint64_t existing_cts = 0;
  r = find_txn_write_record(hctx, op.key, op.start_ts, kind, existing_cts);
  if (r < 0) return r;
  if (kind == TxnRecordKind::COMMITTED) {
    reply.status = STATUS_COMMITTED;
    reply.commit_ts = existing_cts;
    encode(reply, *out);
    return 0;
  }
  if (kind == TxnRecordKind::ROLLED_BACK) {
    reply.status = STATUS_ROLLED_BACK;
    encode(reply, *out);
    return 0;
  }

  // Secondary lock is missing & uncommitted: install rollback tombstone so late secondary
  // prewrite cannot succeed (TiKV Async Commit recovery rule)!
  uint8_t rb_st = STATUS_OK;
  uint64_t ex_cts = 0;
  r = do_rollback_key(hctx, op.key, op.start_ts, false, false, rb_st, ex_cts);
  if (r < 0) return r;
  reply.status = STATUS_MISSING;
  encode(reply, *out);
  return 0;
}

int cls_percolator_resolve_lock(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  ResolveLockOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  ResolveLockReply reply;
  if (op.commit_ts > 0) {
    uint64_t cts = op.commit_ts;
    int r = do_commit_key(hctx, op.key, op.start_ts, op.commit_ts, reply.status, cts);
    if (r < 0) return r;
  } else {
    uint64_t ex_cts = 0;
    int r = do_rollback_key(hctx, op.key, op.start_ts, false, false, reply.status, ex_cts);
    if (r < 0) return r;
  }
  encode(reply, *out);
  return 0;
}

int cls_percolator_gc(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  GcOp op;
  try {
    auto it = in->cbegin();
    decode(op, it);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  GcReply reply;
  std::vector<std::pair<uint64_t, WriteRecord>> to_remove;
  bool kept_first_below_safe = false;

  int r = visit_writes_desc(
      hctx, op.key, write_omap_key(op.key, op.safe_point),
      [&](uint64_t cts, const WriteRecord& w) -> bool {
        if (cts > op.safe_point) return true;
        if (!kept_first_below_safe && w.write_type != WRITE_ROLLBACK) {
          kept_first_below_safe = true;
          if (w.write_type == WRITE_PUT) {
            return true; // keep latest live version at/below safe_point
          }
        }
        to_remove.emplace_back(cts, w);
        return to_remove.size() < 4096;
      },
      256);
  if (r < 0) return r;

  // Also check exact safe_point entry
  {
    WriteRecord exact;
    bool has_exact = false;
    r = read_write_at(hctx, op.key, op.safe_point, exact, has_exact);
    if (r < 0) return r;
    if (has_exact) {
      if (exact.write_type == WRITE_ROLLBACK) {
        to_remove.emplace_back(op.safe_point, exact);
      } else if (exact.write_type == WRITE_PUT) {
        // Exact safe_point PUT supersedes everything strictly below safe_point!
        // Re-scan below safe_point without keeping another older PUT.
        to_remove.clear();
        r = visit_writes_desc(
            hctx, op.key, write_omap_key(op.key, op.safe_point),
            [&](uint64_t cts, const WriteRecord& w) -> bool {
              if (cts < op.safe_point) {
                to_remove.emplace_back(cts, w);
              }
              return to_remove.size() < 4096;
            },
            256);
        if (r < 0) return r;
      } else if (exact.write_type == WRITE_DELETE) {
        to_remove.emplace_back(op.safe_point, exact);
      }
    }
  }

  for (const auto& [cts, w] : to_remove) {
    int dr = cls_cxx_map_remove_key(hctx, write_omap_key(op.key, cts));
    if (dr == 0) reply.removed_writes++;
    if (w.write_type == WRITE_PUT && !w.has_short_value) {
      int ddr = cls_cxx_map_remove_key(hctx, data_omap_key(op.key, w.start_ts));
      if (ddr == 0) reply.removed_data++;
    }
  }

  encode(reply, *out);
  return 0;
}

} // anonymous namespace

CLS_INIT(percolator)
{
  CLS_LOG(10, "Loaded percolator OSD class (Multi-RADOS Percolator ACID transactions)");

  cls_handle_t h_class;
  cls_method_handle_t h_tso_alloc;
  cls_method_handle_t h_sync_max_ts;
  cls_method_handle_t h_prewrite;
  cls_method_handle_t h_commit;
  cls_method_handle_t h_rollback;
  cls_method_handle_t h_get;
  cls_method_handle_t h_scan;
  cls_method_handle_t h_check_txn_status;
  cls_method_handle_t h_check_secondary_locks;
  cls_method_handle_t h_resolve_lock;
  cls_method_handle_t h_gc;

  cls_register(ClassId::name, &h_class);
  ClassRegistrar<ClassId> cls(h_class);

  cls.register_cxx_method(method::tso_alloc, cls_percolator_tso_alloc, &h_tso_alloc);
  cls.register_cxx_method(method::sync_max_ts, cls_percolator_sync_max_ts, &h_sync_max_ts);
  cls.register_cxx_method(method::prewrite, cls_percolator_prewrite, &h_prewrite);
  cls.register_cxx_method(method::commit, cls_percolator_commit, &h_commit);
  cls.register_cxx_method(method::rollback, cls_percolator_rollback, &h_rollback);
  cls.register_cxx_method(method::get, cls_percolator_get, &h_get);
  cls.register_cxx_method(method::scan, cls_percolator_scan, &h_scan);
  cls.register_cxx_method(method::check_txn_status, cls_percolator_check_txn_status, &h_check_txn_status);
  cls.register_cxx_method(method::check_secondary_locks, cls_percolator_check_secondary_locks, &h_check_secondary_locks);
  cls.register_cxx_method(method::resolve_lock, cls_percolator_resolve_lock, &h_resolve_lock);
  cls.register_cxx_method(method::gc, cls_percolator_gc, &h_gc);
}
