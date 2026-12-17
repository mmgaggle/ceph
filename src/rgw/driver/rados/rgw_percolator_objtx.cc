// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "rgw_percolator_objtx.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <errno.h>
#include <thread>

#include "common/ceph_time.h"
#include "rgw_common.h"
#include "rgw_rados.h"
#include "rgw_sal_rados.h"
#include "rgw_string.h"

namespace rgw::percolator {

namespace {

constexpr int kDefaultObjTxRetries = 24;
constexpr int kDefaultObjCoordRetries = 32;
constexpr int kSnapshotReadRetries = 8;

constexpr const char* kOlhKey = "olh";
constexpr const char* kOlhTagKey = "olh_tag";
constexpr const char* kObjTxRecordKey = "record";
constexpr const char* kObjTxStateKey = "state";
constexpr const char* kTailGenRecordKey = "record";
constexpr const char* kTailGenStatusKey = "status";

std::string objtx_tag_key(const std::string& head_tag) {
  return "tag:" + head_tag;
}

// For explicit_start_ts transitions (no silent retry), distinguish genuine
// Snapshot Isolation Write-Write conflicts (-ECANCELED) from backend/TSO
// unavailability (-ERR_SERVICE_UNAVAILABLE).
int map_transition_error(int r, rados::percolator::TxnOutcome outcome) {
  if ((r == -ECANCELED || r == -EAGAIN || r == -ESTALE) &&
      outcome == rados::percolator::TxnOutcome::ABORTED) {
    return -ECANCELED;
  }
  return map_backend_error(r);
}

bool olh_is_active(bool found, const ObjCoordState& olh) {
  return found && (olh.exists || olh.delete_marker || !olh.current_instance.empty());
}

// Keep Percolator retryable errnos intact inside Core::run_txn() closures while
// translating backend/pool unavailability (notably -ENOENT when the coordinator
// pool is absent) to -ERR_SERVICE_UNAVAILABLE so run_txn() never mistakes a
// backend -ENOENT for a logical 404.
int map_in_txn_err(int r) {
  if (r >= 0 || r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
    return r;
  }
  return map_backend_error(r);
}

int read_olh_in_txn(rados::percolator::Txn& txn,
                    const std::string& pool,
                    const std::string& olh_oid,
                    ObjCoordState& out_olh,
                    bool& out_found,
                    uint64_t* out_commit_ts = nullptr,
                    std::string* out_tag = nullptr) {
  out_olh = ObjCoordState{};
  out_found = false;
  if (out_commit_ts) {
    *out_commit_ts = 0;
  }
  if (out_tag) {
    out_tag->clear();
  }
  ceph::bufferlist olh_val;
  ReadState st = ReadState::ABSENT;
  uint64_t cts = 0;
  int r = txn_get_state(txn, pool, olh_oid, kOlhKey, olh_val, st, &cts);
  if (r < 0) {
    return map_in_txn_err(r);
  }
  if (out_commit_ts) {
    *out_commit_ts = cts;
  }
  if (st == ReadState::FOUND && olh_val.length() > 0) {
    try {
      auto it = olh_val.cbegin();
      decode(out_olh, it);
      out_found = true;
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
  }
  if (out_tag) {
    ceph::bufferlist tag_bl;
    ReadState tst = ReadState::ABSENT;
    r = txn_get_state(txn, pool, olh_oid, kOlhTagKey, tag_bl, tst);
    if (r < 0) {
      return map_in_txn_err(r);
    }
    if (tst == ReadState::FOUND) {
      *out_tag = tag_bl.to_str();
    }
  }
  return 0;
}

int ensure_olh_tag_in_txn(rados::percolator::Txn& txn,
                          const std::string& pool,
                          const std::string& olh_oid,
                          bool cur_olh_found,
                          const ObjCoordState& cur_olh,
                          const std::string& cur_tag,
                          std::string& out_tag) {
  if (olh_is_active(cur_olh_found, cur_olh) && !cur_tag.empty()) {
    out_tag = cur_tag;
    return 0;
  }
  out_tag = "perc-" + std::to_string(txn.start_ts());
  return txn.put_str(pool, olh_oid, kOlhTagKey, out_tag);
}

int stage_coord_writes(rados::percolator::Txn& txn,
                       const std::string& pool,
                       const std::string& bucket_id,
                       const std::string& key,
                       const std::string& instance,
                       const ObjCoordState& rec,
                       uint8_t target) {
  const std::string obj_oid = s3_obj_oid(bucket_id, key);
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  const std::string subkey = normalize_instance(instance);

  if (target & TARGET_OBJ) {
    int r = 0;
    if (rec.exists) {
      ceph::bufferlist rbl;
      encode(rec, rbl);
      r = txn.put(pool, obj_oid, subkey, std::move(rbl));
    } else {
      r = txn.del(pool, obj_oid, subkey);
    }
    if (r < 0) {
      return r;
    }
  }
  if (target & TARGET_OLH) {
    ObjCoordState orec = rec;
    orec.instance = subkey;
    ceph::bufferlist obl;
    encode(orec, obl);
    int r = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

int read_objtx_in_txn(rados::percolator::Txn& txn,
                      const std::string& pool,
                      const std::string& oid,
                      PercolatorObjTxRecord& out_rec,
                      bool& out_found) {
  out_rec = PercolatorObjTxRecord{};
  out_found = false;
  ceph::bufferlist bl;
  ReadState st = ReadState::ABSENT;
  int r = txn_get_state(txn, pool, oid, kObjTxRecordKey, bl, st);
  if (r < 0) {
    return map_in_txn_err(r);
  }
  if (st != ReadState::FOUND) {
    return 0;
  }
  try {
    auto it = bl.cbegin();
    decode(out_rec, it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  out_found = true;
  return 0;
}

int write_objtx_in_txn(rados::percolator::Txn& txn,
                       const std::string& pool,
                       const std::string& oid,
                       const PercolatorObjTxRecord& rec) {
  ceph::bufferlist bl;
  encode(rec, bl);
  int r = txn.put(pool, oid, kObjTxRecordKey, std::move(bl));
  if (r < 0) {
    return r;
  }
  r = txn.put_str(pool, oid, kObjTxStateKey, objtx_state_to_str(rec.get_state()));
  if (r < 0) {
    return r;
  }
  if (!rec.head_tag.empty()) {
    r = txn.put_str(pool, oid, objtx_tag_key(rec.head_tag),
                    objtx_state_to_str(rec.get_state()));
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

int read_tailgen_in_txn(rados::percolator::Txn& txn,
                        const std::string& pool,
                        const std::string& oid,
                        PercolatorTailGenRecord& out_rec,
                        bool& out_found) {
  out_rec = PercolatorTailGenRecord{};
  out_found = false;
  ceph::bufferlist bl;
  ReadState st = ReadState::ABSENT;
  int r = txn_get_state(txn, pool, oid, kTailGenRecordKey, bl, st);
  if (r < 0) {
    return map_in_txn_err(r);
  }
  if (st != ReadState::FOUND) {
    return 0;
  }
  try {
    auto it = bl.cbegin();
    decode(out_rec, it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  out_found = true;
  return 0;
}

int write_tailgen_in_txn(rados::percolator::Txn& txn,
                         const std::string& pool,
                         const std::string& oid,
                         const PercolatorTailGenRecord& rec) {
  ceph::bufferlist bl;
  encode(rec, bl);
  int r = txn.put(pool, oid, kTailGenRecordKey, std::move(bl));
  if (r < 0) {
    return r;
  }
  return txn.put_str(pool, oid, kTailGenStatusKey,
                     tailgen_status_to_str(rec.get_status()));
}

uint64_t next_monotonic_epoch(std::optional<uint64_t> requested_epoch,
                              uint64_t prev_epoch) {
  if (requested_epoch && *requested_epoch > 0) {
    return *requested_epoch;
  }
  const uint64_t now_ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          ceph::real_clock::now().time_since_epoch()).count());
  return std::max(now_ns, prev_epoch + 1);
}

struct ActiveRadosRegistry {
  std::mutex mu;
  RGWRados* active_store = nullptr;

  static ActiveRadosRegistry& instance() {
    static auto* reg = new ActiveRadosRegistry();
    return *reg;
  }
};

} // anonymous namespace

void register_active_rados(RGWRados* store) {
  if (!store) {
    return;
  }
  auto& reg = ActiveRadosRegistry::instance();
  std::lock_guard lk(reg.mu);
  reg.active_store = store;
}

void unregister_active_rados(RGWRados* store) {
  auto& reg = ActiveRadosRegistry::instance();
  std::lock_guard lk(reg.mu);
  if (!store || reg.active_store == store) {
    reg.active_store = nullptr;
  }
}

int get_percolator_core_from_driver(
    const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver,
    std::shared_ptr<Core>& out_core) {
  out_core.reset();
  if (auto* rs = dynamic_cast<rgw::sal::RadosStore*>(driver); rs && rs->getRados()) {
    return rs->getRados()->get_percolator_core(dpp, out_core);
  }
  RGWRados* fallback_store = nullptr;
  {
    auto& reg = ActiveRadosRegistry::instance();
    std::lock_guard lk(reg.mu);
    fallback_store = reg.active_store;
  }
  if (fallback_store) {
    return fallback_store->get_percolator_core(dpp, out_core);
  }
  return 0;
}

int alloc_snapshot_ts(Core& core, uint64_t& out_ts) {
  out_ts = 0;
  int r = core.tso_client().alloc_ts(out_ts);
  if (r < 0) {
    out_ts = 0;
    return map_backend_error(r);
  }
  return 0;
}

int read_obj_snapshot(Core& core,
                      const std::string& bucket_id,
                      const std::string& key,
                      const std::string& instance,
                      ObjSnapshot& out_snap,
                      bool read_olh) {
  out_snap = ObjSnapshot{};
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  const std::string obj_oid = s3_obj_oid(bucket_id, key);
  const std::string subkey = normalize_instance(instance);
  const std::string olh_oid = read_olh ? s3_olh_oid(bucket_id, key) : std::string();

  int last_err = -EIO;
  for (int attempt = 0; attempt < kSnapshotReadRetries; ++attempt) {
    out_snap = ObjSnapshot{};
    std::unique_ptr<rados::percolator::Txn> txn;
    // Allocate a unique RW start_ts via alloc_ts() so out_snap.start_ts can
    // safely be reused as explicit_start_ts in commit_obj_transition().
    int r = core.client().begin(txn);
    if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
      last_err = r;
      std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (r < 0) {
      return map_backend_error(r);
    }
    out_snap.start_ts = txn->start_ts();

    ceph::bufferlist val;
    ReadState st = ReadState::ABSENT;
    uint64_t obj_cts = 0;
    r = txn_get_state(*txn, pool, obj_oid, subkey, val, st, &obj_cts);
    if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
      last_err = r;
      std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (r < 0) {
      return map_backend_error(r);
    }
    out_snap.found = (st == ReadState::FOUND);
    out_snap.commit_ts = obj_cts;
    out_snap.state_bl = val;
    if (out_snap.found && val.length() > 0) {
      try {
        auto it = val.cbegin();
        decode(out_snap.state, it);
      } catch (const ceph::buffer::error&) {
        // Non-standard payload; keep raw state_bl.
      }
    }

    if (read_olh) {
      ceph::bufferlist olh_val;
      ReadState ost = ReadState::ABSENT;
      uint64_t olh_cts = 0;
      r = txn_get_state(*txn, pool, olh_oid, kOlhKey, olh_val, ost, &olh_cts);
      if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
        last_err = r;
        std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (r < 0) {
        return map_backend_error(r);
      }
      out_snap.olh_found = (ost == ReadState::FOUND);
      out_snap.olh_commit_ts = olh_cts;
      out_snap.olh_state_bl = olh_val;
      if (out_snap.olh_found && olh_val.length() > 0) {
        try {
          auto it = olh_val.cbegin();
          decode(out_snap.olh_state, it);
        } catch (const ceph::buffer::error&) {
        }
      }
      ceph::bufferlist tag_bl;
      ReadState tst = ReadState::ABSENT;
      r = txn_get_state(*txn, pool, olh_oid, kOlhTagKey, tag_bl, tst);
      if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
        last_err = r;
        std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (r < 0) {
        return map_backend_error(r);
      }
      if (tst == ReadState::FOUND) {
        out_snap.olh_tag = tag_bl.to_str();
      }
    }
    return 0;
  }
  return map_backend_error(last_err);
}

int read_olh_state(Core& core,
                   const std::string& bucket_id,
                   const std::string& key,
                   ObjCoordState& out_olh,
                   bool& out_found,
                   std::string* out_olh_tag) {
  out_olh = ObjCoordState{};
  out_found = false;
  if (out_olh_tag) {
    out_olh_tag->clear();
  }
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  return core.run_read_txn([&](rados::percolator::Txn& txn) -> int {
    return read_olh_in_txn(txn, pool, olh_oid, out_olh, out_found, nullptr, out_olh_tag);
  });
}

int commit_obj_transition(Core& core,
                          const std::string& bucket_id,
                          const std::string& key,
                          const std::string& instance,
                          const ObjCoordState& rec,
                          uint64_t explicit_start_ts,
                          uint8_t target,
                          rados::percolator::TxnStats* out_stats) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  rados::percolator::TxnOptions opts;
  opts.explicit_start_ts = explicit_start_ts;
  std::unique_ptr<rados::percolator::Txn> txn;
  int r = core.client().begin(txn, opts);
  if (r < 0) {
    return map_backend_error(r);
  }
  if (target & TARGET_OBJ) {
    r = stage_coord_writes(*txn, pool, bucket_id, key, instance, rec, TARGET_OBJ);
    if (r < 0) {
      return map_backend_error(r);
    }
  }
  if (target & TARGET_OLH) {
    // Preserve authoritative OLH pointers/epochs/etags while writing the OLH
    // key in this explicit_start_ts transaction so Percolator enforces strict
    // SI Write-Write conflict detection against concurrent foreground PUTs /
    // delete markers / unlinks without ever regressing perc.s3.olh.
    const std::string olh_oid = s3_olh_oid(bucket_id, key);
    const std::string subkey = normalize_instance(instance);
    ObjCoordState cur_olh;
    bool olh_found = false;
    r = read_olh_in_txn(*txn, pool, olh_oid, cur_olh, olh_found);
    if (r < 0) {
      if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
        return -ECANCELED;
      }
      return map_backend_error(r);
    }
    ObjCoordState olh_to_write;
    if (olh_found) {
      olh_to_write = cur_olh;
      if (rec.exists && cur_olh.exists && !cur_olh.delete_marker &&
          cur_olh.current_instance == subkey) {
        olh_to_write.cloud_tiered = rec.cloud_tiered;
        if (!rec.storage_class.empty()) {
          olh_to_write.storage_class = rec.storage_class;
        }
        if (!rec.etag.empty()) {
          olh_to_write.etag = rec.etag;
        }
        if (rec.size > 0) {
          olh_to_write.size = rec.size;
        }
        olh_to_write.olh_epoch = std::max(cur_olh.olh_epoch, rec.olh_epoch);
      }
    } else if (rec.exists) {
      olh_to_write = rec;
      olh_to_write.instance = subkey;
      if (olh_to_write.current_instance.empty()) {
        olh_to_write.current_instance = subkey;
      }
    } else {
      // Pre-versioning object (perc.s3.olh ABSENT) being fenced before delete:
      // write a non-destructive null pointer so SI fences concurrent writers
      // while actual deletion/tombstoning is committed by set_olh/unlink.
      olh_to_write.exists = true;
      olh_to_write.delete_marker = false;
      olh_to_write.instance = "null";
      olh_to_write.current_instance = "null";
      olh_to_write.olh_epoch = 0;
    }
    ceph::bufferlist obl;
    encode(olh_to_write, obl);
    r = txn->put(pool, olh_oid, kOlhKey, std::move(obl));
    if (r < 0) {
      return map_backend_error(r);
    }
  }
  r = txn->commit();
  if (out_stats) {
    *out_stats = txn->stats();
  }
  if (r < 0) {
    return map_transition_error(r, txn->stats().outcome);
  }
  if (txn->stats().outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -ECANCELED;
  }
  return 0;
}

int commit_obj_mutation(Core& core,
                        const std::string& bucket_id,
                        const std::string& key,
                        const std::string& instance,
                        const ObjCoordState& rec,
                        uint8_t target,
                        rados::percolator::TxnStats* out_stats) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        return stage_coord_writes(txn, pool, bucket_id, key, instance, rec, target);
      },
      kDefaultObjCoordRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (out_stats) {
    *out_stats = stats;
  }
  if (r < 0) {
    return r;
  }
  return (stats.outcome == rados::percolator::TxnOutcome::COMMITTED) ? 0 : -EIO;
}

int commit_conditional_versioned_put(
    Core& core,
    const ConditionalVersionedPutParams& params,
    uint64_t& out_chosen_olh_epoch,
    std::string& out_olh_tag,
    PrevOlhSnapshot* out_prev_olh) {
  const std::string& pool = core.pool();
  if (pool.empty() || params.bucket_id.empty() || params.key.empty()) {
    return 0;
  }
  const std::string olh_oid = s3_olh_oid(params.bucket_id, params.key);
  uint64_t chosen_olh_epoch = out_chosen_olh_epoch;
  std::string chosen_olh_tag;
  PrevOlhSnapshot prev_snap;
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        ObjCoordState cur_olh;
        bool olh_found = false;
        uint64_t cur_olh_cts = 0;
        std::string cur_tag;
        int tr = read_olh_in_txn(txn, pool, olh_oid, cur_olh, olh_found,
                                 &cur_olh_cts, &cur_tag);
        if (tr < 0) {
          return tr;
        }
        prev_snap.found = olh_found;
        prev_snap.state = cur_olh;
        prev_snap.olh_tag = cur_tag;

        const bool olh_changed = olh_found && (cur_olh_cts > params.snap_olh_commit_ts);
        const bool cur_live = olh_found && cur_olh.exists && !cur_olh.delete_marker;

        if (params.if_nomatch != nullptr) {
          if (std::strcmp(params.if_nomatch, "*") == 0) {
            if (cur_live) {
              return -ERR_PRECONDITION_FAILED;
            }
          } else if (cur_live) {
            const std::string if_nm = rgw_string_unquote(params.if_nomatch);
            if (!cur_olh.etag.empty() && if_nm == cur_olh.etag) {
              return -ERR_PRECONDITION_FAILED;
            }
            if (params.cond_expected_exists && !cur_olh.current_instance.empty() &&
                cur_olh.current_instance != params.cond_expected_instance) {
              return -ERR_PRECONDITION_FAILED;
            }
          }
        }

        if (params.if_match != nullptr) {
          if (olh_found && cur_olh.delete_marker) {
            return -ERR_PRECONDITION_FAILED;
          }
          if (olh_changed && !cur_live) {
            return -ERR_PRECONDITION_FAILED;
          }
          if (cur_live) {
            if (params.cond_expected_exists && !cur_olh.current_instance.empty() &&
                cur_olh.current_instance != params.cond_expected_instance) {
              return -ERR_PRECONDITION_FAILED;
            }
            if (std::strcmp(params.if_match, "*") != 0 && !cur_olh.etag.empty()) {
              const std::string if_m = rgw_string_unquote(params.if_match);
              if (if_m != cur_olh.etag) {
                return -ERR_PRECONDITION_FAILED;
              }
            }
          }
        }

        const uint64_t prev_olh_epoch = olh_found ? cur_olh.olh_epoch : 0;
        const uint64_t next_epoch =
            next_monotonic_epoch(params.requested_olh_epoch, prev_olh_epoch);
        chosen_olh_epoch = next_epoch;

        ObjCoordState txn_rec = params.rec;
        txn_rec.olh_epoch = next_epoch;

        const uint8_t target_flags =
            (olh_found && params.requested_olh_epoch &&
             *params.requested_olh_epoch > 0 &&
             *params.requested_olh_epoch < prev_olh_epoch)
                ? TARGET_OBJ
                : TARGET_BOTH;
        tr = ensure_olh_tag_in_txn(txn, pool, olh_oid, olh_found, cur_olh,
                                   cur_tag, chosen_olh_tag);
        if (tr < 0) {
          return tr;
        }
        return stage_coord_writes(
            txn, pool, params.bucket_id, params.key, params.subkey,
            txn_rec, target_flags);
      },
      kDefaultObjCoordRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  out_chosen_olh_epoch = chosen_olh_epoch;
  out_olh_tag = chosen_olh_tag;
  if (out_prev_olh) {
    *out_prev_olh = prev_snap;
  }
  return 0;
}

int revert_conditional_versioned_put(
    Core& core,
    const std::string& bucket_id,
    const std::string& key,
    const std::string& subkey,
    uint64_t expected_epoch,
    const PrevOlhSnapshot& prev_olh) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  const std::string obj_oid = s3_obj_oid(bucket_id, key);
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  return core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        ObjCoordState cur_olh;
        bool olh_found = false;
        int tr = read_olh_in_txn(txn, pool, olh_oid, cur_olh, olh_found);
        if (tr < 0) {
          return tr;
        }
        if (!olh_found || cur_olh.olh_epoch != expected_epoch ||
            cur_olh.current_instance != subkey) {
          return 0;
        }
        tr = txn.del(pool, obj_oid, subkey);
        if (tr < 0) {
          return tr;
        }
        if (prev_olh.found) {
          ceph::bufferlist obl;
          encode(prev_olh.state, obl);
          tr = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
          if (tr < 0) {
            return tr;
          }
          if (!prev_olh.olh_tag.empty()) {
            tr = txn.put_str(pool, olh_oid, kOlhTagKey, prev_olh.olh_tag);
            if (tr < 0) {
              return tr;
            }
          }
        } else {
          tr = txn.del(pool, olh_oid, kOlhKey);
          if (tr < 0) {
            return tr;
          }
          tr = txn.del(pool, olh_oid, kOlhTagKey);
          if (tr < 0) {
            return tr;
          }
        }
        return 0;
      },
      kDefaultObjTxRetries);
}

int commit_monotonic_olh_put(
    Core& core,
    const std::string& bucket_id,
    const std::string& key,
    const std::string& subkey,
    const ObjCoordState& rec,
    std::optional<uint64_t> requested_olh_epoch,
    uint64_t& out_chosen_olh_epoch,
    std::string& out_olh_tag,
    bool update_obj_key,
    std::optional<uint64_t> conditional_snap_olh_cts) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  const std::string obj_oid = s3_obj_oid(bucket_id, key);
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  uint64_t chosen_olh_epoch = out_chosen_olh_epoch;
  std::string chosen_olh_tag;
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        ObjCoordState cur_olh;
        bool olh_found = false;
        uint64_t cur_olh_cts = 0;
        std::string cur_tag;
        int tr = read_olh_in_txn(txn, pool, olh_oid, cur_olh, olh_found,
                                 &cur_olh_cts, &cur_tag);
        if (tr < 0) {
          return tr;
        }
        if (conditional_snap_olh_cts &&
            cur_olh_cts > *conditional_snap_olh_cts) {
          return -ERR_PRECONDITION_FAILED;
        }

        const uint64_t prev_olh_epoch = olh_found ? cur_olh.olh_epoch : 0;
        const uint64_t next_epoch =
            next_monotonic_epoch(requested_olh_epoch, prev_olh_epoch);
        chosen_olh_epoch = next_epoch;

        ObjCoordState txn_rec = rec;
        txn_rec.olh_epoch = next_epoch;
        if (!update_obj_key && txn_rec.exists && txn_rec.etag.empty()) {
          // Preserve object metadata recorded earlier in perc.s3.obj when
          // linking OLH directly (e.g. restore_obj_from_cloud / fetch_remote_obj).
          ceph::bufferlist obj_bl;
          ReadState ost = ReadState::ABSENT;
          tr = txn_get_state(txn, pool, obj_oid, subkey, obj_bl, ost);
          if (tr < 0) {
            return tr;
          }
          if (ost == ReadState::FOUND && obj_bl.length() > 0) {
            try {
              ObjCoordState existing_obj;
              auto it = obj_bl.cbegin();
              decode(existing_obj, it);
              txn_rec.etag = existing_obj.etag;
              txn_rec.storage_class = existing_obj.storage_class;
              txn_rec.size = existing_obj.size;
              txn_rec.cloud_tiered = existing_obj.cloud_tiered;
            } catch (const ceph::buffer::error&) {
            }
          }
        }

        const bool skip_olh_overwrite =
            olh_found && requested_olh_epoch && *requested_olh_epoch > 0 &&
            *requested_olh_epoch < prev_olh_epoch;
        uint8_t target_flags = 0;
        if (update_obj_key) {
          target_flags |= TARGET_OBJ;
        }
        if (!skip_olh_overwrite) {
          target_flags |= TARGET_OLH;
        }
        tr = ensure_olh_tag_in_txn(txn, pool, olh_oid, olh_found, cur_olh,
                                   cur_tag, chosen_olh_tag);
        if (tr < 0) {
          return tr;
        }
        if (target_flags == 0) {
          return 0;
        }
        return stage_coord_writes(
            txn, pool, bucket_id, key, subkey, txn_rec, target_flags);
      },
      kDefaultObjCoordRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  out_chosen_olh_epoch = chosen_olh_epoch;
  out_olh_tag = chosen_olh_tag;
  return 0;
}

int adopt_olh_tag(Core& core,
                  const std::string& bucket_id,
                  const std::string& key,
                  uint64_t expected_epoch,
                  const std::string& adopted_tag) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty() || adopted_tag.empty()) {
    return 0;
  }
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  return core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        ObjCoordState cur_olh;
        bool olh_found = false;
        int tr = read_olh_in_txn(txn, pool, olh_oid, cur_olh, olh_found);
        if (tr < 0) {
          return tr;
        }
        if (!olh_found ||
            (expected_epoch > 0 && cur_olh.olh_epoch != expected_epoch)) {
          return 0;
        }
        return txn.put_str(pool, olh_oid, kOlhTagKey, adopted_tag);
      },
      kDefaultObjTxRetries);
}

int reconcile_olh_after_unlink(Core& core,
                               const ReconcileUnlinkParams& params,
                               ReconcileUnlinkResult& out_res) {
  out_res = ReconcileUnlinkResult{};
  const std::string& pool = core.pool();
  if (pool.empty() || params.bucket_id.empty() || params.key.empty()) {
    return 0;
  }
  const std::string obj_oid = s3_obj_oid(params.bucket_id, params.key);
  const std::string olh_oid = s3_olh_oid(params.bucket_id, params.key);

  ReconcileUnlinkResult decided;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        decided = ReconcileUnlinkResult{};

        // 1. Tombstone the unlinked instance unless a concurrent suspended null
        //    PUT already wrote a strictly newer null version after pre_unlink_obj_cts.
        bool should_tombstone_obj = true;
        if (params.unlinked_subkey == "null") {
          ceph::bufferlist obj_bl;
          ReadState ost = ReadState::ABSENT;
          uint64_t cur_obj_cts = 0;
          int tr = txn_get_state(txn, pool, obj_oid, "null", obj_bl, ost, &cur_obj_cts);
          if (tr < 0) {
            return tr;
          }
          if (ost == ReadState::FOUND && cur_obj_cts > params.pre_unlink_obj_cts) {
            should_tombstone_obj = false;
          }
        }
        if (should_tombstone_obj) {
          int tr = txn.del(pool, obj_oid, params.unlinked_subkey);
          if (tr < 0) {
            return tr;
          }
        }

        // 2. Inspect current perc.s3.olh and generation olh_tag.
        ObjCoordState cur_olh;
        bool olh_found = false;
        uint64_t cur_olh_cts = 0;
        std::string cur_tag;
        int tr = read_olh_in_txn(txn, pool, olh_oid, cur_olh, olh_found,
                                 &cur_olh_cts, &cur_tag);
        if (tr < 0) {
          return tr;
        }

        const bool newer_olh_committed =
            olh_found && cur_olh_cts > params.pre_unlink_olh_cts;
        if (newer_olh_committed) {
          if (cur_olh.current_instance != params.unlinked_subkey) {
            // A newer foreground PUT or delete marker already advanced OLH.
            return 0;
          }
          if (params.unlinked_subkey == "null" &&
              ((cur_olh.exists && !cur_olh.delete_marker) ||
               cur_olh.delete_marker)) {
            // A concurrent suspended null PUT or delete marker replaced the null version.
            return 0;
          }
        }

        // If OLH currently points to some OTHER live version (i.e. we unlinked a
        // non-current version), verify that current version wasn't also deleted.
        bool cur_olh_points_elsewhere_live = false;
        if (olh_found && !cur_olh.current_instance.empty() &&
            cur_olh.current_instance != params.unlinked_subkey) {
          if (cur_olh.delete_marker) {
            cur_olh_points_elsewhere_live = true;
          } else {
            ceph::bufferlist cur_obj_bl;
            ReadState cur_obj_st = ReadState::ABSENT;
            tr = txn_get_state(txn, pool, obj_oid, cur_olh.current_instance,
                               cur_obj_bl, cur_obj_st);
            if (tr < 0) {
              return tr;
            }
            if (cur_obj_st != ReadState::DELETED) {
              cur_olh_points_elsewhere_live = true;
            }
          }
        }
        if (cur_olh_points_elsewhere_live) {
          return 0;
        }

        // 3. We unlinked the active current version (or OLH pointed to a deleted
        //    version). Reconcile perc.s3.olh to the BI's post-unlink state.
        const uint64_t prev_epoch = olh_found ? cur_olh.olh_epoch : 0;
        if (params.bi_olh_exists && !params.bi_next_subkey.empty()) {
          ObjCoordState next_olh;
          next_olh.exists = !params.bi_next_delete_marker;
          next_olh.delete_marker = params.bi_next_delete_marker;
          next_olh.instance = params.bi_next_subkey;
          next_olh.current_instance = params.bi_next_subkey;
          next_olh.olh_epoch = std::max(prev_epoch + 1, params.bi_next_epoch);

          if (!params.bi_next_delete_marker) {
            ceph::bufferlist next_obj_bl;
            ReadState next_st = ReadState::ABSENT;
            tr = txn_get_state(txn, pool, obj_oid, params.bi_next_subkey,
                               next_obj_bl, next_st);
            if (tr < 0) {
              return tr;
            }
            if (next_st == ReadState::DELETED) {
              // Concurrent delete already removed the candidate next version;
              // re-read bi_get_olh() and retry.
              decided.need_retry_bi = true;
              return 0;
            }
            if (next_st == ReadState::FOUND && next_obj_bl.length() > 0) {
              try {
                ObjCoordState next_obj;
                auto it = next_obj_bl.cbegin();
                decode(next_obj, it);
                next_olh.etag = next_obj.etag;
                next_olh.storage_class = next_obj.storage_class;
                next_olh.size = next_obj.size;
                next_olh.cloud_tiered = next_obj.cloud_tiered;
              } catch (const ceph::buffer::error&) {
              }
            }
          }
          ceph::bufferlist obl;
          encode(next_olh, obl);
          tr = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
          if (tr < 0) {
            return tr;
          }
          if (cur_tag.empty() && !params.bi_olh_tag.empty()) {
            tr = txn.put_str(pool, olh_oid, kOlhTagKey, params.bi_olh_tag);
            if (tr < 0) {
              return tr;
            }
          }
          return 0;
        }

        // No versions remain in the bucket index: clear perc.s3.olh and rotate
        // olh_tag so any subsequent PUT allocates a distinct BI generation tag
        // that cannot be clobbered by our bucket_index_clear_olh().
        ObjCoordState empty_olh;
        empty_olh.exists = false;
        empty_olh.delete_marker = false;
        empty_olh.instance = "null";
        empty_olh.current_instance.clear();
        empty_olh.olh_epoch = std::max(prev_epoch + 1, params.bi_next_epoch);
        ceph::bufferlist obl;
        encode(empty_olh, obl);
        tr = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
        if (tr < 0) {
          return tr;
        }
        tr = txn.del(pool, olh_oid, kOlhTagKey);
        if (tr < 0) {
          return tr;
        }
        decided.should_clear_bi_olh = true;
        decided.clear_olh_tag = !cur_tag.empty() ? cur_tag : params.bi_olh_tag;
        return 0;
      },
      kDefaultObjCoordRetries);
  if (r < 0) {
    return r;
  }
  out_res = std::move(decided);
  return 0;
}

int reconcile_failed_link_olh(Core& core,
                              const std::string& bucket_id,
                              const std::string& key,
                              uint64_t failed_epoch,
                              bool bi_olh_exists,
                              const std::string& bi_subkey,
                              bool bi_delete_marker,
                              uint64_t bi_epoch,
                              const std::string& bi_tag) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty() || failed_epoch == 0) {
    return 0;
  }
  const std::string obj_oid = s3_obj_oid(bucket_id, key);
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  return core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        ObjCoordState cur_olh;
        bool olh_found = false;
        std::string cur_tag;
        int tr = read_olh_in_txn(txn, pool, olh_oid, cur_olh, olh_found,
                                 nullptr, &cur_tag);
        if (tr < 0) {
          return tr;
        }
        if (!olh_found || cur_olh.olh_epoch != failed_epoch) {
          // A newer transition already moved perc.s3.olh forward.
          return 0;
        }
        ObjCoordState rec;
        if (bi_olh_exists && !bi_subkey.empty()) {
          rec.exists = !bi_delete_marker;
          rec.delete_marker = bi_delete_marker;
          rec.instance = bi_subkey;
          rec.current_instance = bi_subkey;
          rec.olh_epoch = std::max(failed_epoch + 1, bi_epoch);
          if (!bi_delete_marker) {
            ceph::bufferlist obj_bl;
            ReadState ost = ReadState::ABSENT;
            tr = txn_get_state(txn, pool, obj_oid, bi_subkey, obj_bl, ost);
            if (tr < 0) {
              return tr;
            }
            if (ost == ReadState::FOUND && obj_bl.length() > 0) {
              try {
                ObjCoordState o;
                auto it = obj_bl.cbegin();
                decode(o, it);
                rec.etag = o.etag;
                rec.storage_class = o.storage_class;
                rec.size = o.size;
                rec.cloud_tiered = o.cloud_tiered;
              } catch (const ceph::buffer::error&) {
              }
            }
          }
          ceph::bufferlist obl;
          encode(rec, obl);
          tr = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
          if (tr < 0) {
            return tr;
          }
          if (!bi_tag.empty() && cur_tag != bi_tag) {
            return txn.put_str(pool, olh_oid, kOlhTagKey, bi_tag);
          }
          return 0;
        }
        rec.exists = false;
        rec.delete_marker = false;
        rec.instance = "null";
        rec.current_instance.clear();
        rec.olh_epoch = failed_epoch + 1;
        ceph::bufferlist obl;
        encode(rec, obl);
        tr = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
        if (tr < 0) {
          return tr;
        }
        return txn.del(pool, olh_oid, kOlhTagKey);
      },
      kDefaultObjTxRetries);
}

int sync_olh_from_bi(Core& core,
                     const std::string& bucket_id,
                     const std::string& key,
                     bool bi_olh_exists,
                     const std::string& bi_subkey,
                     bool bi_delete_marker,
                     uint64_t bi_epoch,
                     const std::string& bi_tag) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  const std::string obj_oid = s3_obj_oid(bucket_id, key);
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  return core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        ObjCoordState cur_olh;
        bool olh_found = false;
        std::string cur_tag;
        int tr = read_olh_in_txn(txn, pool, olh_oid, cur_olh, olh_found,
                                 nullptr, &cur_tag);
        if (tr < 0) {
          return tr;
        }
        if (olh_found && cur_olh.olh_epoch > bi_epoch) {
          return 0;
        }
        ObjCoordState rec;
        if (bi_olh_exists) {
          rec.exists = !bi_delete_marker;
          rec.delete_marker = bi_delete_marker;
          rec.instance = bi_subkey;
          rec.current_instance = bi_subkey;
          rec.olh_epoch = std::max(bi_epoch, olh_found ? cur_olh.olh_epoch : 0);
          if (!bi_delete_marker) {
            ceph::bufferlist obj_bl;
            ReadState ost = ReadState::ABSENT;
            tr = txn_get_state(txn, pool, obj_oid, bi_subkey, obj_bl, ost);
            if (tr < 0) {
              return tr;
            }
            if (ost == ReadState::FOUND && obj_bl.length() > 0) {
              try {
                ObjCoordState o;
                auto it = obj_bl.cbegin();
                decode(o, it);
                rec.etag = o.etag;
                rec.storage_class = o.storage_class;
                rec.size = o.size;
                rec.cloud_tiered = o.cloud_tiered;
              } catch (const ceph::buffer::error&) {
              }
            }
          }
          ceph::bufferlist obl;
          encode(rec, obl);
          tr = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
          if (tr < 0) {
            return tr;
          }
          if (!bi_tag.empty() && cur_tag.empty()) {
            return txn.put_str(pool, olh_oid, kOlhTagKey, bi_tag);
          }
          return 0;
        }
        rec.exists = false;
        rec.delete_marker = false;
        rec.instance = "null";
        rec.current_instance.clear();
        rec.olh_epoch = std::max(bi_epoch, olh_found ? cur_olh.olh_epoch + 1 : 1);
        ceph::bufferlist obl;
        encode(rec, obl);
        tr = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
        if (tr < 0) {
          return tr;
        }
        return txn.del(pool, olh_oid, kOlhTagKey);
      },
      kDefaultObjTxRetries);
}

int clear_olh_state(Core& core,
                    const std::string& bucket_id,
                    const std::string& key,
                    const std::string& expected_tag,
                    bool& out_cleared) {
  out_cleared = false;
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    out_cleared = true;
    return 0;
  }
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  bool cleared = false;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        cleared = false;
        ObjCoordState cur_olh;
        bool olh_found = false;
        std::string cur_tag;
        int tr = read_olh_in_txn(txn, pool, olh_oid, cur_olh, olh_found,
                                 nullptr, &cur_tag);
        if (tr < 0) {
          return tr;
        }
        if (olh_found && !cur_tag.empty() && !expected_tag.empty() &&
            cur_tag != expected_tag) {
          // A newer OLH generation is already active; do not clear BI OLH.
          return 0;
        }
        if (olh_is_active(olh_found, cur_olh) &&
            (expected_tag.empty() || cur_tag != expected_tag)) {
          return 0;
        }
        ObjCoordState empty_olh;
        empty_olh.exists = false;
        empty_olh.delete_marker = false;
        empty_olh.instance = "null";
        empty_olh.current_instance.clear();
        empty_olh.olh_epoch = olh_found ? (cur_olh.olh_epoch + 1) : 1;
        ceph::bufferlist obl;
        encode(empty_olh, obl);
        tr = txn.put(pool, olh_oid, kOlhKey, std::move(obl));
        if (tr < 0) {
          return tr;
        }
        tr = txn.del(pool, olh_oid, kOlhTagKey);
        if (tr < 0) {
          return tr;
        }
        cleared = true;
        return 0;
      },
      kDefaultObjTxRetries);
  if (r < 0) {
    return r;
  }
  out_cleared = cleared;
  return 0;
}

int objtx_register_write(Core& core,
                         const std::string& bucket_id,
                         const std::string& obj_key,
                         const std::string& tail_gen) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || tail_gen.empty()) {
    return 0;
  }
  const std::string tg_oid = s3_tailgen_oid(bucket_id, tail_gen);
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        PercolatorTailGenRecord cur;
        bool found = false;
        int tr = read_tailgen_in_txn(txn, pool, tg_oid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (found && (cur.get_status() == TailGenStatus::COMMITTED_LIVE ||
                      cur.get_status() == TailGenStatus::RETIRED_GC)) {
          // Never downgrade an already committed/retired generation.
          return 0;
        }
        PercolatorTailGenRecord rec;
        rec.set_status(TailGenStatus::LIVE_WRITING);
        rec.owner_oid = obj_key;
        rec.head_tag.clear();
        return write_tailgen_in_txn(txn, pool, tg_oid, rec);
      },
      kDefaultObjTxRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  return (stats.outcome == rados::percolator::TxnOutcome::COMMITTED) ? 0 : -EIO;
}

int objtx_commit_head(Core& core,
                      const std::string& bucket_id,
                      const std::string& obj_key,
                      const std::string& head_tag,
                      const std::string& tail_gen,
                      bool quota_accounted,
                      uint64_t commit_epoch) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || obj_key.empty()) {
    return 0;
  }
  const std::string tx_oid = s3_objtx_oid(bucket_id, obj_key);
  const std::string tg_oid = tail_gen.empty() ? std::string()
                                              : s3_tailgen_oid(bucket_id, tail_gen);
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        PercolatorObjTxRecord prev;
        bool prev_found = false;
        int tr = read_objtx_in_txn(txn, pool, tx_oid, prev, prev_found);
        if (tr < 0) {
          return tr;
        }

        const bool same_head =
            prev_found &&
            (!head_tag.empty() ? prev.head_tag == head_tag
                               : (!tail_gen.empty() && prev.tail_gen == tail_gen));

        PercolatorTailGenRecord cur_tg;
        bool cur_tg_found = false;
        if (!tg_oid.empty()) {
          tr = read_tailgen_in_txn(txn, pool, tg_oid, cur_tg, cur_tg_found);
          if (tr < 0) {
            return tr;
          }
        }

        // Guard against a delayed/stale commit regressing a strictly newer
        // committed head or retiring the newer head's live tail generation.
        const bool already_superseded =
            !same_head &&
            ((cur_tg_found && cur_tg.get_status() == TailGenStatus::RETIRED_GC) ||
             (prev_found && prev.commit_epoch > 0 && commit_epoch > 0 &&
              commit_epoch < prev.commit_epoch));
        if (already_superseded) {
          if (!tg_oid.empty() &&
              (!cur_tg_found || cur_tg.get_status() != TailGenStatus::RETIRED_GC)) {
            PercolatorTailGenRecord retired;
            retired.set_status(TailGenStatus::RETIRED_GC);
            retired.owner_oid = obj_key;
            retired.head_tag = head_tag;
            tr = write_tailgen_in_txn(txn, pool, tg_oid, retired);
            if (tr < 0) {
              return tr;
            }
          }
          if (!head_tag.empty()) {
            const std::string tkey = objtx_tag_key(head_tag);
            ceph::bufferlist existing_tag_bl;
            ReadState tst = ReadState::ABSENT;
            tr = txn_get_state(txn, pool, tx_oid, tkey, existing_tag_bl, tst);
            if (tr < 0) {
              return tr;
            }
            if (tst != ReadState::FOUND || existing_tag_bl.to_str() != "BI_LINKED") {
              tr = txn.put_str(pool, tx_oid, tkey, "HEAD_COMMITTED");
              if (tr < 0) {
                return tr;
              }
            }
          }
          return 0;
        }

        // If a displaced previous tail_gen exists (and we have a distinct new
        // tail_gen), atomically retire the displaced generation to RETIRED_GC.
        if (prev_found && !tail_gen.empty() &&
            !prev.tail_gen.empty() && prev.tail_gen != tail_gen) {
          const std::string prev_tg_oid = s3_tailgen_oid(bucket_id, prev.tail_gen);
          PercolatorTailGenRecord prev_tg;
          bool prev_tg_found = false;
          tr = read_tailgen_in_txn(txn, pool, prev_tg_oid, prev_tg, prev_tg_found);
          if (tr < 0) {
            return tr;
          }
          if (!prev_tg_found || prev_tg.get_status() != TailGenStatus::RETIRED_GC) {
            PercolatorTailGenRecord retired;
            retired.set_status(TailGenStatus::RETIRED_GC);
            retired.owner_oid = prev_tg_found && !prev_tg.owner_oid.empty()
                                    ? prev_tg.owner_oid
                                    : obj_key;
            retired.head_tag = prev_tg_found && !prev_tg.head_tag.empty()
                                   ? prev_tg.head_tag
                                   : prev.head_tag;
            tr = write_tailgen_in_txn(txn, pool, prev_tg_oid, retired);
            if (tr < 0) {
              return tr;
            }
          }
        }

        // Transition this write's tail_gen -> COMMITTED_LIVE.
        if (!tg_oid.empty()) {
          PercolatorTailGenRecord tg;
          tg.set_status(TailGenStatus::COMMITTED_LIVE);
          tg.owner_oid = obj_key;
          tg.head_tag = head_tag;
          tr = write_tailgen_in_txn(txn, pool, tg_oid, tg);
          if (tr < 0) {
            return tr;
          }
        }

        PercolatorObjTxRecord next;
        next.head_tag = !head_tag.empty() ? head_tag : (prev_found ? prev.head_tag : std::string());
        next.tail_gen = !tail_gen.empty() ? tail_gen : (prev_found ? prev.tail_gen : std::string());
        if (same_head && prev.get_state() == ObjTxState::BI_LINKED) {
          next.set_state(ObjTxState::BI_LINKED);
        } else {
          next.set_state(ObjTxState::HEAD_COMMITTED);
        }
        next.quota_accounted = same_head ? (prev.quota_accounted || quota_accounted)
                                         : quota_accounted;
        next.commit_epoch = (commit_epoch != 0)
                                ? commit_epoch
                                : (same_head ? prev.commit_epoch : 0);
        return write_objtx_in_txn(txn, pool, tx_oid, next);
      },
      kDefaultObjTxRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  return (stats.outcome == rados::percolator::TxnOutcome::COMMITTED) ? 0 : -EIO;
}

int objtx_mark_bi_linked(Core& core,
                         const std::string& bucket_id,
                         const std::string& obj_key,
                         const std::string& head_tag) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || obj_key.empty()) {
    return 0;
  }
  const std::string tx_oid = s3_objtx_oid(bucket_id, obj_key);
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        PercolatorObjTxRecord cur;
        bool found = false;
        int tr = read_objtx_in_txn(txn, pool, tx_oid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (found && (head_tag.empty() || cur.head_tag == head_tag)) {
          if (cur.get_state() == ObjTxState::HEAD_COMMITTED) {
            cur.set_state(ObjTxState::BI_LINKED);
            return write_objtx_in_txn(txn, pool, tx_oid, cur);
          }
          return 0;
        }
        // If a newer head already replaced cur, still advance this head_tag's
        // per-tag state key if it was recorded as HEAD_COMMITTED.
        if (!head_tag.empty()) {
          ceph::bufferlist tag_bl;
          ReadState tst = ReadState::ABSENT;
          const std::string tkey = objtx_tag_key(head_tag);
          tr = txn_get_state(txn, pool, tx_oid, tkey, tag_bl, tst);
          if (tr < 0) {
            return tr;
          }
          if (tst == ReadState::FOUND && tag_bl.to_str() == "HEAD_COMMITTED") {
            return txn.put_str(pool, tx_oid, tkey, "BI_LINKED");
          }
        }
        return 0;
      },
      kDefaultObjTxRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  return (stats.outcome == rados::percolator::TxnOutcome::COMMITTED) ? 0 : -EIO;
}

int objtx_should_reap_tails(Core& core,
                            const std::string& bucket_id,
                            const std::string& tail_gen,
                            bool& can_reap_out,
                            bool& quota_accounted_out) {
  can_reap_out = false;
  quota_accounted_out = false;
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || tail_gen.empty()) {
    can_reap_out = true;
    return 0;
  }
  const std::string tg_oid = s3_tailgen_oid(bucket_id, tail_gen);

  bool decided_can_reap = false;
  bool decided_quota = false;
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        decided_can_reap = false;
        decided_quota = false;

        PercolatorTailGenRecord tg;
        bool found = false;
        int tr = read_tailgen_in_txn(txn, pool, tg_oid, tg, found);
        if (tr < 0) {
          return tr;
        }
        if (!found) {
          decided_can_reap = true;
          decided_quota = false;
          return 0;
        }

        const TailGenStatus st = tg.get_status();
        if (st == TailGenStatus::COMMITTED_LIVE || st == TailGenStatus::RETIRED_GC) {
          decided_can_reap = false;
          if (!tg.owner_oid.empty()) {
            PercolatorObjTxRecord txrec;
            bool txfound = false;
            int txr = read_objtx_in_txn(
                txn, pool, s3_objtx_oid(bucket_id, tg.owner_oid), txrec, txfound);
            if (txr == 0 && txfound && txrec.tail_gen == tail_gen) {
              decided_quota = txrec.quota_accounted;
            }
          }
          return 0;
        }

        if (st == TailGenStatus::ABORTED_REAP) {
          decided_can_reap = true;
          decided_quota = false;
          return 0;
        }

        // LIVE_WRITING: double-check perc.s3.objtx did not commit this tail_gen,
        // then atomically flip LIVE_WRITING -> ABORTED_REAP.
        if (!tg.owner_oid.empty()) {
          PercolatorObjTxRecord txrec;
          bool txfound = false;
          int txr = read_objtx_in_txn(
              txn, pool, s3_objtx_oid(bucket_id, tg.owner_oid), txrec, txfound);
          if (txr < 0) {
            return txr;
          }
          if (txfound && txrec.tail_gen == tail_gen &&
              (txrec.get_state() == ObjTxState::HEAD_COMMITTED ||
               txrec.get_state() == ObjTxState::BI_LINKED)) {
            decided_can_reap = false;
            decided_quota = txrec.quota_accounted;
            return 0;
          }
        }

        PercolatorTailGenRecord aborted = tg;
        aborted.set_status(TailGenStatus::ABORTED_REAP);
        tr = write_tailgen_in_txn(txn, pool, tg_oid, aborted);
        if (tr < 0) {
          return tr;
        }
        decided_can_reap = true;
        decided_quota = false;
        return 0;
      },
      kDefaultObjTxRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0 || stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    // Fail-safe: never reap tails when Percolator status is uncertain.
    can_reap_out = false;
    return r < 0 ? r : -EIO;
  }
  can_reap_out = decided_can_reap;
  quota_accounted_out = decided_quota;
  return 0;
}

bool objtx_is_head_committed(Core& core,
                             const std::string& bucket_id,
                             const std::string& obj_key,
                             const std::string& head_tag) {
  const std::string& pool = core.pool();
  if (pool.empty() || bucket_id.empty() || obj_key.empty()) {
    return false;
  }
  const std::string tx_oid = s3_objtx_oid(bucket_id, obj_key);
  bool committed = false;
  int r = core.run_read_txn([&](rados::percolator::Txn& txn) -> int {
    committed = false;
    PercolatorObjTxRecord rec;
    bool found = false;
    int tr = read_objtx_in_txn(txn, pool, tx_oid, rec, found);
    if (tr < 0) {
      return tr;
    }
    if (found && (head_tag.empty() || rec.head_tag == head_tag)) {
      const ObjTxState st = rec.get_state();
      if (st == ObjTxState::HEAD_COMMITTED || st == ObjTxState::BI_LINKED) {
        committed = true;
        return 0;
      }
    }
    if (!head_tag.empty()) {
      ceph::bufferlist tag_bl;
      ReadState tst = ReadState::ABSENT;
      tr = txn_get_state(txn, pool, tx_oid, objtx_tag_key(head_tag), tag_bl, tst);
      if (tr < 0) {
        return tr;
      }
      if (tst == ReadState::FOUND) {
        const std::string s = tag_bl.to_str();
        if (s == "HEAD_COMMITTED" || s == "BI_LINKED") {
          committed = true;
        }
      }
    }
    return 0;
  });
  return (r == 0) && committed;
}

} // namespace rgw::percolator
