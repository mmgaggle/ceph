// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "rgw_percolator_mpu.h"

#include <errno.h>
#include <utility>

namespace rgw::percolator {

#ifdef WITH_RADOSGW_RADOS
namespace {

// Inside Core::run_txn() closures, preserve transient SI retry errnos
// (-ECANCELED/-EAGAIN/-ESTALE) so librados-percolator retries, and map backend
// failures (especially backend -ENOENT) to -ERR_SERVICE_UNAVAILABLE so they
// never masquerade as logical not-found.
int map_txn_backend_err(int r) {
  if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
    return r;
  }
  return map_backend_error(r);
}

std::string effective_subkey(const std::string& version_id) {
  return (version_id.empty() || version_id == "null") ? "null" : version_id;
}

int read_mpu_state_in_txn(rados::percolator::Txn& txn,
                          const std::string& pool,
                          const std::string& moid,
                          MpuStateRecord& out_rec,
                          bool& out_found) {
  out_rec = MpuStateRecord{};
  out_found = false;

  ceph::bufferlist meta_bl;
  ReadState st = ReadState::ABSENT;
  int r = txn_get_state(txn, pool, moid, "meta", meta_bl, st);
  if (r < 0) {
    return r;
  }
  if (st == ReadState::FOUND) {
    try {
      auto it = meta_bl.cbegin();
      decode(out_rec, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    out_found = true;
    return 0;
  }

  // Fallback for plain string "state" key if "meta" was absent.
  ceph::bufferlist st_bl;
  r = txn_get_state(txn, pool, moid, "state", st_bl, st);
  if (r < 0) {
    return r;
  }
  if (st == ReadState::FOUND) {
    out_rec.set_state(mpu_state_from_str(st_bl.to_str()));
    out_found = true;
  }
  return 0;
}

int write_mpu_state_in_txn(
    rados::percolator::Txn& txn,
    const std::string& pool,
    const std::string& moid,
    const MpuStateRecord& rec,
    rados::percolator::AssertMode state_assert = rados::percolator::AssertMode::NONE) {
  ceph::bufferlist meta_bl;
  encode(rec, meta_bl);
  int r = txn.put_str(pool, moid, "state", mpu_state_to_str(rec.get_state()),
                      state_assert);
  if (r < 0) {
    return r;
  }
  return txn.put(pool, moid, "meta", std::move(meta_bl));
}

} // anonymous namespace
#endif // WITH_RADOSGW_RADOS

std::string mpu_state_to_str(MpuState s) {
  switch (s) {
    case MpuState::OPEN:       return "OPEN";
    case MpuState::COMPLETING: return "COMPLETING";
    case MpuState::COMPLETED:  return "COMPLETED";
    case MpuState::ABORTED:    return "ABORTED";
    case MpuState::UNKNOWN:
    default:                   return "UNKNOWN";
  }
}

MpuState mpu_state_from_str(std::string_view s) {
  if (s == "OPEN") return MpuState::OPEN;
  if (s == "COMPLETING") return MpuState::COMPLETING;
  if (s == "COMPLETED") return MpuState::COMPLETED;
  if (s == "ABORTED") return MpuState::ABORTED;
  return MpuState::UNKNOWN;
}

void MpuStateRecord::populate_selected_prefixes(
    const rgw::sal::MultipartUpload::prefix_map_t& prefixes,
    const std::string& default_prefix) {
  default_part_prefix = default_prefix;
  part_nums.clear();
  override_part_prefixes.clear();
  part_nums.reserve(prefixes.size());

  for (const auto& [part_num, pfx_set] : prefixes) {
    part_nums.push_back(part_num);
    if (pfx_set.empty()) {
      continue;
    }
    const std::string& selected = *pfx_set.begin();
    if (selected != default_part_prefix) {
      override_part_prefixes.emplace(part_num, selected);
    }
  }
}

void MpuStateRecord::extract_selected_prefixes(
    rgw::sal::MultipartUpload::prefix_map_t& out_prefixes) const {
  out_prefixes.clear();
  for (uint32_t part_num : part_nums) {
    auto& set = out_prefixes[part_num];
    auto oit = override_part_prefixes.find(part_num);
    if (oit != override_part_prefixes.end()) {
      set.insert(oit->second);
    } else if (!default_part_prefix.empty()) {
      set.insert(default_part_prefix);
    }
  }
}

#ifdef WITH_RADOSGW_RADOS

int mpu_get_state(Core& core,
                  const std::string& bucket_id,
                  const std::string& upload_id,
                  MpuStateRecord& out_rec,
                  bool& out_found) {
  out_rec = MpuStateRecord{};
  out_found = false;
  if (core.pool().empty() || bucket_id.empty() || upload_id.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  return core.run_read_txn([&](rados::percolator::Txn& txn) -> int {
    return read_mpu_state_in_txn(txn, core.pool(), moid, out_rec, out_found);
  });
}

int mpu_init(Core& core,
             const std::string& bucket_id,
             const std::string& upload_id,
             const std::string& oid) {
  if (core.pool().empty() || bucket_id.empty() || upload_id.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, core.pool(), moid, cur, found);
        if (tr < 0) {
          return map_txn_backend_err(tr);
        }
        if (found) {
          if (cur.get_state() == MpuState::OPEN && cur.oid == oid) {
            return 0;
          }
          return -EEXIST;
        }
        MpuStateRecord rec;
        rec.set_state(MpuState::OPEN);
        rec.bucket_id = bucket_id;
        rec.upload_id = upload_id;
        rec.oid = oid;
        rec.created_ts = txn.start_ts();
        int wr = write_mpu_state_in_txn(
            txn, core.pool(), moid, rec,
            rados::percolator::AssertMode::NOT_EXISTS);
        return (wr < 0) ? map_txn_backend_err(wr) : 0;
      },
      20,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int mpu_abort_unused(Core& core,
                     const std::string& bucket_id,
                     const std::string& upload_id) {
  if (core.pool().empty() || bucket_id.empty() || upload_id.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  return core.run_txn([&](rados::percolator::Txn& txn) -> int {
    MpuStateRecord cur;
    bool found = false;
    int tr = read_mpu_state_in_txn(txn, core.pool(), moid, cur, found);
    if (tr < 0) {
      return map_txn_backend_err(tr);
    }
    if (!found || cur.get_state() != MpuState::OPEN) {
      return 0;
    }
    MpuStateRecord rec = cur;
    rec.set_state(MpuState::ABORTED);
    rec.completed_ts = txn.start_ts();
    int wr = write_mpu_state_in_txn(txn, core.pool(), moid, rec);
    return (wr < 0) ? map_txn_backend_err(wr) : 0;
  });
}

int mpu_begin_complete(Core& core,
                       const MpuStateRecord& intent,
                       MpuStateRecord& out_existing) {
  out_existing = MpuStateRecord{};
  if (core.pool().empty() || intent.bucket_id.empty() ||
      intent.upload_id.empty() || intent.tag.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(intent.bucket_id, intent.upload_id);
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        out_existing = MpuStateRecord{};
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, core.pool(), moid, cur, found);
        if (tr < 0) {
          return map_txn_backend_err(tr);
        }
        if (!found) {
          return -ERR_NO_SUCH_UPLOAD;
        }
        if (cur.get_state() == MpuState::ABORTED) {
          out_existing = std::move(cur);
          return -ERR_NO_SUCH_UPLOAD;
        }
        if (cur.get_state() == MpuState::COMPLETED) {
          out_existing = std::move(cur);
          return -EALREADY;
        }
        if (cur.get_state() == MpuState::COMPLETING) {
          out_existing = std::move(cur);
          return -EBUSY;
        }
        MpuStateRecord rec = intent;
        rec.set_state(MpuState::COMPLETING);
        rec.created_ts = (cur.created_ts > 0) ? cur.created_ts : txn.start_ts();
        rec.completing_ts = txn.start_ts();
        rec.completed_ts = 0;
        rec.head_canceled = false;
        int wr = write_mpu_state_in_txn(txn, core.pool(), moid, rec);
        return (wr < 0) ? map_txn_backend_err(wr) : 0;
      },
      20,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int mpu_revert_completing(Core& core,
                          const std::string& bucket_id,
                          const std::string& upload_id,
                          const std::string& tag) {
  if (core.pool().empty() || bucket_id.empty() || upload_id.empty() || tag.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, core.pool(), moid, cur, found);
        if (tr < 0) {
          return map_txn_backend_err(tr);
        }
        if (!found || cur.get_state() != MpuState::COMPLETING || cur.tag != tag) {
          return 0;
        }
        MpuStateRecord rec;
        rec.set_state(MpuState::OPEN);
        rec.bucket_id = cur.bucket_id;
        rec.upload_id = cur.upload_id;
        rec.oid = cur.oid;
        rec.created_ts = cur.created_ts;
        int wr = write_mpu_state_in_txn(txn, core.pool(), moid, rec);
        return (wr < 0) ? map_txn_backend_err(wr) : 0;
      },
      20,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int mpu_transition_complete(Core& core,
                            const MpuStateRecord& completed_rec,
                            bool write_obj_marker,
                            MpuStateRecord& out_existing) {
  out_existing = MpuStateRecord{};
  if (core.pool().empty() || completed_rec.bucket_id.empty() ||
      completed_rec.upload_id.empty() || completed_rec.tag.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(completed_rec.bucket_id, completed_rec.upload_id);
  const std::string ooid = s3_obj_oid(completed_rec.bucket_id, completed_rec.oid);
  const std::string subkey = effective_subkey(completed_rec.version_id);

  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        out_existing = MpuStateRecord{};
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, core.pool(), moid, cur, found);
        if (tr < 0) {
          return map_txn_backend_err(tr);
        }
        if (!found) {
          return -ERR_NO_SUCH_UPLOAD;
        }
        if (cur.get_state() == MpuState::ABORTED) {
          out_existing = std::move(cur);
          return -ERR_NO_SUCH_UPLOAD;
        }
        if (cur.get_state() == MpuState::COMPLETED) {
          out_existing = std::move(cur);
          return -EALREADY;
        }
        if (cur.get_state() == MpuState::COMPLETING &&
            !cur.tag.empty() && cur.tag != completed_rec.tag) {
          out_existing = std::move(cur);
          return -EBUSY;
        }
        if (cur.get_state() != MpuState::COMPLETING) {
          return -EINVAL;
        }

        MpuStateRecord rec = completed_rec;
        rec.set_state(MpuState::COMPLETED);
        rec.created_ts = (cur.created_ts > 0) ? cur.created_ts : txn.start_ts();
        rec.completing_ts = (cur.completing_ts > 0) ? cur.completing_ts : txn.start_ts();
        rec.completed_ts = txn.start_ts();

        int wr = write_mpu_state_in_txn(txn, core.pool(), moid, rec);
        if (wr < 0) {
          return map_txn_backend_err(wr);
        }

        if (write_obj_marker && !completed_rec.oid.empty()) {
          S3ObjMarkerRecord orec;
          orec.exists = true;
          orec.upload_id = rec.upload_id;
          orec.tag = rec.tag;
          orec.version_id = rec.version_id;
          orec.etag = rec.etag;
          orec.size = rec.size;
          orec.completed_ts = rec.completed_ts;

          ceph::bufferlist obl;
          encode(orec, obl);
          wr = txn.put(core.pool(), ooid, subkey, std::move(obl));
          if (wr < 0) {
            return map_txn_backend_err(wr);
          }
        }
        return 0;
      },
      20,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int mpu_transition_abort(Core& core,
                         const std::string& bucket_id,
                         const std::string& upload_id,
                         const std::string& oid,
                         MpuStateRecord& out_existing) {
  out_existing = MpuStateRecord{};
  if (core.pool().empty() || bucket_id.empty() || upload_id.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  rados::percolator::TxnStats stats;
  int r = core.run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        out_existing = MpuStateRecord{};
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, core.pool(), moid, cur, found);
        if (tr < 0) {
          return map_txn_backend_err(tr);
        }
        if (!found) {
          return -ERR_NO_SUCH_UPLOAD;
        }
        if (cur.get_state() == MpuState::COMPLETED) {
          out_existing = std::move(cur);
          return -EALREADY;
        }
        if (cur.get_state() == MpuState::ABORTED) {
          out_existing = std::move(cur);
          return -ERR_NO_SUCH_UPLOAD;
        }
        if (cur.get_state() == MpuState::COMPLETING) {
          out_existing = std::move(cur);
          return -EBUSY;
        }
        MpuStateRecord rec;
        rec.set_state(MpuState::ABORTED);
        rec.bucket_id = bucket_id;
        rec.upload_id = upload_id;
        rec.oid = !cur.oid.empty() ? cur.oid : oid;
        rec.created_ts = (cur.created_ts > 0) ? cur.created_ts : txn.start_ts();
        rec.completed_ts = txn.start_ts();
        int wr = write_mpu_state_in_txn(txn, core.pool(), moid, rec);
        return (wr < 0) ? map_txn_backend_err(wr) : 0;
      },
      20,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

#endif // WITH_RADOSGW_RADOS

} // namespace rgw::percolator
