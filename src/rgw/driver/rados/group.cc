// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "group.h"

#include <list>
#include <optional>

#include "common/Formatter.h"
#include "common/ceph_json.h"
#include "common/errno.h"
#include "rgw_common.h"
#include "rgw_metadata.h"
#include "rgw_percolator_iam_groups.h"
#include "rgw_rados.h"
#include "rgw_user.h"

namespace rgwrados::group {

namespace {

inline int txn_err(int r) {
  if (r == -ESTALE || r == -EAGAIN || r == -ECANCELED) {
    return r;
  }
  return rgw::percolator::map_backend_error(r);
}

} // anonymous namespace

int read(const DoutPrefixProvider* dpp,
         RGWRados& store,
         std::string_view id,
         RGWGroupInfo& info,
         std::map<std::string, ceph::buffer::list>& attrs,
         ceph::real_time& mtime,
         RGWObjVersionTracker& objv)
{
  std::shared_ptr<rgw::percolator::Core> core;
  int r = store.get_percolator_core(dpp, core);
  if (r < 0) {
    return r;
  }
  const std::string goid = rgw::percolator::iam_groups::group_info_oid(id);
  return core->run_read_txn([&](rados::percolator::Txn& txn) -> int {
    bufferlist bl;
    rgw::percolator::ReadState st = rgw::percolator::ReadState::ABSENT;
    uint64_t cts = 0;
    int tr = rgw::percolator::txn_get_state(txn, core->pool(), goid,
                                            "info", bl, st, &cts);
    if (tr < 0) {
      return tr;
    }
    if (st != rgw::percolator::ReadState::FOUND) {
      return rgw::percolator::kErrLogicalNotFound;
    }
    try {
      rgw::percolator::iam_groups::PercolatorGroupRecord rec;
      auto it = bl.cbegin();
      decode(rec, it);
      auto iit = rec.info_bl.cbegin();
      decode(info, iit);
      attrs = std::move(rec.attrs);
      mtime = ceph::real_clock::now();
      objv.read_version.tag = "percolator";
      objv.read_version.ver = cts;
      objv.write_version = objv.read_version;
      objv.write_version.ver++;
    } catch (const buffer::error& e) {
      ldpp_dout(dpp, 0) << "ERROR: failed to decode percolator group info: "
          << e.what() << dendl;
      return -EIO;
    }
    if (info.id != id) {
      ldpp_dout(dpp, 0) << "ERROR: read group id mismatch "
          << info.id << " != " << id << dendl;
      return -EIO;
    }
    return 0;
  });
}

int read_by_name(const DoutPrefixProvider* dpp,
                 RGWRados& store,
                 std::string_view account_id,
                 std::string_view name,
                 RGWGroupInfo& info,
                 std::map<std::string, ceph::buffer::list>& attrs,
                 RGWObjVersionTracker& objv)
{
  std::shared_ptr<rgw::percolator::Core> core;
  int r = store.get_percolator_core(dpp, core);
  if (r < 0) {
    return r;
  }
  const std::string noid =
      rgw::percolator::iam_groups::group_name_oid(account_id, name);
  return core->run_read_txn([&](rados::percolator::Txn& txn) -> int {
    bufferlist nbl;
    rgw::percolator::ReadState nst = rgw::percolator::ReadState::ABSENT;
    int tr = rgw::percolator::txn_get_state(txn, core->pool(), noid,
                                            "id", nbl, nst);
    if (tr < 0) {
      return tr;
    }
    if (nst != rgw::percolator::ReadState::FOUND) {
      return rgw::percolator::kErrLogicalNotFound;
    }
    const std::string gid = nbl.to_str();
    bufferlist gbl;
    rgw::percolator::ReadState gst = rgw::percolator::ReadState::ABSENT;
    uint64_t cts = 0;
    tr = rgw::percolator::txn_get_state(
        txn, core->pool(),
        rgw::percolator::iam_groups::group_info_oid(gid),
        "info", gbl, gst, &cts);
    if (tr < 0) {
      return tr;
    }
    if (gst != rgw::percolator::ReadState::FOUND) {
      return rgw::percolator::kErrLogicalNotFound;
    }
    try {
      rgw::percolator::iam_groups::PercolatorGroupRecord rec;
      auto it = gbl.cbegin();
      decode(rec, it);
      auto iit = rec.info_bl.cbegin();
      decode(info, iit);
      attrs = std::move(rec.attrs);
      objv.read_version.tag = "percolator";
      objv.read_version.ver = cts;
      objv.write_version = objv.read_version;
      objv.write_version.ver++;
    } catch (const buffer::error& e) {
      ldpp_dout(dpp, 0) << "ERROR: failed to decode percolator group info: "
          << e.what() << dendl;
      return -EIO;
    }
    return 0;
  });
}

static int write_impl(const DoutPrefixProvider* dpp,
                      RGWRados& store,
                      const RGWGroupInfo& info,
                      const RGWGroupInfo* old_info,
                      const std::map<std::string, ceph::buffer::list>& attrs,
                      ceph::real_time /*mtime*/,
                      bool exclusive,
                      RGWObjVersionTracker& objv,
                      bool from_remote_zone)
{
  if (old_info && old_info->id != info.id) {
    ldpp_dout(dpp, 1) << "ERROR: can't modify group id" << dendl;
    return -EINVAL;
  }

  std::shared_ptr<rgw::percolator::Core> core;
  int r = store.get_percolator_core(dpp, core);
  if (r < 0) {
    return r;
  }

  const std::string& pool = core->pool();
  const std::string goid = rgw::percolator::iam_groups::group_info_oid(info.id);
  const std::string noid =
      rgw::percolator::iam_groups::group_name_oid(info.account_id, info.name);
  const std::string aoid =
      rgw::percolator::iam_groups::acct_groups_oid(info.account_id);
  const std::string new_lname = rgw::percolator::to_lower_copy(info.name);
  // Metadata-sync writes (from_remote_zone or !exclusive && !old_info) may
  // atomically reassign a group name during out-of-order swaps (#72948/#74117);
  // foreground CreateGroup/UpdateGroup keep strict -EEXIST uniqueness.
  const bool allow_name_reassign = from_remote_zone || (!exclusive && !old_info);

  rados::percolator::TxnOptions opts;
  opts.use_async_commit = true;
  opts.allow_one_pc = true;
  rados::percolator::TxnStats stats;

  r = core->run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        uint64_t membership_ver = 0;
        bool cur_found = false;
        uint64_t cur_cts = 0;
        std::optional<RGWGroupInfo> stored_info;

        // Always read current goid when !exclusive (even when old_info == nullptr)
        // so metadata-sync updates observe the exact previous name & membership_ver.
        if (!exclusive) {
          bufferlist cur_bl;
          rgw::percolator::ReadState st = rgw::percolator::ReadState::ABSENT;
          int tr = rgw::percolator::txn_get_state(txn, pool, goid, "info",
                                                  cur_bl, st, &cur_cts);
          if (tr < 0) {
            return txn_err(tr);
          }
          cur_found = (st == rgw::percolator::ReadState::FOUND);
          if (!cur_found) {
            if (old_info && !from_remote_zone) {
              return rgw::percolator::kErrLogicalNotFound;
            }
          } else {
            if (old_info && !from_remote_zone &&
                !rgw::percolator::verify_expected_version(objv.read_version, cur_cts)) {
              return rgw::percolator::kErrVersionMismatch;
            }
            try {
              rgw::percolator::iam_groups::PercolatorGroupRecord prev;
              auto it = cur_bl.cbegin();
              decode(prev, it);
              membership_ver = prev.membership_ver;
              RGWGroupInfo decoded_info;
              auto iit = prev.info_bl.cbegin();
              decode(decoded_info, iit);
              stored_info = std::move(decoded_info);
            } catch (const buffer::error& e) {
              ldpp_dout(dpp, 0) << "ERROR: failed to decode percolator group info: "
                  << e.what() << dendl;
              return -EIO;
            }
          }
        }

        const RGWGroupInfo* prev_info = stored_info ? &*stored_info : old_info;
        const bool same_lower_name = prev_info
            && prev_info->account_id == info.account_id
            && rgw::percolator::to_lower_copy(prev_info->name) == new_lname;
        const bool adding_to_acct = (!prev_info) && !info.account_id.empty();
        const int32_t max_groups = (adding_to_acct && !from_remote_zone)
            ? rgw::percolator::iam_groups::get_acct_max_groups(info.account_id)
            : -1;

        bool name_already_self = false;
        if (!same_lower_name && !info.name.empty()) {
          bufferlist nbl;
          rgw::percolator::ReadState nst = rgw::percolator::ReadState::ABSENT;
          int tr = rgw::percolator::txn_get_state(txn, pool, noid, "id", nbl, nst);
          if (tr < 0) {
            return txn_err(tr);
          }
          if (nst == rgw::percolator::ReadState::FOUND) {
            const std::string cur_owner = nbl.to_str();
            name_already_self = (cur_owner == info.id);
            if (exclusive || !name_already_self) {
              if (!allow_name_reassign || exclusive) {
                ldpp_dout(dpp, 1) << "ERROR: group name " << info.name
                    << " already taken for group id " << cur_owner << dendl;
                return -EEXIST;
              }
              // Metadata-sync atomic name reassignment: overwrite noid & acct_groups
              // cleanly inside this Percolator Txn instead of deadlocking on -EEXIST.
            }
          }
        }

        uint32_t cur_count = 0;
        if (adding_to_acct) {
          bufferlist cbl;
          rgw::percolator::ReadState cst = rgw::percolator::ReadState::ABSENT;
          int tr = rgw::percolator::txn_get_state(txn, pool, aoid,
                                                  "meta:count", cbl, cst);
          if (tr < 0) {
            return txn_err(tr);
          }
          if (cst == rgw::percolator::ReadState::FOUND) {
            try {
              auto cit = cbl.cbegin();
              decode(cur_count, cit);
            } catch (const buffer::error&) {
              return -EIO;
            }
          } else {
            std::map<std::string, bufferlist> existing;
            tr = rgw::percolator::scan_all_prefix(txn, pool, aoid, "item:", existing);
            if (tr < 0) {
              return txn_err(tr);
            }
            cur_count = static_cast<uint32_t>(existing.size());
          }
          if (max_groups >= 0 && cur_count >= static_cast<uint32_t>(max_groups)) {
            return -ERR_LIMIT_EXCEEDED;
          }
        }

        rgw::percolator::iam_groups::PercolatorGroupRecord rec;
        encode(info, rec.info_bl);
        rec.attrs = attrs;
        rec.membership_ver = membership_ver;
        bufferlist rec_bl;
        encode(rec, rec_bl);

        const rados::percolator::AssertMode goid_assert = exclusive
            ? rados::percolator::AssertMode::NOT_EXISTS
            : ((old_info && cur_found && !from_remote_zone)
                   ? rados::percolator::AssertMode::EXISTS
                   : rados::percolator::AssertMode::NONE);
        int tr = txn.put(pool, goid, "info", std::move(rec_bl), goid_assert);
        if (tr < 0) {
          return txn_err(tr);
        }

        if (!cur_found) {
          tr = txn.put_str(pool, rgw::percolator::iam_groups::group_index_oid(),
                           "g:" + info.id, "");
          if (tr < 0) {
            return txn_err(tr);
          }
        }

        if (prev_info && !same_lower_name && !prev_info->name.empty()) {
          const std::string prev_noid =
              rgw::percolator::iam_groups::group_name_oid(prev_info->account_id, prev_info->name);
          const std::string prev_lname = rgw::percolator::to_lower_copy(prev_info->name);
          // Verify prev_noid still points to info.id before deleting so an
          // out-of-order swap never wipes another group's newly claimed name!
          bufferlist pnbl;
          rgw::percolator::ReadState pnst = rgw::percolator::ReadState::ABSENT;
          tr = rgw::percolator::txn_get_state(txn, pool, prev_noid, "id", pnbl, pnst);
          if (tr < 0) {
            return txn_err(tr);
          }
          if (pnst == rgw::percolator::ReadState::FOUND && pnbl.to_str() == info.id) {
            tr = txn.del(pool, prev_noid, "id");
            if (tr < 0) {
              return txn_err(tr);
            }
          }
          if (!prev_info->account_id.empty()) {
            const std::string prev_aoid =
                rgw::percolator::iam_groups::acct_groups_oid(prev_info->account_id);
            bufferlist pabl;
            rgw::percolator::ReadState past = rgw::percolator::ReadState::ABSENT;
            tr = rgw::percolator::txn_get_state(txn, pool, prev_aoid,
                                                "item:" + prev_lname, pabl, past);
            if (tr < 0) {
              return txn_err(tr);
            }
            if (past == rgw::percolator::ReadState::FOUND && pabl.to_str() == info.id) {
              tr = txn.del(pool, prev_aoid, "item:" + prev_lname);
              if (tr < 0) {
                return txn_err(tr);
              }
            }
          }
        }

        if (!same_lower_name && !info.name.empty()) {
          const rados::percolator::AssertMode name_assert =
              (!allow_name_reassign && !name_already_self && (exclusive || old_info))
                  ? rados::percolator::AssertMode::NOT_EXISTS
                  : rados::percolator::AssertMode::NONE;
          tr = txn.put_str(pool, noid, "id", info.id, name_assert);
          if (tr < 0) {
            return txn_err(tr);
          }
          if (!info.account_id.empty()) {
            tr = txn.put_str(pool, aoid, "item:" + new_lname, info.id, name_assert);
            if (tr < 0) {
              return txn_err(tr);
            }
          }
        }

        if (adding_to_acct) {
          bufferlist ncbl;
          uint32_t next_count = cur_count + 1;
          encode(next_count, ncbl);
          tr = txn.put(pool, aoid, "meta:count", std::move(ncbl));
          if (tr < 0) {
            return txn_err(tr);
          }
        }

        return 0;
      },
      /*max_retries=*/64,
      opts,
      &stats);
  if (r < 0) {
    return r;
  }
  objv.read_version.tag = "percolator";
  objv.read_version.ver = stats.commit_ts;
  objv.write_version = objv.read_version;
  return 0;
}

int write(const DoutPrefixProvider* dpp,
          RGWRados& store,
          const RGWGroupInfo& info,
          const RGWGroupInfo* old_info,
          const std::map<std::string, ceph::buffer::list>& attrs,
          ceph::real_time mtime,
          bool exclusive,
          RGWObjVersionTracker& objv)
{
  return write_impl(dpp, store, info, old_info,
                    attrs, mtime, exclusive, objv, /*from_remote_zone=*/false);
}

int remove(const DoutPrefixProvider* dpp,
           RGWRados& store,
           const RGWGroupInfo& info,
           RGWObjVersionTracker& objv)
{
  std::shared_ptr<rgw::percolator::Core> core;
  int r = store.get_percolator_core(dpp, core);
  if (r < 0) {
    return r;
  }

  const std::string& pool = core->pool();
  const std::string goid = rgw::percolator::iam_groups::group_info_oid(info.id);
  const std::string moid = rgw::percolator::iam_groups::group_members_oid(info.id);

  rados::percolator::TxnOptions opts;
  opts.use_async_commit = true;
  opts.allow_one_pc = true;
  rados::percolator::TxnStats stats;

  r = core->run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        bufferlist gbl;
        rgw::percolator::ReadState gst = rgw::percolator::ReadState::ABSENT;
        uint64_t gcts = 0;
        int tr = rgw::percolator::txn_get_state(txn, pool, goid, "info",
                                                gbl, gst, &gcts);
        if (tr < 0) {
          return txn_err(tr);
        }
        if (gst != rgw::percolator::ReadState::FOUND) {
          return rgw::percolator::kErrLogicalNotFound;
        }

        rgw::percolator::iam_groups::PercolatorGroupRecord grec;
        RGWGroupInfo cur_info;
        try {
          auto it = gbl.cbegin();
          decode(grec, it);
          auto iit = grec.info_bl.cbegin();
          decode(cur_info, iit);
        } catch (const buffer::error& e) {
          ldpp_dout(dpp, 0) << "ERROR: failed to decode percolator group info: "
              << e.what() << dendl;
          return -EIO;
        }

        // Atomic empty-members check inside the same Percolator Txn
        // (fixes #81348/#81349/#81351).
        std::map<std::string, bufferlist> members;
        tr = txn.scan(pool, moid, "u:", members, 2);
        if (tr < 0) {
          return txn_err(tr);
        }
        if (!members.empty()) {
          return -ENOTEMPTY;
        }

        if (!rgw::percolator::verify_expected_version(objv.read_version, gcts)) {
          // Concurrent policy/metadata/membership change on goid.info:
          // let caller reload & re-check.
          return rgw::percolator::kErrVersionMismatch;
        }

        const std::string cur_acct = cur_info.account_id.empty()
            ? info.account_id : cur_info.account_id;
        const std::string cur_name = cur_info.name.empty()
            ? info.name : cur_info.name;
        const std::string cur_noid =
            rgw::percolator::iam_groups::group_name_oid(cur_acct, cur_name);
        const std::string cur_aoid =
            rgw::percolator::iam_groups::acct_groups_oid(cur_acct);
        const std::string cur_lname = rgw::percolator::to_lower_copy(cur_name);

        tr = txn.del(pool, goid, "info", rados::percolator::AssertMode::EXISTS);
        if (tr < 0) {
          return txn_err(tr);
        }
        tr = txn.del(pool, rgw::percolator::iam_groups::group_index_oid(),
                     "g:" + info.id);
        if (tr < 0) {
          return txn_err(tr);
        }
        if (!cur_name.empty()) {
          // Only remove cur_noid if it still points to info.id (protects against
          // out-of-order metadata-sync deletes after a name swap/recreate).
          bufferlist nbl;
          rgw::percolator::ReadState nst = rgw::percolator::ReadState::ABSENT;
          tr = rgw::percolator::txn_get_state(txn, pool, cur_noid, "id", nbl, nst);
          if (tr < 0) {
            return txn_err(tr);
          }
          if (nst == rgw::percolator::ReadState::FOUND && nbl.to_str() == info.id) {
            tr = txn.del(pool, cur_noid, "id");
            if (tr < 0) {
              return txn_err(tr);
            }
          }
        }
        if (!cur_acct.empty()) {
          if (!cur_name.empty()) {
            bufferlist abl;
            rgw::percolator::ReadState ast = rgw::percolator::ReadState::ABSENT;
            tr = rgw::percolator::txn_get_state(txn, pool, cur_aoid,
                                                "item:" + cur_lname, abl, ast);
            if (tr < 0) {
              return txn_err(tr);
            }
            if (ast == rgw::percolator::ReadState::FOUND && abl.to_str() == info.id) {
              tr = txn.del(pool, cur_aoid, "item:" + cur_lname);
              if (tr < 0) {
                return txn_err(tr);
              }
            }
          }
          bufferlist cbl;
          rgw::percolator::ReadState cst = rgw::percolator::ReadState::ABSENT;
          tr = rgw::percolator::txn_get_state(txn, pool, cur_aoid,
                                              "meta:count", cbl, cst);
          if (tr < 0) {
            return txn_err(tr);
          }
          if (cst == rgw::percolator::ReadState::FOUND) {
            uint32_t cur_count = 0;
            try {
              auto cit = cbl.cbegin();
              decode(cur_count, cit);
            } catch (const buffer::error&) {
              return -EIO;
            }
            uint32_t next_count = cur_count > 0 ? (cur_count - 1) : 0;
            bufferlist ncbl;
            encode(next_count, ncbl);
            tr = txn.put(pool, cur_aoid, "meta:count", std::move(ncbl));
            if (tr < 0) {
              return txn_err(tr);
            }
          }
        }

        return 0;
      },
      /*max_retries=*/64,
      opts,
      &stats);
  if (r < 0) {
    return r;
  }
  objv.read_version.tag = "percolator";
  objv.read_version.ver = stats.commit_ts;
  objv.write_version = objv.read_version;
  return 0;
}


// metadata abstraction

struct CompleteInfo {
  RGWGroupInfo info;
  std::map<std::string, bufferlist> attrs;
  bool has_attrs = false;

  void dump(Formatter* f) const {
    info.dump(f);
    encode_json("attrs", attrs, f);
  }

  void decode_json(JSONObj* obj) {
    decode_json_obj(info, obj);
    has_attrs = JSONDecoder::decode_json("attrs", attrs, obj);
  }
};

class MetadataObject : public RGWMetadataObject {
  CompleteInfo aci;
 public:
  MetadataObject(CompleteInfo& aci, const obj_version& v, ceph::real_time m)
    : RGWMetadataObject(v, m), aci(std::move(aci)) {}

  void dump(Formatter *f) const override {
    aci.dump(f);
  }

  CompleteInfo& get() { return aci; }
};

struct PercolatorGroupLister {
  std::shared_ptr<rgw::percolator::Core> core;
  std::string marker;
  bool done = false;
};

class MetadataHandler : public RGWMetadataHandler {
  RGWRados* store;
 public:
  explicit MetadataHandler(RGWRados* store)
    : store(store) {}

  std::string get_type() override { return "group"; }

  RGWMetadataObject* get_meta_obj(JSONObj* obj,
                                  const obj_version& objv,
                                  const ceph::real_time& mtime) override
  {
    CompleteInfo aci;
    try {
      decode_json_obj(aci, obj);
    } catch (const JSONDecoder::err&) {
      return nullptr;
    }
    return new MetadataObject(aci, objv, mtime);
  }

  int get(std::string& entry, RGWMetadataObject** obj,
          optional_yield /*y*/, const DoutPrefixProvider* dpp) override
  {
    if (!store) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    const std::string& group_id = entry;
    CompleteInfo aci;
    RGWObjVersionTracker objv;
    ceph::real_time mtime;

    int r = read(dpp, *store, group_id,
                 aci.info, aci.attrs, mtime, objv);
    if (r < 0) {
      return r;
    }

    *obj = new MetadataObject(aci, objv.read_version, mtime);
    return 0;
  }

  int put(std::string& entry, RGWMetadataObject* obj,
          RGWObjVersionTracker& objv, optional_yield /*y*/,
          const DoutPrefixProvider* dpp,
          RGWMDLogSyncType type, bool from_remote_zone) override
  {
    if (!store) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    const std::string& group_id = entry;
    auto group_obj = static_cast<MetadataObject*>(obj);
    const auto& new_info = group_obj->get().info;

    // group id must match metadata key
    if (new_info.id != group_id) {
      return -EINVAL;
    }

    // read existing metadata
    RGWGroupInfo old_info;
    std::map<std::string, ceph::buffer::list> old_attrs;
    ceph::real_time old_mtime;
    int r = read(dpp, *store, group_id,
                 old_info, old_attrs, old_mtime, objv);
    if (r < 0 && r != -ENOENT) {
      return r;
    }
    const RGWGroupInfo* pold_info = (r == -ENOENT ? nullptr : &old_info);

    // write/overwrite metadata
    constexpr bool exclusive = false;
    return write_impl(dpp, *store, new_info, pold_info,
                      group_obj->get().attrs, obj->get_mtime(),
                      exclusive, objv,
                      from_remote_zone || type == RGWMDLogSyncType::APPLY_ALWAYS);
  }

  int remove(std::string& entry, RGWObjVersionTracker& objv,
             optional_yield /*y*/, const DoutPrefixProvider* dpp) override
  {
    if (!store) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    const std::string& group_id = entry;

    // read existing metadata
    RGWGroupInfo info;
    std::map<std::string, ceph::buffer::list> attrs;
    ceph::real_time mtime;
    int r = read(dpp, *store, group_id,
                 info, attrs, mtime, objv);
    if (r < 0) {
      return r;
    }

    return group::remove(dpp, *store, info, objv);
  }

  int mutate(const std::string& entry,
             const ceph::real_time& mtime,
             RGWObjVersionTracker* objv,
             optional_yield y,
             const DoutPrefixProvider* dpp,
             RGWMDLogStatus op_type,
             std::function<int()> f) override
  {
    return -ENOTSUP; // unused
  }

  int list_keys_init(const DoutPrefixProvider* dpp,
                     const std::string& marker, void** phandle) override
  {
    if (!store) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    auto lister = std::make_unique<PercolatorGroupLister>();
    int r = store->get_percolator_core(dpp, lister->core);
    if (r < 0) {
      return r;
    }
    lister->marker = marker;
    *phandle = lister.release();
    return 0;
  }

  int list_keys_next(const DoutPrefixProvider* dpp, void* handle, int max,
                     std::list<std::string>& keys, bool* truncated) override
  {
    keys.clear();
    auto lister = static_cast<PercolatorGroupLister*>(handle);
    if (!lister || lister->done || max <= 0) {
      if (truncated) {
        *truncated = false;
      }
      return 0;
    }
    const std::string start_after =
        lister->marker.empty() ? std::string{} : ("g:" + lister->marker);
    std::map<std::string, bufferlist> page;
    bool more = false;
    int r = lister->core->run_read_txn([&](rados::percolator::Txn& txn) -> int {
      page.clear();
      more = false;
      return txn.scan(lister->core->pool(),
                      rgw::percolator::iam_groups::group_index_oid(),
                      "g:", page, static_cast<uint32_t>(max),
                      start_after, &more);
    });
    if (r < 0) {
      return r;
    }
    for (const auto& [k, _] : page) {
      if (k.size() > 2) {
        std::string gid = k.substr(2);
        lister->marker = gid;
        keys.push_back(std::move(gid));
      }
    }
    if (!more) {
      lister->done = true;
    }
    if (truncated) {
      *truncated = more;
    }
    return 0;
  }

  void list_keys_complete(void* handle) override
  {
    delete static_cast<PercolatorGroupLister*>(handle);
  }

  std::string get_marker(void* handle) override
  {
    auto lister = static_cast<PercolatorGroupLister*>(handle);
    return lister ? lister->marker : std::string{};
  }
};

auto create_metadata_handler(RGWRados* store)
    -> std::unique_ptr<RGWMetadataHandler>
{
  return std::make_unique<MetadataHandler>(store);
}

} // namespace rgwrados::group
