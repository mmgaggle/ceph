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

#include <boost/algorithm/string.hpp>
#include "common/errno.h"
#include "account.h"
#include "groups.h"
#include "rgw_common.h"
#include "rgw_metadata.h"
#include "rgw_metadata_lister.h"
#include "rgw_obj_types.h"
#include "rgw_string.h"
#include "rgw_tools.h"
#include "rgw_user.h"
#include "rgw_zone.h"
#include "rgw_percolator_iam_groups.h"
#include "services/svc_sys_obj.h"

namespace rgwrados::group {

static constexpr std::string_view info_oid_prefix = "info.";
static constexpr std::string_view name_oid_prefix = "name.";
static constexpr std::string_view users_oid_prefix = "users.";

// metadata keys/objects
std::string get_users_key(std::string_view group_id) {
  return string_cat_reserve(users_oid_prefix, group_id);
}
rgw_raw_obj get_users_obj(const RGWZoneParams& zone,
                          std::string_view group_id) {
  return {zone.group_pool, get_users_key(group_id)};
}

static std::string get_group_key(std::string_view group_id) {
  return string_cat_reserve(info_oid_prefix, group_id);
}
static rgw_raw_obj get_group_obj(const RGWZoneParams& zone,
                                 std::string_view group_id) {
  return {zone.group_pool, get_group_key(group_id)};
}

static std::string get_name_key(std::string_view account,
                                std::string_view name) {
  // names are case-insensitive, so store them in lower case
  std::string lower_name{name};
  boost::algorithm::to_lower(lower_name);
  return string_cat_reserve(name_oid_prefix, account, "$", lower_name);
}
static rgw_raw_obj get_name_obj(const RGWZoneParams& zone,
                                std::string_view account,
                                std::string_view name) {
  return {zone.group_pool, get_name_key(account, name)};
}


struct NameObj {
  rgw_raw_obj obj;
  RGWUID data;
  RGWObjVersionTracker objv;
};

static int read_name(const DoutPrefixProvider* dpp,
                     optional_yield y,
                     RGWSI_SysObj& sysobj,
                     NameObj& name)
{
  bufferlist bl;
  int r = rgw_get_system_obj(&sysobj, name.obj.pool, name.obj.oid,
                             bl, &name.objv, nullptr, y, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "failed to read " << name.obj.oid
        << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  try {
    auto p = bl.cbegin();
    decode(name.data, p);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode group name: "
        << e.what() << dendl;
    return -EIO;
  }
  return 0;
}

static int write_name(const DoutPrefixProvider* dpp,
                      optional_yield y,
                      RGWSI_SysObj& sysobj,
                      NameObj& name,
                      bool exclusive = true)
{
  bufferlist bl;
  encode(name.data, bl);

  return rgw_put_system_obj(dpp, &sysobj, name.obj.pool,
                            name.obj.oid, bl, exclusive,
                            &name.objv, ceph::real_time{}, y);
}


int read(const DoutPrefixProvider* dpp,
         optional_yield y,
         RGWSI_SysObj& sysobj,
         const RGWZoneParams& zone,
         std::string_view id,
         RGWGroupInfo& info,
         std::map<std::string, ceph::buffer::list>& attrs,
         ceph::real_time& mtime,
         RGWObjVersionTracker& objv)
{
  CephContext* cct = sysobj.ctx() ? sysobj.ctx() : (dpp ? dpp->get_cct() : nullptr);
  if (rgw::percolator::iam_groups::enabled(cct)) {
    rgw::percolator::iam_groups::ClientHandle ph;
    int pr = rgw::percolator::iam_groups::get_client(
        cct, sysobj.get_rados(), zone.control_pool.name, zone.domain_root.name, ph);
    if (pr < 0) {
      return pr;
    }
    const uint64_t snap_ts = rgw::percolator::iam_groups::ScopedSnapshotTs::current();
    for (int attempt = 0; attempt < 3; ++attempt) {
      std::unique_ptr<rados::percolator::Txn> txn;
      pr = ph.client->begin_read_only(txn, snap_ts);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      bufferlist bl;
      bool found = false;
      uint64_t cts = 0;
      pr = txn->get(ph.pool, rgw::percolator::iam_groups::group_info_oid(id),
                    "info", bl, found, &cts);
      if (pr == -ESTALE && snap_ts == 0) {
        continue;
      }
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      if (found) {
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
      }
      if (cts > 0) {
        // Explicitly deleted in Percolator: do not fall back to legacy object
        return -ENOENT;
      }
      // Never written in Percolator: upgrade-safe fallback to legacy RADOS object
      break;
    }
    if (pr == -ESTALE) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
  }

  const rgw_raw_obj obj = get_group_obj(zone, id);

  bufferlist bl;
  int r = rgw_get_system_obj(&sysobj, obj.pool, obj.oid, bl,
                             &objv, &mtime, y, dpp, &attrs);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "group lookup with id=" << id
        << " failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  try {
    auto p = bl.cbegin();
    decode(info, p);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode group info: "
        << e.what() << dendl;
    return -EIO;
  }
  if (info.id != id) {
    ldpp_dout(dpp, 0) << "ERROR: read group id mismatch "
        << info.id << " != " << id << dendl;
    return -EIO;
  }
  return 0;
}

int read_by_name(const DoutPrefixProvider* dpp,
                 optional_yield y,
                 RGWSI_SysObj& sysobj,
                 const RGWZoneParams& zone,
                 std::string_view tenant,
                 std::string_view name,
                 RGWGroupInfo& info,
                 std::map<std::string, ceph::buffer::list>& attrs,
                 RGWObjVersionTracker& objv)
{
  CephContext* cct = sysobj.ctx() ? sysobj.ctx() : (dpp ? dpp->get_cct() : nullptr);
  if (rgw::percolator::iam_groups::enabled(cct)) {
    rgw::percolator::iam_groups::ClientHandle ph;
    int pr = rgw::percolator::iam_groups::get_client(
        cct, sysobj.get_rados(), zone.control_pool.name, zone.domain_root.name, ph);
    if (pr < 0) {
      return pr;
    }
    const uint64_t snap_ts = rgw::percolator::iam_groups::ScopedSnapshotTs::current();
    for (int attempt = 0; attempt < 3; ++attempt) {
      std::unique_ptr<rados::percolator::Txn> txn;
      pr = ph.client->begin_read_only(txn, snap_ts);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      bufferlist nbl;
      bool nfound = false;
      uint64_t ncts = 0;
      pr = txn->get(ph.pool, rgw::percolator::iam_groups::group_name_oid(tenant, name),
                    "id", nbl, nfound, &ncts);
      if (pr == -ESTALE && snap_ts == 0) {
        continue;
      }
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      if (nfound) {
        const std::string gid = nbl.to_str();
        bufferlist gbl;
        bool gfound = false;
        uint64_t cts = 0;
        pr = txn->get(ph.pool, rgw::percolator::iam_groups::group_info_oid(gid),
                      "info", gbl, gfound, &cts);
        if (pr == -ESTALE && snap_ts == 0) {
          continue;
        }
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
        if (!gfound) {
          return -ENOENT;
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
          return 0;
        } catch (const buffer::error& e) {
          ldpp_dout(dpp, 0) << "ERROR: failed to decode percolator group info: "
              << e.what() << dendl;
          return -EIO;
        }
      }
      if (ncts > 0) {
        // Explicitly deleted or renamed away in Percolator
        return -ENOENT;
      }
      // Never written in Percolator: upgrade-safe fallback to legacy RADOS objects
      break;
    }
    if (pr == -ESTALE) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
  }

  auto nameobj = NameObj{.obj = get_name_obj(zone, tenant, name)};
  int r = read_name(dpp, y, sysobj, nameobj);
  if (r < 0) {
    return r;
  }
  ceph::real_time mtime; // ignored
  return read(dpp, y, sysobj, zone, nameobj.data.id, info, attrs, mtime, objv);
}


static int write_impl(const DoutPrefixProvider* dpp,
                      optional_yield y,
                      RGWSI_SysObj& sysobj,
                      librados::Rados& rados,
                      const RGWZoneParams& zone,
                      const RGWGroupInfo& info,
                      const RGWGroupInfo* old_info,
                      const std::map<std::string, ceph::buffer::list>& attrs,
                      ceph::real_time mtime,
                      bool exclusive,
                      RGWObjVersionTracker& objv,
                      bool from_remote_zone)
{
  CephContext* cct = sysobj.ctx() ? sysobj.ctx() : (dpp ? dpp->get_cct() : nullptr);
  if (rgw::percolator::iam_groups::enabled(cct)) {
    rgw::percolator::iam_groups::ClientHandle ph;
    int pr = rgw::percolator::iam_groups::get_client(
        cct, &rados, zone.control_pool.name, zone.domain_root.name, ph);
    if (pr < 0) {
      return pr;
    }
    const std::string& pool = ph.pool;
    const std::string goid = rgw::percolator::iam_groups::group_info_oid(info.id);
    const std::string noid = rgw::percolator::iam_groups::group_name_oid(info.account_id, info.name);
    const std::string aoid = rgw::percolator::iam_groups::acct_groups_oid(info.account_id);
    const std::string new_lname = rgw::percolator::iam_groups::to_lower_copy(info.name);
    // Metadata-sync writes (from_remote_zone or !exclusive && !old_info) may
    // atomically reassign a group name during out-of-order swaps (#72948/#74117);
    // foreground CreateGroup/UpdateGroup keep strict -EEXIST uniqueness.
    const bool allow_name_reassign = from_remote_zone || (!exclusive && !old_info);

    if (old_info && old_info->id != info.id) {
      ldpp_dout(dpp, 1) << "ERROR: can't modify group id" << dendl;
      return -EINVAL;
    }

    rados::percolator::TxnOptions opts;
    opts.use_async_commit = true;
    opts.allow_one_pc = true;

    for (int attempt = 0; attempt < 64; ++attempt) {
      std::unique_ptr<rados::percolator::Txn> txn;
      pr = ph.client->begin(txn, opts);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }

      uint64_t membership_ver = 0;
      bool cur_found = false;
      uint64_t cur_cts = 0;
      std::optional<RGWGroupInfo> stored_info;
      // Always read current goid when !exclusive (even when old_info == nullptr)
      // so metadata-sync updates observe the exact previous name & membership_ver.
      if (!exclusive) {
        bufferlist cur_bl;
        pr = txn->get(pool, goid, "info", cur_bl, cur_found, &cur_cts);
        if (pr == -ESTALE) {
          std::this_thread::sleep_for(
              std::chrono::milliseconds(2 + (attempt % 5) * 2));
          continue;
        }
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
        if (!cur_found) {
          if (old_info && !from_remote_zone &&
              (cur_cts > 0 || objv.read_version.tag == "percolator")) {
            return -ENOENT;
          }
          // Legacy pre-upgrade group not yet in Percolator, or new sync write
        } else {
          if (old_info && !from_remote_zone &&
              objv.read_version.tag == "percolator" &&
              objv.read_version.ver != cur_cts) {
            return -ECANCELED;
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
          && rgw::percolator::iam_groups::to_lower_copy(prev_info->name) == new_lname;
      const bool adding_to_acct = (!prev_info) && !info.account_id.empty();
      const int32_t max_groups = (adding_to_acct && !from_remote_zone)
          ? rgw::percolator::iam_groups::get_acct_max_groups(info.account_id)
          : -1;

      bool name_already_self = false;
      if (!same_lower_name && !info.name.empty()) {
        bufferlist nbl;
        bool nfound = false;
        pr = txn->get(pool, noid, "id", nbl, nfound);
        if (pr == -ESTALE) {
          std::this_thread::sleep_for(
              std::chrono::milliseconds(2 + (attempt % 5) * 2));
          continue;
        }
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
        if (nfound) {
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
        bool cfound = false;
        pr = txn->get(pool, aoid, "meta:count", cbl, cfound);
        if (pr == -ESTALE) {
          std::this_thread::sleep_for(
              std::chrono::milliseconds(2 + (attempt % 5) * 2));
          continue;
        }
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
        if (cfound) {
          try {
            auto cit = cbl.cbegin();
            decode(cur_count, cit);
          } catch (const buffer::error&) {
            return -EIO;
          }
        } else {
          std::map<std::string, bufferlist> existing;
          pr = txn->scan(pool, aoid, "item:", existing, 10000);
          if (pr == -ESTALE) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(2 + (attempt % 5) * 2));
            continue;
          }
          if (pr < 0) {
            return rgw::percolator::iam_groups::map_backend_error(pr);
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
      pr = txn->put(pool, goid, "info", std::move(rec_bl), goid_assert);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }

      const bool migrating_legacy = old_info && !cur_found;
      if (prev_info && !same_lower_name && !prev_info->name.empty()) {
        const std::string prev_noid =
            rgw::percolator::iam_groups::group_name_oid(prev_info->account_id, prev_info->name);
        const std::string prev_lname =
            rgw::percolator::iam_groups::to_lower_copy(prev_info->name);
        // Verify prev_noid still points to info.id before deleting so an
        // out-of-order swap never wipes another group's newly claimed name!
        bufferlist pnbl;
        bool pnfound = false;
        pr = txn->get(pool, prev_noid, "id", pnbl, pnfound);
        if (pr == -ESTALE) {
          std::this_thread::sleep_for(
              std::chrono::milliseconds(2 + (attempt % 5) * 2));
          continue;
        }
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
        if (pnfound && pnbl.to_str() == info.id) {
          pr = txn->del(pool, prev_noid, "id");
          if (pr < 0) {
            return rgw::percolator::iam_groups::map_backend_error(pr);
          }
        }
        if (!prev_info->account_id.empty()) {
          const std::string prev_aoid =
              rgw::percolator::iam_groups::acct_groups_oid(prev_info->account_id);
          bufferlist pabl;
          bool pafound = false;
          pr = txn->get(pool, prev_aoid, "item:" + prev_lname, pabl, pafound);
          if (pr == -ESTALE) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(2 + (attempt % 5) * 2));
            continue;
          }
          if (pr < 0) {
            return rgw::percolator::iam_groups::map_backend_error(pr);
          }
          if (pafound && pabl.to_str() == info.id) {
            pr = txn->del(pool, prev_aoid, "item:" + prev_lname);
            if (pr < 0) {
              return rgw::percolator::iam_groups::map_backend_error(pr);
            }
          }
        }
      }
      if ((!same_lower_name || migrating_legacy) && !info.name.empty()) {
        const rados::percolator::AssertMode name_assert =
            (!migrating_legacy && !allow_name_reassign && !name_already_self &&
             (exclusive || old_info))
                ? rados::percolator::AssertMode::NOT_EXISTS
                : rados::percolator::AssertMode::NONE;
        pr = txn->put_str(pool, noid, "id", info.id, name_assert);
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
        if (!info.account_id.empty()) {
          pr = txn->put_str(pool, aoid, "item:" + new_lname, info.id, name_assert);
          if (pr < 0) {
            return rgw::percolator::iam_groups::map_backend_error(pr);
          }
        }
      }
      if (adding_to_acct) {
        bufferlist ncbl;
        uint32_t next_count = cur_count + 1;
        encode(next_count, ncbl);
        pr = txn->put(pool, aoid, "meta:count", std::move(ncbl));
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
      }

      pr = txn->commit();
      if ((pr == -ECANCELED || pr == -EAGAIN || pr == -ESTALE) &&
          txn->stats().outcome != rados::percolator::TxnOutcome::UNKNOWN) {
        if (pr == -ECANCELED && !exclusive && !from_remote_zone &&
            objv.read_version.tag == "percolator") {
          return -ECANCELED;
        }
        std::this_thread::sleep_for(
            std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (pr == 0) {
        objv.read_version.tag = "percolator";
        objv.read_version.ver = txn->stats().commit_ts;
        objv.write_version = objv.read_version;
        return 0;
      }
      if (pr == -EEXIST) {
        return -EEXIST;
      }
      return rgw::percolator::iam_groups::map_backend_error(pr);
    }
    return -ECANCELED;
  }

  const rgw_raw_obj obj = get_group_obj(zone, info.id);

  const bool same_name = old_info
      && old_info->account_id == info.account_id
      && boost::iequals(old_info->name, info.name);

  std::optional<NameObj> remove_name;
  if (old_info) {
    if (old_info->id != info.id) {
      ldpp_dout(dpp, 1) << "ERROR: can't modify group id" << dendl;
      return -EINVAL;
    }
    if (!same_name && !old_info->name.empty()) {
      // read old group name object
      NameObj nameobj;
      nameobj.obj = get_name_obj(zone, old_info->account_id, old_info->name);
      int r = read_name(dpp, y, sysobj, nameobj);
      if (r == -ENOENT) {
        // leave remove_name empty
      } else if (r < 0) {
        return r;
      } else if (nameobj.data.id == info.id) {
        remove_name = std::move(nameobj);
      }
    }
  } // old_info

  if (!same_name && !info.name.empty()) {
    // read new account name object
    NameObj nameobj;
    nameobj.obj = get_name_obj(zone, info.account_id, info.name);
    int r = read_name(dpp, y, sysobj, nameobj);
    if (r == -ENOENT) {
      // write the new name object below
    } else if (r == 0) {
      if (!from_remote_zone && nameobj.data.id != info.id) {
        ldpp_dout(dpp, 1) << "ERROR: group name obj " << nameobj.obj
            << " already taken for group id " << nameobj.data.id << dendl;
        return -EEXIST;
      }
    } else if (r < 0) {
      return r;
    }
  }

  // encode/write the group info
  {
    bufferlist bl;
    encode(info, bl);

    const rgw_raw_obj obj = get_group_obj(zone, info.id);
    int r = rgw_put_system_obj(dpp, &sysobj, obj.pool, obj.oid, bl,
                               exclusive, &objv, mtime, y, &attrs);
    if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to write group obj " << obj
          << " with: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  if (remove_name) {
    // remove the old name object, ignoring errors
    auto& nameobj = *remove_name;
    int r = rgw_delete_system_obj(dpp, &sysobj, nameobj.obj.pool,
                                  nameobj.obj.oid, &nameobj.objv, y);
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove old name obj "
          << nameobj.obj.oid << ": " << cpp_strerror(r) << dendl;
    } // not fatal
    // unlink the old name from its account
    const auto& users = account::get_groups_obj(zone, old_info->account_id);
    r = groups::remove(dpp, y, rados, users, old_info->name);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink from account "
          << old_info->account_id << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  if (!same_name && !info.name.empty()) {
    // write the new name object
    NameObj nameobj;
    nameobj.obj = get_name_obj(zone, info.account_id, info.name);
    nameobj.data.id = info.id;
    nameobj.objv.generate_new_write_ver(dpp->get_cct());

    int r = write_name(dpp, y, sysobj, nameobj, !from_remote_zone);
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to write name obj "
          << nameobj.obj << " with: " << cpp_strerror(r) << dendl;
      if (from_remote_zone) {
        return r;
      }
    } // not fatal
    // link the new name to its account
    const auto& users = account::get_groups_obj(zone, info.account_id);
    r = groups::add(dpp, y, rados, users, info, false,
                    std::numeric_limits<uint32_t>::max());
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not link to account "
          << info.account_id << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  return 0;
}

int write(const DoutPrefixProvider* dpp,
          optional_yield y,
          RGWSI_SysObj& sysobj,
          librados::Rados& rados,
          const RGWZoneParams& zone,
          const RGWGroupInfo& info,
          const RGWGroupInfo* old_info,
          const std::map<std::string, ceph::buffer::list>& attrs,
          ceph::real_time mtime,
          bool exclusive,
          RGWObjVersionTracker& objv)
{
  return write_impl(dpp, y, sysobj, rados, zone, info, old_info,
                    attrs, mtime, exclusive, objv, /*from_remote_zone=*/false);
}

int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           RGWSI_SysObj& sysobj,
           librados::Rados& rados,
           const RGWZoneParams& zone,
           const RGWGroupInfo& info,
           RGWObjVersionTracker& objv)
{
  CephContext* cct = sysobj.ctx() ? sysobj.ctx() : (dpp ? dpp->get_cct() : nullptr);
  if (rgw::percolator::iam_groups::enabled(cct)) {
    rgw::percolator::iam_groups::ClientHandle ph;
    int pr = rgw::percolator::iam_groups::get_client(
        cct, &rados, zone.control_pool.name, zone.domain_root.name, ph);
    if (pr < 0) {
      return pr;
    }
    const std::string& pool = ph.pool;
    const std::string goid = rgw::percolator::iam_groups::group_info_oid(info.id);
    const std::string moid = rgw::percolator::iam_groups::group_members_oid(info.id);

    rados::percolator::TxnOptions opts;
    opts.use_async_commit = true;
    opts.allow_one_pc = true;

    bool fallback_legacy = false;
    for (int attempt = 0; attempt < 64; ++attempt) {
      std::unique_ptr<rados::percolator::Txn> txn;
      pr = ph.client->begin(txn, opts);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }

      bufferlist gbl;
      bool gfound = false;
      uint64_t gcts = 0;
      pr = txn->get(pool, goid, "info", gbl, gfound, &gcts);
      if (pr == -ESTALE) {
        std::this_thread::sleep_for(
            std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      if (!gfound) {
        if (gcts > 0) {
          return -ENOENT;
        }
        // Never written in Percolator: upgrade-safe fallback to legacy delete
        fallback_legacy = true;
        break;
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

      // Atomic empty-members check inside the same Percolator Txn (fixes #81348/#81349/#81351)
      std::map<std::string, bufferlist> members;
      pr = txn->scan(pool, moid, "u:", members, 2);
      if (pr == -ESTALE) {
        std::this_thread::sleep_for(
            std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      if (!members.empty()) {
        return -ENOTEMPTY;
      }

      if (objv.read_version.tag == "percolator" && objv.read_version.ver != gcts) {
        // Concurrent policy/metadata/membership change on goid.info: let caller reload & re-check
        return -ECANCELED;
      }

      const std::string cur_acct = cur_info.account_id.empty()
          ? info.account_id : cur_info.account_id;
      const std::string cur_name = cur_info.name.empty()
          ? info.name : cur_info.name;
      const std::string cur_noid = rgw::percolator::iam_groups::group_name_oid(cur_acct, cur_name);
      const std::string cur_aoid = rgw::percolator::iam_groups::acct_groups_oid(cur_acct);
      const std::string cur_lname = rgw::percolator::iam_groups::to_lower_copy(cur_name);

      pr = txn->del(pool, goid, "info", rados::percolator::AssertMode::EXISTS);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      if (!cur_name.empty()) {
        // Only remove cur_noid if it still points to info.id (protects against
        // out-of-order metadata-sync deletes after a name swap/recreate).
        bufferlist nbl;
        bool nfound = false;
        pr = txn->get(pool, cur_noid, "id", nbl, nfound);
        if (pr == -ESTALE) {
          std::this_thread::sleep_for(
              std::chrono::milliseconds(2 + (attempt % 5) * 2));
          continue;
        }
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
        if (nfound && nbl.to_str() == info.id) {
          pr = txn->del(pool, cur_noid, "id");
          if (pr < 0) {
            return rgw::percolator::iam_groups::map_backend_error(pr);
          }
        }
      }
      if (!cur_acct.empty()) {
        if (!cur_name.empty()) {
          bufferlist abl;
          bool afound = false;
          pr = txn->get(pool, cur_aoid, "item:" + cur_lname, abl, afound);
          if (pr == -ESTALE) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(2 + (attempt % 5) * 2));
            continue;
          }
          if (pr < 0) {
            return rgw::percolator::iam_groups::map_backend_error(pr);
          }
          if (afound && abl.to_str() == info.id) {
            pr = txn->del(pool, cur_aoid, "item:" + cur_lname);
            if (pr < 0) {
              return rgw::percolator::iam_groups::map_backend_error(pr);
            }
          }
        }
        bufferlist cbl;
        bool cfound = false;
        pr = txn->get(pool, cur_aoid, "meta:count", cbl, cfound);
        if (pr == -ESTALE) {
          std::this_thread::sleep_for(
              std::chrono::milliseconds(2 + (attempt % 5) * 2));
          continue;
        }
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
        if (cfound) {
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
          pr = txn->put(pool, cur_aoid, "meta:count", std::move(ncbl));
          if (pr < 0) {
            return rgw::percolator::iam_groups::map_backend_error(pr);
          }
        }
      }

      pr = txn->commit();
      if ((pr == -ECANCELED || pr == -EAGAIN || pr == -ESTALE) &&
          txn->stats().outcome != rados::percolator::TxnOutcome::UNKNOWN) {
        // Concurrent AddUserToGroup touched goid.info (membership_ver++), or
        // concurrent PutGroupPolicy touched goid.info, or concurrent group
        // creation/deletion touched meta:count: retry to observe latest state!
        std::this_thread::sleep_for(
            std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (pr == 0) {
        objv.read_version.tag = "percolator";
        objv.read_version.ver = txn->stats().commit_ts;
        objv.write_version = objv.read_version;
        return 0;
      }
      return rgw::percolator::iam_groups::map_backend_error(pr);
    }
    if (!fallback_legacy) {
      return -ECANCELED;
    }
  }

  const rgw_raw_obj obj = get_group_obj(zone, info.id);
  int r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, &objv, y);
  if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to remove account obj "
          << obj << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  {
    // remove the name object
    const rgw_raw_obj obj = get_name_obj(zone, info.account_id, info.name);
    r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, nullptr, y);
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove name obj "
        << obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  {
    // remove the users object
    const rgw_raw_obj obj = get_users_obj(zone, info.id);
    r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, nullptr, y);
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove users obj "
        << obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  {
    // unlink the name from its account
    const auto& users = account::get_groups_obj(zone, info.account_id);
    r = groups::remove(dpp, y, rados, users, info.name);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink from account "
          << info.account_id << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }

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

class MetadataLister : public RGWMetadataLister {
 public:
  using RGWMetadataLister::RGWMetadataLister;

  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // remove the oid prefix from keys
    constexpr auto trim = [] (const std::string& oid) {
      return oid.substr(info_oid_prefix.size());
    };
    std::transform(oids.begin(), oids.end(),
                   std::back_inserter(keys),
                   trim);
  }
};

class MetadataHandler : public RGWMetadataHandler {
  RGWSI_SysObj& sysobj;
  librados::Rados& rados;
  const RGWZoneParams& zone;
 public:
  MetadataHandler(RGWSI_SysObj& sysobj, librados::Rados& rados,
                  const RGWZoneParams& zone)
    : sysobj(sysobj), rados(rados), zone(zone) {}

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
          optional_yield y, const DoutPrefixProvider* dpp) override
  {
    const std::string& group_id = entry;
    CompleteInfo aci;
    RGWObjVersionTracker objv;
    ceph::real_time mtime;

    int r = read(dpp, y, sysobj, zone, group_id,
                 aci.info, aci.attrs, mtime, objv);
    if (r < 0) {
      return r;
    }

    *obj = new MetadataObject(aci, objv.read_version, mtime);
    return 0;
  }

  int put(std::string& entry, RGWMetadataObject* obj,
          RGWObjVersionTracker& objv, optional_yield y,
          const DoutPrefixProvider* dpp,
          RGWMDLogSyncType type, bool from_remote_zone) override
  {
    const std::string& group_id = entry;
    auto group_obj = static_cast<MetadataObject*>(obj);
    const auto& new_info = group_obj->get().info;

    // account id must match metadata key
    if (new_info.id != group_id) {
      return -EINVAL;
    }

    // read existing metadata
    RGWGroupInfo old_info;
    std::map<std::string, ceph::buffer::list> old_attrs;
    ceph::real_time old_mtime;
    int r = read(dpp, y, sysobj, zone, group_id,
                 old_info, old_attrs, old_mtime, objv);
    if (r < 0 && r != -ENOENT) {
      return r;
    }
    const RGWGroupInfo* pold_info = (r == -ENOENT ? nullptr : &old_info);

    // write/overwrite metadata
    constexpr bool exclusive = false;
    return write_impl(dpp, y, sysobj, rados, zone, new_info, pold_info,
                      group_obj->get().attrs, obj->get_mtime(),
                      exclusive, objv,
                      from_remote_zone || type == RGWMDLogSyncType::APPLY_ALWAYS);
  }

  int remove(std::string& entry, RGWObjVersionTracker& objv,
             optional_yield y, const DoutPrefixProvider* dpp) override
  {
    const std::string& group_id = entry;

    // read existing metadata
    RGWGroupInfo info;
    std::map<std::string, ceph::buffer::list> attrs;
    ceph::real_time mtime;
    int r = read(dpp, y, sysobj, zone, group_id,
                 info, attrs, mtime, objv);
    if (r < 0) {
      return r;
    }

    return group::remove(dpp, y, sysobj, rados, zone, info, objv);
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
    auto lister = std::make_unique<MetadataLister>(
        sysobj.get_pool(zone.group_pool));
    int r = lister->init(dpp, marker, std::string{info_oid_prefix});
    if (r < 0) {
      return r;
    }
    *phandle = lister.release();
    return 0;
  }

  int list_keys_next(const DoutPrefixProvider* dpp, void* handle, int max,
                     std::list<std::string>& keys, bool* truncated) override
  {
    auto lister = static_cast<MetadataLister*>(handle);
    return lister->get_next(dpp, max, keys, truncated);
  }

  void list_keys_complete(void* handle) override
  {
    delete static_cast<MetadataLister*>(handle);
  }

  std::string get_marker(void* handle) override
  {
    auto lister = static_cast<MetadataLister*>(handle);
    return lister->get_marker();
  }
};

auto create_metadata_handler(RGWSI_SysObj& sysobj, librados::Rados& rados,
                             const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>
{
  return std::make_unique<MetadataHandler>(sysobj, rados, zone);
}

} // namespace rgwrados::group
