// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <set>
#include <vector>

#include <boost/algorithm/string.hpp>

#include "svc_user.h"
#include "svc_user_rados.h"
#include "svc_mdlog.h"
#include "svc_zone.h"
#include "svc_sys_obj.h"
#include "svc_sys_obj_cache.h"

#include "rgw_user.h"
#include "rgw_account.h"
#include "rgw_bucket.h"
#include "rgw_metadata_lister.h"
#include "driver/rados/rgw_tools.h"
#include "rgw_zone.h"
#include "rgw_rados.h"

#include "driver/rados/account.h"
#include "driver/rados/buckets.h"
#include "driver/rados/group.h"
#include "driver/rados/rgw_percolator_iam_groups.h"
#include "driver/rados/users.h"

#define dout_subsys ceph_subsys_rgw

#define RGW_BUCKETS_OBJ_SUFFIX ".buckets"
#define RGW_VECTOR_BUCKETS_OBJ_SUFFIX ".vectorbuckets"

using namespace std;

RGWSI_User_RADOS::RGWSI_User_RADOS(CephContext *cct): RGWSI_User(cct) {
}

RGWSI_User_RADOS::~RGWSI_User_RADOS() {
}

void RGWSI_User_RADOS::init(librados::Rados* rados_,
                            RGWSI_Zone *_zone_svc,
                            RGWSI_MDLog *mdlog_svc,
                            RGWSI_SysObj *_sysobj_svc,
                            RGWSI_SysObj_Cache *_cache_svc)
{
  svc.user = this;
  rados = rados_;
  svc.zone = _zone_svc;
  svc.mdlog = mdlog_svc;
  svc.sysobj = _sysobj_svc;
  svc.cache = _cache_svc;
}

int RGWSI_User_RADOS::do_start(optional_yield, const DoutPrefixProvider *dpp)
{
  uinfo_cache.reset(new RGWChainedCacheImpl<user_info_cache_entry>);
  uinfo_cache->init(svc.cache);
  return 0;
}

rgw_raw_obj RGWSI_User_RADOS::get_buckets_obj(const rgw_user& user) const
{
  string oid = user.to_str() + RGW_BUCKETS_OBJ_SUFFIX;
  return rgw_raw_obj(svc.zone->get_zone_params().user_uid_pool, oid);
}

rgw_raw_obj RGWSI_User_RADOS::get_vector_buckets_obj(const rgw_user& user) const
{
  string oid = user.to_str() + RGW_VECTOR_BUCKETS_OBJ_SUFFIX;
  return rgw_raw_obj(svc.zone->get_zone_params().user_uid_pool, oid);
}

class UserLister : public RGWMetadataLister {
 public:
  using RGWMetadataLister::RGWMetadataLister;

  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // filter out the user.buckets objects
    constexpr auto filter = [] (const std::string& oid) {
                              return oid.ends_with(RGW_BUCKETS_OBJ_SUFFIX);
                            };
    // 'oids' is mutable so we can move its elements instead of copying
    std::remove_copy_if(std::make_move_iterator(oids.begin()),
                        std::make_move_iterator(oids.end()),
                        std::back_inserter(keys), filter);
  }
};

int RGWSI_User_RADOS::create_lister(const DoutPrefixProvider* dpp,
                                    const std::string& marker,
                                    std::unique_ptr<RGWMetadataLister>& lister)
{
  const rgw_pool& pool = svc.zone->get_zone_params().user_uid_pool;
  auto p = std::make_unique<UserLister>(svc.sysobj->get_pool(pool));
  int r = p->init(dpp, marker, ""); // empty prefix
  if (r < 0) {
    return r;
  }
  lister = std::move(p);
  return 0;
}

int RGWSI_User_RADOS::read_user_info(const rgw_user& user,
                               RGWUserInfo *info,
                               RGWObjVersionTracker * const objv_tracker,
                               real_time * const pmtime,
                               rgw_cache_entry_info * const cache_info,
                               map<string, bufferlist> * const pattrs,
                               optional_yield y,
                               const DoutPrefixProvider *dpp)
{
  if(user.id == RGW_USER_ANON_ID) {
    ldpp_dout(dpp, 20) << "RGWSI_User_RADOS::read_user_info(): anonymous user" << dendl;
    return -ENOENT;
  }
  bufferlist bl;
  RGWUID user_id;

  const rgw_pool& pool = svc.zone->get_zone_params().user_uid_pool;
  const std::string key = get_meta_key(user);
  int ret = rgw_get_system_obj(svc.sysobj, pool, key, bl,
                               objv_tracker, pmtime, y, dpp,
                               pattrs, cache_info);
  if (ret < 0) {
    return ret;
  }

  auto iter = bl.cbegin();
  try {
    decode(user_id, iter);
    if (rgw_user{user_id.id} != user) {
      ldpp_dout(dpp, -1)  << "ERROR: rgw_get_user_info_by_uid(): user id mismatch: " << user_id.id << " != " << user << dendl;
      return -EIO;
    }
    if (!iter.end()) {
      decode(*info, iter);
    }
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode user info, caught buffer::error" << dendl;
    return -EIO;
  }

  return 0;
}

// simple struct and function to help decide whether we need to add/remove
// links to the account users index
struct users_entry {
  std::string_view account_id, path, name;
  constexpr operator bool() { return !account_id.empty(); }
  constexpr auto operator<=>(const users_entry&) const = default;
};

static users_entry account_users_link(const RGWUserInfo* info) {
  if (info && !info->account_id.empty()) {
    return {info->account_id, info->path, info->display_name};
  }
  return {};
}

static bool s3_key_active(const RGWUserInfo* info, const std::string& id) {
  if (!info) {
    return false;
  }
  auto i = info->access_keys.find(id);
  return i != info->access_keys.end() && i->second.active;
}

static bool swift_key_active(const RGWUserInfo* info, const std::string& id) {
  if (!info) {
    return false;
  }
  auto i = info->swift_keys.find(id);
  return i != info->swift_keys.end() && i->second.active;
}

namespace {

// Atomically add user (keyed by immutable user_id, NOT mutable display_name)
// into perc.group.members.<gid> and bump membership_ver on perc.group.info.<gid>
// so concurrent DeleteGroup has a strict WW-conflict (#81348/#81349/#81350/#81351).
int percolator_add_user_to_groups(CephContext* cct,
                                  librados::Rados& rados,
                                  const RGWZoneParams& zone,
                                  const RGWUserInfo& info,
                                  const std::vector<std::string>& group_ids,
                                  std::vector<std::string>& added_perc_groups,
                                  std::vector<std::string>& legacy_groups) {
  added_perc_groups.clear();
  legacy_groups.clear();
  if (group_ids.empty()) {
    return 0;
  }

  rgw::percolator::iam_groups::ClientHandle ph;
  int pr = rgw::percolator::iam_groups::get_client(
      cct, &rados, zone.control_pool.name, zone.domain_root.name, ph);
  if (pr < 0) {
    return pr;
  }
  const std::string& pool = ph.pool;
  const std::string mkey = "u:" + info.user_id.to_str();

  rados::percolator::TxnOptions opts;
  opts.use_async_commit = true;
  opts.allow_one_pc = true;

  for (int attempt = 0; attempt < 64; ++attempt) {
    added_perc_groups.clear();
    legacy_groups.clear();

    std::unique_ptr<rados::percolator::Txn> txn;
    pr = ph.client->begin(txn, opts);
    if (pr < 0) {
      return rgw::percolator::iam_groups::map_backend_error(pr);
    }

    bool stale_retry = false;
    for (const auto& group_id : group_ids) {
      const std::string goid = rgw::percolator::iam_groups::group_info_oid(group_id);
      bufferlist gbl;
      bool gfound = false;
      uint64_t gcts = 0;
      pr = txn->get(pool, goid, "info", gbl, gfound, &gcts);
      if (pr == -ESTALE) {
        stale_retry = true;
        break;
      }
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      if (!gfound) {
        if (gcts > 0) {
          // Group was deleted in Percolator
          return -ENOENT;
        }
        // Upgrade-safe fallback: legacy group never created in Percolator
        legacy_groups.push_back(group_id);
        continue;
      }

      rgw::percolator::iam_groups::PercolatorGroupRecord grec;
      try {
        auto git = gbl.cbegin();
        decode(grec, git);
      } catch (const buffer::error&) {
        return -EIO;
      }
      grec.membership_ver++;
      bufferlist new_gbl;
      encode(grec, new_gbl);
      pr = txn->put(pool, goid, "info", std::move(new_gbl),
                    rados::percolator::AssertMode::EXISTS);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      pr = txn->put_str(pool, rgw::percolator::iam_groups::group_members_oid(group_id),
                        mkey, info.user_id.id);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      added_perc_groups.push_back(group_id);
    }

    if (stale_retry) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }

    if (added_perc_groups.empty()) {
      return 0;
    }

    pr = txn->commit();
    if ((pr == -ECANCELED || pr == -EAGAIN || pr == -ESTALE) &&
        txn->stats().outcome != rados::percolator::TxnOutcome::UNKNOWN) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (pr == 0) {
      return 0;
    }
    return rgw::percolator::iam_groups::map_backend_error(pr);
  }
  return -ECANCELED;
}

// Atomically remove user (keyed by immutable user_id) from perc.group.members.<gid>
// and bump membership_ver on perc.group.info.<gid> if the group still exists.
int percolator_remove_user_from_groups(CephContext* cct,
                                       librados::Rados& rados,
                                       const RGWZoneParams& zone,
                                       const std::string& uid_str,
                                       const std::vector<std::string>& group_ids,
                                       std::vector<std::string>& legacy_groups) {
  legacy_groups.clear();
  if (group_ids.empty()) {
    return 0;
  }

  rgw::percolator::iam_groups::ClientHandle ph;
  int pr = rgw::percolator::iam_groups::get_client(
      cct, &rados, zone.control_pool.name, zone.domain_root.name, ph);
  if (pr < 0) {
    return pr;
  }
  const std::string& pool = ph.pool;
  const std::string mkey = "u:" + uid_str;

  rados::percolator::TxnOptions opts;
  opts.use_async_commit = true;
  opts.allow_one_pc = true;

  for (int attempt = 0; attempt < 64; ++attempt) {
    legacy_groups.clear();
    bool any_perc = false;

    std::unique_ptr<rados::percolator::Txn> txn;
    pr = ph.client->begin(txn, opts);
    if (pr < 0) {
      return rgw::percolator::iam_groups::map_backend_error(pr);
    }

    bool stale_retry = false;
    for (const auto& group_id : group_ids) {
      const std::string goid = rgw::percolator::iam_groups::group_info_oid(group_id);
      const std::string moid = rgw::percolator::iam_groups::group_members_oid(group_id);
      bufferlist gbl;
      bool gfound = false;
      uint64_t gcts = 0;
      pr = txn->get(pool, goid, "info", gbl, gfound, &gcts);
      if (pr == -ESTALE) {
        stale_retry = true;
        break;
      }
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      if (!gfound && gcts == 0) {
        // Legacy group never created in Percolator
        legacy_groups.push_back(group_id);
        continue;
      }

      any_perc = true;
      pr = txn->del(pool, moid, mkey);
      if (pr < 0) {
        return rgw::percolator::iam_groups::map_backend_error(pr);
      }
      if (gfound) {
        rgw::percolator::iam_groups::PercolatorGroupRecord grec;
        try {
          auto git = gbl.cbegin();
          decode(grec, git);
        } catch (const buffer::error&) {
          return -EIO;
        }
        grec.membership_ver++;
        bufferlist new_gbl;
        encode(grec, new_gbl);
        pr = txn->put(pool, goid, "info", std::move(new_gbl),
                      rados::percolator::AssertMode::EXISTS);
        if (pr < 0) {
          return rgw::percolator::iam_groups::map_backend_error(pr);
        }
      }
    }

    if (stale_retry) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }

    if (!any_perc) {
      return 0;
    }

    pr = txn->commit();
    if ((pr == -ECANCELED || pr == -EAGAIN || pr == -ESTALE) &&
        txn->stats().outcome != rados::percolator::TxnOutcome::UNKNOWN) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (pr == 0) {
      return 0;
    }
    return rgw::percolator::iam_groups::map_backend_error(pr);
  }
  return -ECANCELED;
}

} // anonymous namespace

class PutOperation
{
  RGWSI_User_RADOS::Svc& svc;
  librados::Rados& rados;
  RGWUID ui;
  const RGWUserInfo& info;
  RGWUserInfo *old_info;
  RGWObjVersionTracker *objv_tracker;
  const real_time& mtime;
  bool exclusive;
  map<string, bufferlist> *pattrs;
  RGWObjVersionTracker ot;
  string err_msg;
  optional_yield y;

  void set_err_msg(string msg) {
    if (!err_msg.empty()) {
      err_msg = std::move(msg);
    }
  }

public:  
  PutOperation(RGWSI_User_RADOS::Svc& svc,
               librados::Rados& rados,
               const RGWUserInfo& info,
               RGWUserInfo *old_info,
               RGWObjVersionTracker *objv_tracker,
               const real_time& mtime,
               bool exclusive,
               map<string, bufferlist> *pattrs,
               optional_yield y) :
      svc(svc), rados(rados), info(info), old_info(old_info),
      objv_tracker(objv_tracker), mtime(mtime),
      exclusive(exclusive), pattrs(pattrs), y(y) {
    ui.id = info.user_id.to_str();
  }

  int prepare(const DoutPrefixProvider *dpp) {
    if (objv_tracker) {
      ot = *objv_tracker;
    }

    if (ot.write_version.tag.empty()) {
      if (ot.read_version.tag.empty()) {
        ot.generate_new_write_ver(dpp->get_cct());
      } else {
        ot.write_version = ot.read_version;
        ot.write_version.ver++;
      }
    }

    for (const auto& [id, key] : info.swift_keys) {
      if (!key.active || swift_key_active(old_info, id))
        continue;
      /* check if swift mapping exists */
      RGWUserInfo inf;
      int r = svc.user->get_user_info_by_swift(id, &inf, nullptr, nullptr, nullptr, y, dpp);
      if (r >= 0 && inf.user_id != info.user_id &&
          (!old_info || inf.user_id != old_info->user_id)) {
        ldpp_dout(dpp, 0) << "WARNING: can't store user info, swift id (" << id
          << ") already mapped to another user (" << info.user_id << ")" << dendl;
        return -EEXIST;
      }
    }

    /* check if access keys already exist */
    for (const auto& [id, key] : info.access_keys) {
      if (!key.active) // new key not active
        continue;
      if (s3_key_active(old_info, id)) // old key already active
        continue;
      RGWUserInfo inf;
      int r = svc.user->get_user_info_by_access_key(id, &inf, nullptr, nullptr, nullptr, y, dpp);
      if (r >= 0 && inf.user_id != info.user_id &&
          (!old_info || inf.user_id != old_info->user_id)) {
        ldpp_dout(dpp, 0) << "WARNING: can't store user info, access key already mapped to another user" << dendl;
        return -EEXIST;
      }
    }

    if (account_users_link(&info) &&
        account_users_link(&info) != account_users_link(old_info)) {
      if (info.display_name.empty()) {
        ldpp_dout(dpp, 0) << "WARNING: can't store user info, display name "
            "can't be empty in an account" << dendl;
        return -EINVAL;
      }

      const RGWZoneParams& zone = svc.zone->get_zone_params();
      const auto& users = rgwrados::account::get_users_obj(zone, info.account_id);
      std::string existing_uid;
      int r = rgwrados::users::get(dpp, y, rados, users,
                                   info.display_name, existing_uid);
      if (r >= 0 && existing_uid != info.user_id.id) {
        ldpp_dout(dpp, 0) << "WARNING: can't store user info, display name "
            "already exists in account" << dendl;
        return -EEXIST;
      }
    }

    return 0;
  }

  int put(const DoutPrefixProvider *dpp) {
    bufferlist data_bl;
    encode(ui, data_bl);
    encode(info, data_bl);

    const rgw_pool& pool = svc.zone->get_zone_params().user_uid_pool;
    const std::string key = RGWSI_User::get_meta_key(info.user_id);
    int r = rgw_put_system_obj(dpp, svc.sysobj, pool, key, data_bl,
                               exclusive, &ot, mtime, y, pattrs);
    if (r < 0) {
      return r;
    }
    return svc.mdlog->complete_entry(dpp, y, "user", key, &ot);
  }

  int complete(const DoutPrefixProvider *dpp,
               const std::set<std::string>& perc_handled_add_groups = {},
               const std::set<std::string>& perc_handled_rm_groups = {}) {
    int ret;

    bufferlist link_bl;
    encode(ui, link_bl);

    if (!info.user_email.empty()) {
      // only if new index changed
      if (!old_info || !boost::iequals(info.user_email, old_info->user_email)) {
        // store as lower case for case-insensitive matching
        std::string oid = info.user_email;
        boost::to_lower(oid);
        ret = rgw_put_system_obj(dpp, svc.sysobj, svc.zone->get_zone_params().user_email_pool, oid,
                                 link_bl, exclusive, NULL, real_time(), y);
        if (ret < 0)
          return ret;
      }
    }

    const bool renamed = old_info && old_info->user_id != info.user_id;
    for (const auto& [id, key] : info.access_keys) {
      if (!key.active)
        continue;
      if (s3_key_active(old_info, id) && !renamed)
        continue;

      ret = rgw_put_system_obj(dpp, svc.sysobj, svc.zone->get_zone_params().user_keys_pool, id,
                               link_bl, exclusive, NULL, real_time(), y);
      if (ret < 0)
        return ret;
    }

    for (const auto& [id, key] : info.swift_keys) {
      if (!key.active)
        continue;
      if (swift_key_active(old_info, id) && !renamed)
        continue;

      ret = rgw_put_system_obj(dpp, svc.sysobj, svc.zone->get_zone_params().user_swift_pool, id,
                               link_bl, exclusive, NULL, real_time(), y);
      if (ret < 0)
        return ret;
    }

    if (old_info) {
      ret = remove_old_indexes(*old_info, info, y, dpp, perc_handled_rm_groups);
      if (ret < 0) {
        return ret;
      }
    }

    if (account_users_link(&info) &&
        account_users_link(&info) != account_users_link(old_info)) {
      // link the user to its account
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      const auto& users = rgwrados::account::get_users_obj(zone, info.account_id);
      ret = rgwrados::users::add(dpp, y, rados, users, info, false,
                                 std::numeric_limits<uint32_t>::max());
      if (ret < 0) {
        ldpp_dout(dpp, 20) << "WARNING: failed to link user "
            << info.user_id << " to account " << info.account_id
            << ": " << cpp_strerror(ret) << dendl;
        return ret;
      }
      ldpp_dout(dpp, 20) << "linked user " << info.user_id
          << " to account " << info.account_id << dendl;
    }

    for (const auto& group_id : info.group_ids) {
      if (perc_handled_add_groups.count(group_id)) {
        continue;
      }
      if (old_info && old_info->group_ids.count(group_id)) {
        continue;
      }
      // link the user to its group
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      const auto& users = rgwrados::group::get_users_obj(zone, group_id);
      ret = rgwrados::users::add(dpp, y, rados, users, info, false,
                                 std::numeric_limits<uint32_t>::max());
      if (ret < 0) {
        ldpp_dout(dpp, 20) << "WARNING: failed to link user "
            << info.user_id << " to group " << group_id
            << ": " << cpp_strerror(ret) << dendl;
        return ret;
      }
      ldpp_dout(dpp, 20) << "linked user " << info.user_id
          << " to group " << group_id << dendl;
    }

    return 0;
  }

  int remove_old_indexes(const RGWUserInfo& old_info, const RGWUserInfo& new_info, optional_yield y, const DoutPrefixProvider *dpp,
                         const std::set<std::string>& perc_handled_rm_groups = {}) {
    int ret;

    if (!old_info.user_id.empty() &&
        old_info.user_id != new_info.user_id) {
      if (old_info.user_id.tenant != new_info.user_id.tenant) {
        ldpp_dout(dpp, 0) << "ERROR: tenant mismatch: " << old_info.user_id.tenant << " != " << new_info.user_id.tenant << dendl;
        return -EINVAL;
      }
      ret = svc.user->remove_uid_index(old_info, nullptr, y, dpp);
      if (ret < 0 && ret != -ENOENT) {
        set_err_msg("ERROR: could not remove index for uid " + old_info.user_id.to_str());
        return ret;
      }
    }

    if (!old_info.user_email.empty() &&
        !boost::iequals(old_info.user_email, new_info.user_email)) {
      ret = svc.user->remove_email_index(dpp, old_info.user_email, y);
      if (ret < 0 && ret != -ENOENT) {
        set_err_msg("ERROR: could not remove index for email " + old_info.user_email);
        return ret;
      }
    }

    for (const auto& [id, key] : old_info.access_keys) {
      if (key.active && !s3_key_active(&new_info, id)) {
        ret = svc.user->remove_key_index(dpp, key, y);
        if (ret < 0 && ret != -ENOENT) {
          set_err_msg("ERROR: could not remove index for key " + id);
          return ret;
        }
      }
    }

    for (const auto& [id, key] : old_info.swift_keys) {
      if (key.active && !swift_key_active(&new_info, id)) {
        ret = svc.user->remove_swift_name_index(dpp, id, y);
        if (ret < 0 && ret != -ENOENT) {
          set_err_msg("ERROR: could not remove index for swift_name " + id);
          return ret;
        }
      }
    }

    if (account_users_link(&old_info) &&
        account_users_link(&old_info) != account_users_link(&info)) {
      // unlink the old name from its account
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      const auto& users = rgwrados::account::get_users_obj(zone, old_info.account_id);
      ret = rgwrados::users::remove(dpp, y, rados, users, old_info.display_name);
      if (ret < 0 && ret != -ENOENT) {
        set_err_msg("ERROR: could not unlink from account " + old_info.account_id);
        return ret;
      }
    }

    for (const auto& group_id : old_info.group_ids) {
      if (perc_handled_rm_groups.count(group_id)) {
        continue;
      }
      if (info.group_ids.count(group_id)) {
        continue;
      }
      // remove from the old group
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      const auto& users = rgwrados::group::get_users_obj(zone, group_id);
      ret = rgwrados::users::remove(dpp, y, rados, users, old_info.display_name);
      if (ret < 0 && ret != -ENOENT) {
        set_err_msg("ERROR: could not unlink from group " + group_id);
        return ret;
      }
    }

    return 0;
  }

  const string& get_err_msg() {
    return err_msg;
  }
};

int RGWSI_User_RADOS::store_user_info(const RGWUserInfo& info,
                                RGWUserInfo *old_info,
                                RGWObjVersionTracker *objv_tracker,
                                const real_time& mtime,
                                bool exclusive,
                                map<string, bufferlist> *attrs,
                                optional_yield y,
                                const DoutPrefixProvider *dpp)
{
  PutOperation op(svc, *rados, info, old_info, objv_tracker,
                  mtime, exclusive, attrs, y);

  int r = op.prepare(dpp);
  if (r < 0) {
    return r;
  }

  std::vector<std::string> perc_added_groups;
  std::set<std::string> perc_handled_add_groups;
  const bool uid_changed = old_info && old_info->user_id != info.user_id;
  if (rgw::percolator::iam_groups::enabled(cct)) {
    std::vector<std::string> to_add;
    for (const auto& group_id : info.group_ids) {
      if (old_info && old_info->group_ids.count(group_id) && !uid_changed) {
        continue;
      }
      to_add.push_back(group_id);
    }
    if (!to_add.empty()) {
      if (!rados) {
        return -ERR_SERVICE_UNAVAILABLE;
      }
      std::vector<std::string> legacy_add;
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      r = percolator_add_user_to_groups(cct, *rados, zone, info, to_add,
                                        perc_added_groups, legacy_add);
      if (r < 0) {
        return r;
      }
      for (const auto& gid : perc_added_groups) {
        perc_handled_add_groups.insert(gid);
      }
    }
  }

  r = op.put(dpp);
  if (r < 0) {
    if (!perc_added_groups.empty() && rados) {
      RGWUserInfo live_info;
      int rr = read_user_info(info.user_id, &live_info, nullptr, nullptr,
                              nullptr, nullptr, y, dpp);
      std::vector<std::string> to_undo;
      for (const auto& gid : perc_added_groups) {
        if (rr < 0 || !live_info.group_ids.count(gid)) {
          to_undo.push_back(gid);
        }
      }
      if (!to_undo.empty()) {
        std::vector<std::string> ignored_legacy;
        const RGWZoneParams& zone = svc.zone->get_zone_params();
        (void)percolator_remove_user_from_groups(cct, *rados, zone,
                                                 info.user_id.to_str(),
                                                 to_undo, ignored_legacy);
      }
    }
    return r;
  }

  std::set<std::string> perc_handled_rm_groups;
  if (rgw::percolator::iam_groups::enabled(cct) && old_info) {
    std::vector<std::string> to_rm;
    for (const auto& group_id : old_info->group_ids) {
      if (info.group_ids.count(group_id) && !uid_changed) {
        continue;
      }
      to_rm.push_back(group_id);
    }
    if (!to_rm.empty()) {
      if (!rados) {
        return -ERR_SERVICE_UNAVAILABLE;
      }
      std::vector<std::string> legacy_rm;
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      r = percolator_remove_user_from_groups(cct, *rados, zone,
                                             old_info->user_id.to_str(),
                                             to_rm, legacy_rm);
      if (r < 0) {
        return r;
      }
      std::set<std::string> legacy_set(legacy_rm.begin(), legacy_rm.end());
      for (const auto& gid : to_rm) {
        if (!legacy_set.count(gid)) {
          perc_handled_rm_groups.insert(gid);
        }
      }
    }
  }

  r = op.complete(dpp, perc_handled_add_groups, perc_handled_rm_groups);
  if (r < 0) {
    return r;
  }

  return 0;
}

int RGWSI_User_RADOS::remove_key_index(const DoutPrefixProvider *dpp, 
                                       const RGWAccessKey& access_key,
                                       optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().user_keys_pool, access_key.id);
  auto sysobj = svc.sysobj->get_obj(obj);
  return sysobj.wop().remove(dpp, y);
}

int RGWSI_User_RADOS::remove_email_index(const DoutPrefixProvider *dpp, 
                                         const string& email,
                                         optional_yield y)
{
  if (email.empty()) {
    return 0;
  }
  std::string oid = email;
  boost::to_lower(oid);
  rgw_raw_obj obj(svc.zone->get_zone_params().user_email_pool, oid);
  auto sysobj = svc.sysobj->get_obj(obj);
  return sysobj.wop().remove(dpp, y);
}

int RGWSI_User_RADOS::remove_swift_name_index(const DoutPrefixProvider *dpp,
                                              const string& swift_name,
                                              optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().user_swift_pool, swift_name);
  auto sysobj = svc.sysobj->get_obj(obj);
  return sysobj.wop().remove(dpp, y);
}

/**
 * delete a user's presence from the RGW system.
 * First remove their bucket ACLs, then delete them
 * from the user and user email pools. This leaves the pools
 * themselves alone, as well as any ACLs embedded in object xattrs.
 */
int RGWSI_User_RADOS::remove_user_info(const RGWUserInfo& info,
                                 RGWObjVersionTracker *objv_tracker,
                                 optional_yield y,
                                 const DoutPrefixProvider *dpp)
{
  int ret;

  for (const auto& [id, key] : info.access_keys) {
    if (!key.active) {
      continue;
    }
    ldpp_dout(dpp, 10) << "removing key index: " << id << dendl;
    ret = remove_key_index(dpp, key, y);
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove " << id << " (access key object), should be fixed (err=" << ret << ")" << dendl;
      return ret;
    }
  }

  for (const auto& [id, key] : info.swift_keys) {
    if (!key.active) {
      continue;
    }
    ldpp_dout(dpp, 10) << "removing swift subuser index: " << id << dendl;
    /* check if swift mapping exists */
    ret = remove_swift_name_index(dpp, id, y);
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove " << id << " (swift name object), should be fixed (err=" << ret << ")" << dendl;
      return ret;
    }
  }

  ldpp_dout(dpp, 10) << "removing email index: " << info.user_email << dendl;
  ret = remove_email_index(dpp, info.user_email, y);
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 0) << "ERROR: could not remove email index object for "
        << info.user_email << ", should be fixed (err=" << ret << ")" << dendl;
    return ret;
  }

  if (info.account_id.empty()) {
    rgw_raw_obj uid_bucks = get_buckets_obj(info.user_id);
    ldpp_dout(dpp, 10) << "removing user buckets index" << dendl;
    auto sysobj = svc.sysobj->get_obj(uid_bucks);
    ret = sysobj.wop().remove(dpp, y);
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove " << info.user_id << ":" << uid_bucks << ", should be fixed (err=" << ret << ")" << dendl;
      return ret;
    }

    rgw_raw_obj uid_vector_bucks = get_vector_buckets_obj(info.user_id);
    ldpp_dout(dpp, 10) << "removing user vector buckets index" << dendl;
    auto vector_sysobj = svc.sysobj->get_obj(uid_vector_bucks);
    ret = vector_sysobj.wop().remove(dpp, y);
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove " << info.user_id << ":" << uid_vector_bucks << ", should be fixed (err=" << ret << ")" << dendl;
      return ret;
    }
  } else if (info.type != TYPE_ROOT) {
    // unlink the name from its account
    const RGWZoneParams& zone = svc.zone->get_zone_params();
    const auto& users = rgwrados::account::get_users_obj(zone, info.account_id);
    ret = rgwrados::users::remove(dpp, y, *rados, users, info.display_name);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink from account "
          << info.account_id << ": " << cpp_strerror(ret) << dendl;
      return ret;
    }
  }

  if (rgw::percolator::iam_groups::enabled(cct) && !info.group_ids.empty()) {
    if (!rados) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    std::vector<std::string> to_rm(info.group_ids.begin(), info.group_ids.end());
    std::vector<std::string> legacy_rm;
    const RGWZoneParams& zone = svc.zone->get_zone_params();
    ret = percolator_remove_user_from_groups(cct, *rados, zone,
                                             info.user_id.to_str(),
                                             to_rm, legacy_rm);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink user " << info.user_id
          << " from percolator groups: " << cpp_strerror(ret) << dendl;
      return ret;
    }
    for (const auto& group_id : legacy_rm) {
      const auto& users = rgwrados::group::get_users_obj(zone, group_id);
      ret = rgwrados::users::remove(dpp, y, *rados, users, info.display_name);
      if (ret < 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: could not unlink from group "
            << group_id << ": " << cpp_strerror(ret) << dendl;
        return ret;
      }
    }
  } else {
    for (const auto& group_id : info.group_ids) {
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      const auto& users = rgwrados::group::get_users_obj(zone, group_id);
      ret = rgwrados::users::remove(dpp, y, *rados, users, info.display_name);
      if (ret < 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: could not unlink from group "
            << group_id << ": " << cpp_strerror(ret) << dendl;
        return ret;
      }
    }
  }

  ret = remove_uid_index(info, objv_tracker, y, dpp);
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }

  return 0;
}

int RGWSI_User_RADOS::remove_uid_index(const RGWUserInfo& user_info, RGWObjVersionTracker *objv_tracker,
                                       optional_yield y, const DoutPrefixProvider *dpp)
{
  ldpp_dout(dpp, 10) << "removing user index: " << user_info.user_id << dendl;

  const rgw_pool& pool = svc.zone->get_zone_params().user_uid_pool;
  const std::string key = get_meta_key(user_info.user_id);
  int ret = rgw_delete_system_obj(dpp, svc.sysobj, pool, key, objv_tracker, y);
  if (ret == -ENOENT || ret  == -ECANCELED) {
    return 0; // success but no mdlog entry
  }
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not remove " << user_info.user_id
        << ": " << cpp_strerror(ret) << dendl;
    return ret;
  }

  return svc.mdlog->complete_entry(dpp, y, "user", key, objv_tracker);
}

static int read_index(const DoutPrefixProvider* dpp, optional_yield y,
                      RGWSI_SysObj* svc_sysobj, const rgw_pool& pool,
                      const std::string& key, ceph::real_time* mtime,
                      RGWUID& uid)
{
  bufferlist bl;
  int r = rgw_get_system_obj(svc_sysobj, pool, key, bl,
                             nullptr, mtime, y, dpp);
  if (r < 0) {
    return r;
  }
  try {
    auto iter = bl.cbegin();
    decode(uid, iter);
  } catch (const buffer::error&) {
    return -EIO;
  }
  return 0;
}

int RGWSI_User_RADOS::get_user_info_from_index(const string& key,
                                               const rgw_pool& pool,
                                               RGWUserInfo *info,
                                               RGWObjVersionTracker* objv_tracker,
                                               std::map<std::string, bufferlist>* pattrs,
                                               real_time* pmtime, optional_yield y,
                                               const DoutPrefixProvider* dpp)
{
  string cache_key = pool.to_str() + "/" + key;

  if (auto e = uinfo_cache->find(cache_key)) {
    *info = e->info;
    if (objv_tracker)
      *objv_tracker = e->objv_tracker;
    if (pattrs)
      *pattrs = e->attrs;
    if (pmtime)
      *pmtime = e->mtime;
    return 0;
  }

  user_info_cache_entry e;
  RGWUID uid;

  int ret = read_index(dpp, y, svc.sysobj, pool, key, &e.mtime, uid);
  if (ret < 0) {
    return ret;
  }

  if (rgw::account::validate_id(uid.id)) {
    // this index is used for an account, not a user
    return -ENOENT;
  }

  rgw_cache_entry_info cache_info;
  ret = read_user_info(rgw_user{uid.id}, &e.info, &e.objv_tracker,
                       nullptr, &cache_info, &e.attrs, y, dpp);
  if (ret < 0) {
    return ret;
  }

  uinfo_cache->put(dpp, svc.cache, cache_key, &e, { &cache_info });

  *info = e.info;
  if (objv_tracker)
    *objv_tracker = e.objv_tracker;
  if (pmtime)
    *pmtime = e.mtime;
  ldpp_dout(dpp, 20) << "get_user_info_from_index found " << e.attrs.size() << " xattrs" << dendl;
  if (pattrs)
    *pattrs = std::move(e.attrs);

  return 0;
}

/**
 * Given an email, finds the user info associated with it.
 * returns: 0 on success, -ERR# on failure (including nonexistence)
 */
int RGWSI_User_RADOS::get_user_info_by_email(const string& email, RGWUserInfo *info,
                                       RGWObjVersionTracker *objv_tracker,
                                       std::map<std::string, bufferlist>* pattrs,
                                       real_time *pmtime, optional_yield y,
                                       const DoutPrefixProvider *dpp)
{
  std::string oid = email;
  boost::to_lower(oid);
  return get_user_info_from_index(oid, svc.zone->get_zone_params().user_email_pool,
                                  info, objv_tracker, pattrs, pmtime, y, dpp);
}

/**
 * Given an swift username, finds the user_info associated with it.
 * returns: 0 on success, -ERR# on failure (including nonexistence)
 */
int RGWSI_User_RADOS::get_user_info_by_swift(const string& swift_name,
                                       RGWUserInfo *info,        /* out */
                                       RGWObjVersionTracker * const objv_tracker,
                                       std::map<std::string, bufferlist>* pattrs,
                                       real_time * const pmtime, optional_yield y,
                                       const DoutPrefixProvider *dpp)
{
  return get_user_info_from_index(swift_name,
                                  svc.zone->get_zone_params().user_swift_pool,
                                  info, objv_tracker, pattrs, pmtime, y, dpp);
}

/**
 * Given an access key, finds the user info associated with it.
 * returns: 0 on success, -ERR# on failure (including nonexistence)
 */
int RGWSI_User_RADOS::get_user_info_by_access_key(const std::string& access_key,
                                            RGWUserInfo *info,
                                            RGWObjVersionTracker* objv_tracker,
                                            std::map<std::string, bufferlist>* pattrs,
                                            real_time *pmtime, optional_yield y,
                                            const DoutPrefixProvider *dpp)
{
  return get_user_info_from_index(access_key,
                                  svc.zone->get_zone_params().user_keys_pool,
                                  info, objv_tracker, pattrs, pmtime, y, dpp);
}

int RGWSI_User_RADOS::read_email_index(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       std::string_view email,
                                       RGWUID& uid)
{
  const rgw_pool& pool = svc.zone->get_zone_params().user_email_pool;
  std::string oid{email};
  boost::to_lower(oid);
  return read_index(dpp, y, svc.sysobj, pool, oid, nullptr, uid);
}
