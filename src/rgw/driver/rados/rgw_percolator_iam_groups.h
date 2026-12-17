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

#ifndef CEPH_RGW_PERCOLATOR_IAM_GROUPS_H
#define CEPH_RGW_PERCOLATOR_IAM_GROUPS_H

#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include "include/buffer.h"
#include "include/encoding.h"
#include "rgw_percolator_core.h"

namespace rgw::percolator::iam_groups {

struct AcctLimitState {
  std::mutex mu;
  // Per-account configured group limit passed from RGWCreateGroup_IAM -> group::write
  std::unordered_map<std::string, int32_t> acct_max_groups;
};

inline AcctLimitState& limit_state() {
  static AcctLimitState st;
  return st;
}

inline void set_acct_max_groups(const std::string& acct, int32_t limit) {
  auto& st = limit_state();
  std::lock_guard<std::mutex> lk(st.mu);
  st.acct_max_groups[acct] = limit;
}

inline int32_t get_acct_max_groups(const std::string& acct) {
  auto& st = limit_state();
  std::lock_guard<std::mutex> lk(st.mu);
  auto it = st.acct_max_groups.find(acct);
  return it == st.acct_max_groups.end() ? -1 : it->second;
}

// IAM Group + Attrs + membership version stored atomically under perc.group.info.<gid>
struct PercolatorGroupRecord {
  ceph::bufferlist info_bl; // encoded RGWGroupInfo
  std::map<std::string, ceph::bufferlist> attrs;
  uint64_t membership_ver = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(info_bl, bl);
    encode(attrs, bl);
    encode(membership_ver, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(info_bl, bl);
    decode(attrs, bl);
    decode(membership_ver, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorGroupRecord)

inline std::string group_info_oid(std::string_view gid) {
  return rgw::percolator::safe_oid("perc.group.info.", gid);
}

inline std::string group_name_oid(std::string_view acct, std::string_view name) {
  std::string key;
  key.reserve(acct.size() + 1 + name.size());
  key.append(acct);
  key.push_back('.');
  key.append(rgw::percolator::to_lower_copy(name));
  return rgw::percolator::safe_oid("perc.group.name.", key);
}

inline std::string group_members_oid(std::string_view gid) {
  return rgw::percolator::safe_oid("perc.group.members.", gid);
}

inline std::string acct_groups_oid(std::string_view acct) {
  return rgw::percolator::safe_oid("perc.acct.groups.", acct);
}

inline std::string group_index_oid() {
  return "perc.group.index";
}

} // namespace rgw::percolator::iam_groups

#endif // CEPH_RGW_PERCOLATOR_IAM_GROUPS_H
