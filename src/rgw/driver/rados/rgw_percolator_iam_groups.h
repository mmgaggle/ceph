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

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <errno.h>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>

#include "cls/version/cls_version_types.h"
#include "common/ceph_context.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "rados/librados_percolator.hpp"
#include "rados/librados_tso.hpp"
#include "rgw_common.h"

namespace rgw::percolator::iam_groups {

inline bool enabled(const CephContext* cct) {
  return cct && cct->_conf.get_val<bool>("rgw_percolator_iam_groups");
}

inline rados::percolator::ClientConfig make_client_config(const CephContext* cct) {
  rados::percolator::ClientConfig cfg;
  if (!cct) {
    return cfg;
  }
  cfg.tso_domain = cct->_conf.get_val<std::string>("rgw_percolator_tso_domain");
  if (cfg.tso_domain.empty()) {
    cfg.tso_domain = "default";
  }
  const std::string transport =
      cct->_conf.get_val<std::string>("rgw_percolator_tso_transport");
  cfg.tso_transport = (transport == "tcp")
      ? rados::tso::Transport::TCP
      : rados::tso::Transport::UDP;
  cfg.default_ttl_ms =
      cct->_conf.get_val<uint64_t>("rgw_percolator_lock_ttl_ms");
  cfg.tso_failover_timeout_ms =
      cct->_conf.get_val<uint64_t>("rgw_percolator_tso_failover_timeout_ms");
  return cfg;
}

inline bool config_matches(const rados::percolator::ClientConfig& a,
                           const rados::percolator::ClientConfig& b) {
  return a.tso_domain == b.tso_domain &&
         a.tso_transport == b.tso_transport &&
         a.default_ttl_ms == b.default_ttl_ms &&
         a.tso_failover_timeout_ms == b.tso_failover_timeout_ms;
}

inline std::string resolve_pool(const CephContext* cct,
                                std::string_view control_pool,
                                std::string_view domain_root = {}) {
  if (cct) {
    std::string configured =
        cct->_conf.get_val<std::string>("rgw_percolator_pool");
    if (!configured.empty()) {
      return configured;
    }
  }
  if (!control_pool.empty()) {
    return std::string(control_pool);
  }
  return std::string(domain_root);
}

// Translate backend/TSO/pool unavailability errnos (especially -ENOENT when the
// TSO domain is not registered in MON or the Percolator pool does not exist)
// into -ERR_SERVICE_UNAVAILABLE so callers fail closed (HTTP 503) and backend
// -ENOENT never collides with logical -ENOENT (Group not found).
inline int map_backend_error(int r) {
  switch (r) {
    case -ENOENT:
    case -ETIMEDOUT:
    case -ECONNREFUSED:
    case -EHOSTUNREACH:
    case -ENETUNREACH:
      return -ERR_SERVICE_UNAVAILABLE;
    default:
      return r;
  }
}

struct ClientHandle {
  std::shared_ptr<rados::percolator::Client> client;
  std::string pool;
  rados::percolator::ClientConfig config;
};

struct GlobalState {
  std::mutex mu;
  librados::Rados* rados = nullptr;
  std::shared_ptr<rados::percolator::Client> client;
  std::string pool;
  rados::percolator::ClientConfig config;
  // Per-account configured group limit passed from RGWCreateGroup_IAM -> group::write
  std::unordered_map<std::string, int32_t> acct_max_groups;
};

inline GlobalState& state() {
  static GlobalState st;
  return st;
}

inline int get_client(const CephContext* cct,
                      librados::Rados* rados,
                      std::string_view control_pool,
                      std::string_view domain_root,
                      ClientHandle& out) {
  out = ClientHandle{};
  if (!enabled(cct)) {
    return 0;
  }
  const std::string target_pool = resolve_pool(cct, control_pool, domain_root);
  if (target_pool.empty()) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  const rados::percolator::ClientConfig cfg = make_client_config(cct);

  std::shared_ptr<rados::percolator::Client> old_client;
  {
    auto& st = state();
    std::lock_guard<std::mutex> lk(st.mu);
    if (!rados) {
      if (st.client && st.pool == target_pool && config_matches(st.config, cfg)) {
        out.client = st.client;
        out.pool = st.pool;
        out.config = st.config;
        return 0;
      }
      return -ERR_SERVICE_UNAVAILABLE;
    }
    if (!st.client || st.rados != rados ||
        st.pool != target_pool || !config_matches(st.config, cfg)) {
      old_client = std::move(st.client);
      st.client = std::make_shared<rados::percolator::Client>(rados, cfg);
      st.rados = rados;
      st.pool = target_pool;
      st.config = cfg;
    }
    out.client = st.client;
    out.pool = st.pool;
    out.config = st.config;
  }
  old_client.reset();
  return 0;
}

// Called from RGWRados::finalize() and ~RGWRados() so no static
// rados::percolator::Client ever outlives RGWRados::rados.
inline void shutdown_client(librados::Rados* rados) {
  std::shared_ptr<rados::percolator::Client> to_destroy;
  {
    auto& st = state();
    std::lock_guard<std::mutex> lk(st.mu);
    if (!rados || st.rados == rados) {
      to_destroy = std::move(st.client);
      st.rados = nullptr;
      st.pool.clear();
      st.acct_max_groups.clear();
    }
  }
  to_destroy.reset();
}

// Scoped thread-local Snapshot Isolation timestamp (0 => allocate fresh TSO ts)
struct ScopedSnapshotTs {
  static uint64_t& current() {
    thread_local uint64_t ts = 0;
    return ts;
  }
  uint64_t prev = 0;
  explicit ScopedSnapshotTs(uint64_t ts) : prev(current()) { current() = ts; }
  ~ScopedSnapshotTs() { current() = prev; }
};

inline void set_acct_max_groups(const std::string& acct, int32_t limit) {
  auto& st = state();
  std::lock_guard<std::mutex> lk(st.mu);
  st.acct_max_groups[acct] = limit;
}

inline int32_t get_acct_max_groups(const std::string& acct) {
  auto& st = state();
  std::lock_guard<std::mutex> lk(st.mu);
  auto it = st.acct_max_groups.find(acct);
  return it == st.acct_max_groups.end() ? -1 : it->second;
}

inline std::string to_lower_copy(std::string_view sv) {
  std::string s(sv);
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return s;
}

// Verify that a freshly-read Percolator version satisfies an optional
// expected_version (e.g., from metadata-sync mdlog entry, #71143). Under
// Percolator, reads always execute against a fresh TSO MVCC snapshot on the
// PG primary (bypassing sysobj caches), so a matching tag with ver >= expected
// (or a freshly-committed Percolator version after migration) guarantees freshness.
inline bool verify_expected_version(const obj_version& read_ver,
                                    const obj_version* expected_version) {
  if (!expected_version || expected_version->empty()) {
    return true;
  }
  if (read_ver.tag == expected_version->tag) {
    return read_ver.ver >= expected_version->ver;
  }
  return read_ver.tag == "percolator" && read_ver.ver > 0;
}

inline bool verify_expected_version(const obj_version& read_ver,
                                    const std::optional<obj_version>& expected_version) {
  return verify_expected_version(read_ver,
                                 expected_version ? &(*expected_version) : nullptr);
}

template <typename TrackerT, typename OptVerT>
inline bool verify_expected_version(const TrackerT& objv,
                                    const OptVerT& expected_version) {
  if constexpr (std::is_pointer_v<TrackerT>) {
    if (!objv) {
      return true;
    }
    return verify_expected_version(*objv, expected_version);
  } else {
    if (!expected_version) {
      return true;
    }
    const obj_version* exp_ptr = nullptr;
    if constexpr (std::is_pointer_v<OptVerT>) {
      exp_ptr = expected_version;
    } else {
      exp_ptr = &(*expected_version);
    }
    if constexpr (std::is_same_v<std::decay_t<TrackerT>, obj_version>) {
      return verify_expected_version(objv, exp_ptr);
    } else {
      return verify_expected_version(objv.read_version, exp_ptr);
    }
  }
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
  return "perc.group.info." + std::string(gid);
}

inline std::string group_name_oid(std::string_view acct, std::string_view name) {
  return "perc.group.name." + std::string(acct) + "." + to_lower_copy(name);
}

inline std::string group_members_oid(std::string_view gid) {
  return "perc.group.members." + std::string(gid);
}

inline std::string acct_groups_oid(std::string_view acct) {
  return "perc.acct.groups." + std::string(acct);
}

} // namespace rgw::percolator::iam_groups

#endif // CEPH_RGW_PERCOLATOR_IAM_GROUPS_H
