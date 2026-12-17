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

#ifndef CEPH_RGW_PERCOLATOR_CORE_H
#define CEPH_RGW_PERCOLATOR_CORE_H

#include <cstdint>
#include <errno.h>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

#include "cls/version/cls_version_types.h"
#include "common/ceph_context.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "rgw_common.h"

#ifdef WITH_RADOSGW_RADOS
#include "include/rados/librados.hpp"
#include "include/rados/librados_percolator.hpp"
#include "include/rados/librados_tso.hpp"
#endif

namespace ceph { class Formatter; }
class AdminSocketHook;

namespace rgw::percolator {

// Logical sentinels returned inside transactional closures so run_txn() never
// confuses logical not-found / objv mismatch with backend TSO/pool -ENOENT or
// -ESTALE retry errors.
inline constexpr int kErrLogicalNotFound = -100001;
inline constexpr int kErrVersionMismatch = -100002;
inline constexpr size_t kMaxPlainOidLen = 512;

// Translate backend/TSO/pool unavailability errnos (especially -ENOENT when the
// TSO domain is absent or the Percolator pool does not exist) into
// -ERR_SERVICE_UNAVAILABLE so S3/IAM callers get HTTP 503 rather than 404.
inline int map_backend_error(int r) {
  switch (r) {
    case -ENOENT:
    case -ETIMEDOUT:
    case -EAGAIN:
    case -ECANCELED:
    case -ESTALE:
    case -ECONNREFUSED:
    case -EHOSTUNREACH:
    case -ENETUNREACH:
    case -ENOTCONN:
      return -ERR_SERVICE_UNAVAILABLE;
    default:
      return r;
  }
}

// Deterministic OID builder that hashes keys >512 bytes or containing NUL so
// RADOS object name limits are never exceeded.
std::string safe_oid(std::string_view prefix, std::string_view key);

inline std::string to_lower_copy(std::string_view sv) {
  std::string out(sv);
  for (char& c : out) {
    if (c >= 'A' && c <= 'Z') {
      c = static_cast<char>(c - 'A' + 'a');
    }
  }
  return out;
}

inline bool verify_expected_version(const obj_version& expected,
                                    uint64_t commit_ts) {
  if (expected.empty()) {
    return true;
  }
  if (expected.tag == "percolator") {
    return expected.ver == commit_ts;
  }
  // Legacy non-percolator tag during rolling migration: accept.
  return true;
}

#ifdef WITH_RADOSGW_RADOS

enum class ReadState : uint8_t {
  FOUND = 0,   // live key present (commit_ts > 0)
  DELETED = 1, // tombstoned in Percolator (found == false && commit_ts > 0)
  ABSENT = 2,  // never written in Percolator (found == false && commit_ts == 0)
};

inline int txn_get_state(rados::percolator::Txn& txn,
                         const std::string& pool,
                         const std::string& oid,
                         const std::string& key,
                         ceph::bufferlist& out_val,
                         ReadState& out_state,
                         uint64_t* out_commit_ts = nullptr) {
  bool found = false;
  uint64_t cts = 0;
  int r = txn.get(pool, oid, key, out_val, found, &cts);
  if (r < 0) {
    return r;
  }
  if (out_commit_ts) {
    *out_commit_ts = cts;
  }
  if (found) {
    out_state = ReadState::FOUND;
  } else if (cts > 0) {
    out_state = ReadState::DELETED;
  } else {
    out_state = ReadState::ABSENT;
  }
  return 0;
}

inline int scan_all_prefix(rados::percolator::Txn& txn,
                           const std::string& pool,
                           const std::string& oid,
                           const std::string& prefix,
                           std::map<std::string, ceph::bufferlist>& out_items,
                           uint32_t page_size = 1000) {
  out_items.clear();
  std::string cursor;
  while (true) {
    std::map<std::string, ceph::bufferlist> page;
    bool more = false;
    int r = txn.scan(pool, oid, prefix, page, page_size, cursor, &more);
    if (r < 0) {
      return r;
    }
    if (page.empty()) {
      break;
    }
    cursor = page.rbegin()->first;
    for (auto& kv : page) {
      out_items.emplace(std::move(kv.first), std::move(kv.second));
    }
    if (!more) {
      break;
    }
  }
  return 0;
}

struct CoreConfig {
  std::string pool;
  std::string tso_domain = "default";
  rados::tso::Transport tso_transport = rados::tso::Transport::UDP;
  uint64_t lock_ttl_ms = 3000;
  uint64_t tso_failover_timeout_ms = 30000;

  bool tso_embed = true;
  std::string tso_bind_addr = "0.0.0.0:0";
  std::string tso_advertise_addr;
  bool tso_eligible = true;
  uint32_t tso_max_standbys = 3;
  uint32_t tso_udp_threads = 2;
  bool tso_admin_fallback = true;

  bool operator==(const CoreConfig& o) const {
    return pool == o.pool &&
           tso_domain == o.tso_domain &&
           tso_transport == o.tso_transport &&
           lock_ttl_ms == o.lock_ttl_ms &&
           tso_failover_timeout_ms == o.tso_failover_timeout_ms &&
           tso_embed == o.tso_embed &&
           tso_bind_addr == o.tso_bind_addr &&
           tso_advertise_addr == o.tso_advertise_addr &&
           tso_eligible == o.tso_eligible &&
           tso_max_standbys == o.tso_max_standbys &&
           tso_udp_threads == o.tso_udp_threads &&
           tso_admin_fallback == o.tso_admin_fallback;
  }
  bool operator!=(const CoreConfig& o) const { return !(*this == o); }
};

// Shared per-RGWRados Percolator + embedded TSO runtime.
//
// In radosgw (rgw_percolator_tso_embed=true), hosts an in-process
// rados::tso::Server participating in TSOMonitor leader election (with
// ephemeral port binding, routable IP auto-discovery, and standby-count
// capping) and wires it into rados::tso::Client::set_local_server() for
// zero-socket in-process timestamp allocation on the active leader.
//
// In radosgw-admin (rgw_percolator_tso_embed=false), connects to any live
// TSO leader (embedded in radosgw or standalone ceph-tso); if none is
// running and rgw_percolator_tso_admin_fallback=true, starts an ephemeral
// local TSO server and gracefully yields it on shutdown.
class Core {
 public:
  Core(CephContext* cct, librados::Rados* rados, CoreConfig cfg);
  ~Core();

  Core(const Core&) = delete;
  Core& operator=(const Core&) = delete;

  int start();
  void stop();

  const std::string& pool() const { return cfg_.pool; }
  const CoreConfig& config() const { return cfg_; }
  rados::percolator::Client& client() const { return *perc_client_; }
  rados::tso::Client& tso_client() const { return *tso_client_; }
  rados::tso::Server* tso_server() const { return tso_server_.get(); }
  bool has_embedded_tso() const { return tso_server_ != nullptr; }
  bool used_admin_fallback() const { return admin_fallback_started_; }

  // Execute a transactional read-write closure with automatic SI conflict and
  // -ESTALE retries (never retrying TxnOutcome::UNKNOWN). Maps backend errors
  // to -ERR_SERVICE_UNAVAILABLE while preserving logical errors.
  template <typename Fn>
  int run_txn(Fn&& fn,
              int max_retries = 20,
              rados::percolator::TxnOptions opts = {},
              rados::percolator::TxnStats* out_stats = nullptr,
              bool allow_assert_enoent = false) {
    if (!perc_client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    int logical_err = 0;
    int r = perc_client_->run(
        [&](rados::percolator::Txn& txn) -> int {
          logical_err = 0;
          int tr = fn(txn);
          if (tr == kErrLogicalNotFound) {
            logical_err = -ENOENT;
            return kErrLogicalNotFound;
          }
          if (tr == kErrVersionMismatch) {
            logical_err = -ECANCELED;
            return kErrVersionMismatch;
          }
          if (tr < 0 && tr != -ECANCELED && tr != -EAGAIN && tr != -ESTALE) {
            logical_err = tr;
          }
          return tr;
        },
        max_retries,
        opts,
        out_stats);
    if (r == 0) {
      return 0;
    }
    if (logical_err != 0) {
      return logical_err;
    }
    if (allow_assert_enoent && r == -ENOENT) {
      return -ENOENT;
    }
    if (r == -EEXIST || r == -ENOSPC || r == -ENOTEMPTY || r == -EINVAL ||
        r == -EACCES || r == -ERR_LIMIT_EXCEEDED || r == -ERR_DELETE_CONFLICT ||
        r == -ERR_PRECONDITION_FAILED || r == -ERR_NO_SUCH_UPLOAD) {
      return r;
    }
    return map_backend_error(r);
  }

  // Execute a linearizable read-only snapshot closure (using alloc_read_ts())
  // with automatic -ESTALE retry.
  template <typename Fn>
  int run_read_txn(Fn&& fn, uint64_t explicit_read_ts = 0) {
    if (!perc_client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    for (int attempt = 0; attempt < 3; ++attempt) {
      std::unique_ptr<rados::percolator::Txn> txn;
      int r = perc_client_->begin_read_only(txn, explicit_read_ts);
      if (r < 0) {
        return map_backend_error(r);
      }
      r = fn(*txn);
      if (r == -ESTALE && explicit_read_ts == 0) {
        continue;
      }
      if (r == kErrLogicalNotFound) {
        return -ENOENT;
      }
      if (r == kErrVersionMismatch) {
        return -ECANCELED;
      }
      return (r < 0) ? map_backend_error(r) : 0;
    }
    return -ERR_SERVICE_UNAVAILABLE;
  }

  // Round-trip health check: writes a 1PC heartbeat key and reads it back at a
  // fresh snapshot, verifying embedded/remote TSO + cls_percolator end-to-end.
  int ping(uint64_t& out_start_ts, uint64_t& out_commit_ts);

  // Format JSON/XML status of embedded TSO + TSO client + Percolator config.
  void dump_status(ceph::Formatter* f) const;

 private:
  void register_asok_hooks();
  void unregister_asok_hooks();
  bool should_skip_embed_due_to_standby_cap() const;
  std::string resolve_bind_addr() const;
  std::string build_member_id(bool is_fallback) const;

  CephContext* cct_;
  librados::Rados* rados_;
  CoreConfig cfg_;

  std::unique_ptr<rados::tso::Server> tso_server_;
  std::unique_ptr<rados::tso::Client> tso_client_;
  std::unique_ptr<rados::percolator::Client> perc_client_;
  std::unique_ptr<AdminSocketHook> asok_hook_;

  bool started_ = false;
  bool admin_fallback_started_ = false;
  bool skipped_due_to_standby_cap_ = false;
  std::string start_error_;
};

#endif // WITH_RADOSGW_RADOS

} // namespace rgw::percolator

#endif // CEPH_RGW_PERCOLATOR_CORE_H
