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

#include "rgw_percolator_core.h"

#include <unistd.h>

#include <cstring>
#include <sstream>

#include "common/Formatter.h"
#include "common/admin_socket.h"
#include "common/ceph_crypto.h"
#include "common/ceph_json.h"
#include "common/debug.h"
#include "rgw_hex.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::percolator {

namespace {

std::string sha256_hex_str(std::string_view input) {
  unsigned char digest[CEPH_CRYPTO_SHA256_DIGESTSIZE];
  ceph::crypto::SHA256 hash;
  hash.Update(reinterpret_cast<const unsigned char*>(input.data()), input.size());
  hash.Final(digest);
  std::string out;
  out.reserve(CEPH_CRYPTO_SHA256_DIGESTSIZE * 2);
  buf_to_hex(digest, std::back_inserter(out));
  return out;
}

bool is_wildcard_ephemeral_bind(std::string_view addr) {
  return addr == "0.0.0.0:0" || addr == "*:0" || addr == "[::]:0";
}

// Extract the IP address from librados::Rados::get_addrs() output such as
// "[v2:10.0.0.5:0/12345,v1:10.0.0.5:0/12345]" or "v2:[::1]:0/12345".
std::string extract_ip_from_rados_addrs(const std::string& addrs) {
  size_t pos = addrs.find("v2:");
  if (pos == std::string::npos) {
    pos = addrs.find("v1:");
  }
  if (pos == std::string::npos) {
    return {};
  }
  pos += 3;
  if (pos >= addrs.size()) {
    return {};
  }
  if (addrs[pos] == '[') {
    size_t close = addrs.find(']', pos + 1);
    if (close != std::string::npos && close > pos + 1) {
      return addrs.substr(pos, close - pos + 1); // keep [ipv6]
    }
    return {};
  }
  size_t colon = addrs.find(':', pos);
  if (colon == std::string::npos || colon <= pos) {
    return {};
  }
  return addrs.substr(pos, colon - pos);
}

#ifdef WITH_RADOSGW_RADOS

class PercolatorAsokHook : public AdminSocketHook {
 public:
  explicit PercolatorAsokHook(Core* core) : core_(core) {}

  int call(std::string_view command,
           const cmdmap_t&,
           const ceph::buffer::list&,
           ceph::Formatter* f,
           std::ostream& errss,
           ceph::buffer::list&) override {
    if (command == "percolator status") {
      core_->dump_status(f);
      return 0;
    }
    if (command == "percolator ping") {
      uint64_t start_ts = 0;
      uint64_t commit_ts = 0;
      int r = core_->ping(start_ts, commit_ts);
      if (r < 0) {
        errss << "percolator ping failed: " << r;
        return r;
      }
      f->open_object_section("percolator_ping");
      f->dump_bool("ok", true);
      f->dump_string("pool", core_->pool());
      f->dump_string("tso_domain", core_->config().tso_domain);
      f->dump_unsigned("start_ts", start_ts);
      f->dump_unsigned("commit_ts", commit_ts);
      auto cst = core_->tso_client().stats();
      f->dump_unsigned("local_allocs", cst.local_allocs);
      f->dump_unsigned("remote_rpcs", cst.remote_rpcs);
      f->dump_unsigned("last_epoch", cst.last_epoch);
      f->dump_string("leader_addr", cst.leader_addr);
      f->close_section();
      return 0;
    }
    errss << "unknown command: " << command;
    return -ENOSYS;
  }

 private:
  Core* core_;
};

#endif // WITH_RADOSGW_RADOS

} // anonymous namespace

std::string safe_oid(std::string_view prefix, std::string_view key) {
  std::string plain;
  plain.reserve(prefix.size() + key.size());
  plain.append(prefix);
  plain.append(key);
  if (plain.size() <= kMaxPlainOidLen &&
      plain.find('\0') == std::string::npos) {
    return plain;
  }
  std::string hashed;
  hashed.reserve(prefix.size() + 2 + CEPH_CRYPTO_SHA256_DIGESTSIZE * 2);
  hashed.append(prefix);
  hashed.append("h:");
  hashed.append(sha256_hex_str(key));
  return hashed;
}

#ifdef WITH_RADOSGW_RADOS

Core::Core(CephContext* cct, librados::Rados* rados, CoreConfig cfg)
    : cct_(cct), rados_(rados), cfg_(std::move(cfg)) {}

Core::~Core() {
  stop();
}

std::string Core::build_member_id(bool is_fallback) const {
  char hbuf[128] = {};
  if (::gethostname(hbuf, sizeof(hbuf) - 1) != 0) {
    std::strncpy(hbuf, "rgw", sizeof(hbuf) - 1);
  }
  std::string entity = cct_ ? cct_->_conf->name.to_str() : "client.rgw";
  std::string suffix = is_fallback ? "-admin-" : "-";
  return entity + suffix + std::string(hbuf) + "-" + std::to_string(::getpid());
}

std::string Core::resolve_bind_addr() const {
  if (!cfg_.tso_advertise_addr.empty() ||
      !is_wildcard_ephemeral_bind(cfg_.tso_bind_addr)) {
    return cfg_.tso_bind_addr;
  }
  if (rados_) {
    std::string ip = extract_ip_from_rados_addrs(rados_->get_addrs());
    if (!ip.empty() && ip != "0.0.0.0" && ip != "[::]") {
      return ip + ":0";
    }
  }
  return "127.0.0.1:0";
}

bool Core::should_skip_embed_due_to_standby_cap() const {
  if (cfg_.tso_max_standbys == 0 || !rados_) {
    return false;
  }
  std::string cmd = "{\"prefix\": \"tso status\", \"domain\": \"" +
                    cfg_.tso_domain + "\", \"format\": \"json\"}";
  ceph::bufferlist inbl, outbl;
  std::string outs;
  int r = rados_->mon_command(std::move(cmd), std::move(inbl), &outbl, &outs);
  if (r < 0 || outbl.length() == 0) {
    return false;
  }
  JSONParser parser;
  if (!parser.parse(outbl.c_str(), static_cast<int>(outbl.length()))) {
    return false;
  }
  JSONObj* active_obj = parser.find_obj("active_id");
  if (!active_obj || active_obj->get_data().empty()) {
    return false;
  }
  JSONObj* standbys_obj = parser.find_obj("standbys");
  if (!standbys_obj || !standbys_obj->is_array()) {
    return false;
  }
  size_t standby_count = standbys_obj->get_array_elements().size();
  return standby_count >= cfg_.tso_max_standbys;
}

int Core::start() {
  if (started_) {
    return 0;
  }
  if (!rados_) {
    return -EINVAL;
  }

  // 1. Optional embedded rados::tso::Server
  if (cfg_.tso_embed) {
    if (should_skip_embed_due_to_standby_cap()) {
      skipped_due_to_standby_cap_ = true;
      if (cct_) {
        ldout(cct_, 5) << "rgw::percolator::Core: domain=" << cfg_.tso_domain
                       << " already has active leader + >="
                       << cfg_.tso_max_standbys
                       << " standbys; running as TSO client only" << dendl;
      }
    } else {
      rados::tso::ServerConfig scfg;
      scfg.domain = cfg_.tso_domain;
      scfg.member_id = build_member_id(false);
      scfg.bind_addr = resolve_bind_addr();
      scfg.advertise_addr = cfg_.tso_advertise_addr;
      scfg.eligible = cfg_.tso_eligible;
      scfg.udp_threads = cfg_.tso_udp_threads;
      auto srv = std::make_unique<rados::tso::Server>(rados_, scfg);
      int sr = srv->start();
      if (sr < 0) {
        start_error_ = srv->start_error();
        if (cct_) {
          ldout(cct_, 1) << "rgw::percolator::Core: embedded TSO start failed "
                         << "ret=" << sr << " (" << start_error_
                         << "); falling back to remote TSO client" << dendl;
        }
      } else {
        tso_server_ = std::move(srv);
        if (cct_) {
          ldout(cct_, 1) << "rgw::percolator::Core: embedded TSO started "
                         << "domain=" << tso_server_->domain()
                         << " member_id=" << tso_server_->member_id()
                         << " advertise_addr=" << tso_server_->advertise_addr()
                         << dendl;
        }
      }
    }
  } else if (cfg_.tso_admin_fallback) {
    // Cold-start fallback for radosgw-admin when no radosgw or standalone
    // ceph-tso daemon is active in the domain.
    rados::tso::DomainSnapshot snap;
    int qr = rados::tso::query_domain_status(rados_, cfg_.tso_domain, snap);
    const bool no_live_leader =
        (qr == -ENOENT) ||
        (qr == 0 && (!snap.valid || !snap.domain_present || snap.active_id.empty()));
    if (no_live_leader) {
      rados::tso::ServerConfig scfg;
      scfg.domain = cfg_.tso_domain;
      scfg.member_id = build_member_id(true);
      scfg.bind_addr = "127.0.0.1:0";
      scfg.eligible = true;
      scfg.udp_threads = 1;
      auto srv = std::make_unique<rados::tso::Server>(rados_, scfg);
      int sr = srv->start();
      if (sr == 0) {
        tso_server_ = std::move(srv);
        admin_fallback_started_ = true;
        if (cct_) {
          ldout(cct_, 5) << "rgw::percolator::Core: started ephemeral admin "
                         << "fallback TSO domain=" << tso_server_->domain()
                         << " member_id=" << tso_server_->member_id()
                         << " addr=" << tso_server_->advertise_addr() << dendl;
        }
      } else {
        start_error_ = srv->start_error();
        if (cct_) {
          ldout(cct_, 1) << "rgw::percolator::Core: admin fallback TSO start "
                         << "failed ret=" << sr << " (" << start_error_ << ")"
                         << dendl;
        }
      }
    }
  }

  // 2. Shared rados::tso::Client (wired to local_server for zero-socket fast path)
  rados::tso::ClientConfig tcfg;
  tcfg.domain = cfg_.tso_domain;
  tcfg.transport = cfg_.tso_transport;
  tcfg.failover_timeout_ms = cfg_.tso_failover_timeout_ms;
  tcfg.local_server = tso_server_.get();
  tso_client_ = std::make_unique<rados::tso::Client>(rados_, tcfg);

  // 3. Shared rados::percolator::Client using the shared TSO client
  rados::percolator::ClientConfig pcfg;
  pcfg.tso_domain = cfg_.tso_domain;
  pcfg.tso_transport = cfg_.tso_transport;
  pcfg.default_ttl_ms = cfg_.lock_ttl_ms;
  pcfg.tso_failover_timeout_ms = cfg_.tso_failover_timeout_ms;
  perc_client_ = std::make_unique<rados::percolator::Client>(
      rados_, tso_client_.get(), pcfg);

  register_asok_hooks();
  started_ = true;
  return 0;
}

void Core::stop() {
  if (!started_ && !perc_client_ && !tso_client_ && !tso_server_) {
    return;
  }
  unregister_asok_hooks();
  // Strict reverse teardown order before RGWRados::rados shuts down.
  perc_client_.reset();
  if (tso_client_) {
    tso_client_->set_local_server(nullptr);
    tso_client_.reset();
  }
  if (tso_server_) {
    tso_server_->stop();
    tso_server_.reset();
  }
  started_ = false;
  admin_fallback_started_ = false;
}

void Core::register_asok_hooks() {
  if (!cct_ || asok_hook_) {
    return;
  }
  AdminSocket* asok = cct_->get_admin_socket();
  if (!asok) {
    return;
  }
  asok_hook_ = std::make_unique<PercolatorAsokHook>(this);
  asok->register_command(
      "percolator status", asok_hook_.get(),
      "show RGW Percolator and embedded TSO status");
  asok->register_command(
      "percolator ping", asok_hook_.get(),
      "execute a 1PC Percolator + TSO round-trip health check");
}

void Core::unregister_asok_hooks() {
  if (!cct_ || !asok_hook_) {
    return;
  }
  AdminSocket* asok = cct_->get_admin_socket();
  if (asok) {
    asok->unregister_commands(asok_hook_.get());
  }
  asok_hook_.reset();
}

int Core::ping(uint64_t& out_start_ts, uint64_t& out_commit_ts) {
  out_start_ts = 0;
  out_commit_ts = 0;
  if (!perc_client_ || cfg_.pool.empty()) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  const std::string oid = "perc.core.ping";
  const std::string key = cct_ ? cct_->_conf->name.to_str() : "rgw";
  rados::percolator::TxnStats stats;
  int r = run_txn(
      [&](rados::percolator::Txn& txn) -> int {
        return txn.put_str(cfg_.pool, oid, key, std::to_string(txn.start_ts()));
      },
      10,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return r;
  }
  out_start_ts = stats.start_ts;
  out_commit_ts = stats.commit_ts;

  // Verify read-only snapshot path as well.
  return run_read_txn([&](rados::percolator::Txn& txn) -> int {
    ceph::bufferlist bl;
    ReadState st = ReadState::ABSENT;
    uint64_t cts = 0;
    int tr = txn_get_state(txn, cfg_.pool, oid, key, bl, st, &cts);
    if (tr < 0) {
      return tr;
    }
    return (st == ReadState::FOUND && cts >= out_commit_ts) ? 0 : -EIO;
  });
}

void Core::dump_status(ceph::Formatter* f) const {
  f->open_object_section("rgw_percolator");
  f->dump_string("pool", cfg_.pool);
  f->dump_string("tso_domain", cfg_.tso_domain);
  f->dump_string("tso_transport",
                 cfg_.tso_transport == rados::tso::Transport::TCP ? "tcp" : "udp");
  f->dump_bool("tso_embed_configured", cfg_.tso_embed);
  f->dump_bool("tso_embedded_running", tso_server_ != nullptr);
  f->dump_bool("tso_admin_fallback_active", admin_fallback_started_);
  f->dump_bool("tso_skipped_standby_cap", skipped_due_to_standby_cap_);
  if (!start_error_.empty()) {
    f->dump_string("tso_start_error", start_error_);
  }

  if (tso_server_) {
    auto sst = tso_server_->stats();
    f->open_object_section("embedded_tso");
    f->dump_string("member_id", tso_server_->member_id());
    f->dump_unsigned("instance_id", tso_server_->instance_id());
    f->dump_string("advertise_addr", sst.advertise_addr);
    f->dump_bool("is_active_leader", sst.is_active_leader);
    f->dump_unsigned("active_epoch", sst.active_epoch);
    f->dump_unsigned("known_epoch", sst.known_epoch);
    f->dump_string("known_active_addr", sst.known_active_addr);
    f->dump_unsigned("tso_served", sst.tso_served);
    f->dump_unsigned("read_ts_served", sst.read_ts_served);
    f->dump_unsigned("seq_served", sst.seq_served);
    f->dump_unsigned("udp_threads", sst.udp_threads);
    f->dump_bool("quarantine_done", sst.quarantine_done);
    f->dump_unsigned("lease_remaining_ms", sst.lease_remaining_ms);
    f->close_section();
  }

  if (tso_client_) {
    auto cst = tso_client_->stats();
    f->open_object_section("tso_client");
    f->dump_unsigned("local_allocs", cst.local_allocs);
    f->dump_unsigned("remote_rpcs", cst.remote_rpcs);
    f->dump_unsigned("remote_allocs", cst.remote_allocs);
    f->dump_unsigned("read_ts_allocs", cst.read_ts_allocs);
    f->dump_unsigned("redirects", cst.redirects);
    f->dump_unsigned("mon_refreshes", cst.mon_refreshes);
    f->dump_unsigned("last_epoch", cst.last_epoch);
    f->dump_string("leader_addr", cst.leader_addr);
    f->close_section();
  }

  f->close_section();
}

#endif // WITH_RADOSGW_RADOS

} // namespace rgw::percolator
