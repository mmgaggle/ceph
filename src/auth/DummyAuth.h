// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <cstring>
#include <string_view>
#include <vector>

#include "AuthClient.h"
#include "AuthServer.h"
#include "common/ceph_context.h"

class DummyAuthClientServer : public AuthClient,
			      public AuthServer {
  CephContext *cct;
  std::vector<uint32_t> con_modes;

  // the same for everybody
  static CryptoKey make_session_key() {
    ceph::buffer::ptr secret(16);
    memset(secret.c_str(), 0x5a, secret.length());
    return CryptoKey(CEPH_CRYPTO_AES, utime_t(), secret);
  }

public:
  DummyAuthClientServer(CephContext *cct) : AuthServer(cct), cct(cct) {}

  /**
   * Offer and accept these connection modes, in order of preference,
   * instead of crc alone.
   *
   * Modes other than crc need keys.  To have some, this class then
   * claims the cephx method without speaking cephx: every connection
   * gets the same session key, and the server sends the connection
   * secret IN THE CLEAR.  That lets tests and benchmarks run the
   * messenger's side of those modes without a monitor.  It protects
   * nothing.
   */
  void set_con_modes(std::vector<uint32_t> modes) {
    con_modes = std::move(modes);
  }

  /// set_con_modes() by name: "secure" or "tls", or "crc" for the
  /// default behavior.  Returns false for anything else.
  bool set_con_mode(std::string_view name) {
    if (name == "crc") {
      con_modes.clear();
    } else if (name == "secure") {
      con_modes = { CEPH_CON_MODE_SECURE };
    } else if (name == "tls") {
      con_modes = { CEPH_CON_MODE_TLS };
    } else {
      return false;
    }
    return true;
  }

  // client
  int get_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t *method,
    std::vector<uint32_t> *preferred_modes,
    bufferlist *out) override {
    if (con_modes.empty()) {
      *method = CEPH_AUTH_NONE;
      *preferred_modes = { CEPH_CON_MODE_CRC };
    } else {
      *method = CEPH_AUTH_CEPHX;
      *preferred_modes = con_modes;
    }
    return 0;
  }

  int handle_auth_reply_more(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    const bufferlist& bl,
    bufferlist *reply) override {
    ceph_abort();
  }

  int handle_auth_done(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint64_t global_id,
    uint32_t con_mode,
    const bufferlist& bl,
    CryptoKey *session_key,
    std::string *connection_secret) {
    if (!con_modes.empty()) {
      *session_key = make_session_key();
      *connection_secret = bl.to_str();
    }
    return 0;
  }

  int handle_auth_bad_method(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes) override {
    ceph_abort();
  }

  // server
  int handle_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    bool more,
    uint32_t auth_method,
    const bufferlist& bl,
    bufferlist *reply) override {
    if (!con_modes.empty()) {
      auth_meta->session_key = make_session_key();
      auth_meta->connection_secret.resize(
	auth_meta->get_connection_secret_length());
      if (!auth_meta->connection_secret.empty()) {
	cct->random()->get_bytes(auth_meta->connection_secret.data(),
				 auth_meta->connection_secret.size());
      }
      reply->append(auth_meta->connection_secret);
    }
    return 1;
  }

  void get_supported_con_modes(
    int peer_type,
    uint32_t auth_method,
    std::vector<uint32_t> *modes) override {
    if (con_modes.empty()) {
      AuthServer::get_supported_con_modes(peer_type, auth_method, modes);
    } else {
      *modes = con_modes;
    }
  }

  uint32_t pick_con_mode(
    int peer_type,
    uint32_t auth_method,
    const std::vector<uint32_t>& preferred_modes) override {
    if (con_modes.empty()) {
      return AuthServer::pick_con_mode(peer_type, auth_method,
				       preferred_modes);
    }
    for (auto mode : preferred_modes) {
      if (std::find(con_modes.begin(), con_modes.end(), mode) !=
	  con_modes.end()) {
	return mode;
      }
    }
    return CEPH_CON_MODE_UNKNOWN;
  }
};
