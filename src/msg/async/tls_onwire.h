// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MSG_ASYNC_TLS_ONWIRE_H
#define CEPH_MSG_ASYNC_TLS_ONWIRE_H

#include <array>
#include <cstddef>
#include <memory>
#include <sys/types.h>
#include <string>
#include <string_view>

struct ssl_ctx_st;
struct ssl_st;
struct bio_st;

/*
 * TLS 1.3 for the msgr2 "tls" connection mode.
 *
 * The handshake runs in user space over memory BIOs, so the caller
 * decides exactly which bytes of the TCP stream belong to TLS.  Once it
 * completes, the caller takes the application traffic keys and hands
 * record protection to the kernel (kTLS).  No TLS record is ever
 * protected or parsed by this code after the handshake.
 *
 * This file has no dependency on the rest of Ceph, on purpose: the
 * handshake can then be tested without a messenger.
 */
namespace ceph::tls::onwire {

// TLSPlaintext/TLSCiphertext header: type(1) legacy_version(2) length(2)
inline constexpr std::size_t RECORD_HEADER_LEN = 5;

// Returns the number of payload bytes that follow a record header, or
// -1 if `hdr` (RECORD_HEADER_LEN bytes) cannot start a TLS record that
// belongs to a handshake.
int get_record_payload_len(const unsigned char* hdr);

// Keys for one direction of a TLS_AES_256_GCM_SHA384 connection.
struct traffic_keys_t {
  std::array<unsigned char, 32> key{};
  std::array<unsigned char, 12> iv{};

  traffic_keys_t() = default;
  traffic_keys_t(const traffic_keys_t&) = default;
  traffic_keys_t& operator=(const traffic_keys_t&) = default;
  ~traffic_keys_t();
};

// An application traffic secret of TLS_AES_256_GCM_SHA384.
inline constexpr std::size_t TRAFFIC_SECRET_LEN = 48;

// The keys that go with an application traffic secret.  Returns false
// on failure.
bool derive_traffic_keys(std::string_view secret, traffic_keys_t* keys);

// The next generation of an application traffic secret, for a key
// update (RFC 8446 7.2).  Returns an empty string on failure.
std::string next_traffic_secret(std::string_view secret);

// Length of the external PSK that derive_psk() produces.
inline constexpr std::size_t PSK_LEN = 48;

// Derive the TLS 1.3 external PSK for one connection from the secret
// that the msgr2 auth exchange established for it.  Returns an empty
// string on failure.
std::string derive_psk(std::string_view connection_secret);

// Shared, immutable TLS configuration.  One per messenger is enough;
// Handshake objects created from it may run on different threads.
class Context {
public:
  // `groups` is an OpenSSL group list in preference order, for example
  // "X25519MLKEM768:X25519".  Groups this OpenSSL build does not know
  // are skipped; it is an error if none is left.
  static std::unique_ptr<Context> create(std::string_view groups,
                                         std::string* err);
  ~Context();
  Context(const Context&) = delete;
  Context& operator=(const Context&) = delete;

  // the groups that were accepted, in preference order
  const std::string& get_groups() const {
    return groups;
  }
  ssl_ctx_st* get() const {
    return ctx;
  }

private:
  Context(ssl_ctx_st* ctx, std::string groups);

  ssl_ctx_st* ctx;
  std::string groups;
};

// One TLS 1.3 handshake, authenticated by an external PSK and always
// with an (EC)DHE or hybrid key exchange (psk_dhe_ke).
class Handshake {
public:
  enum class role_t { CLIENT, SERVER };

  Handshake(const Context& ctx, role_t role, std::string psk);
  ~Handshake();
  Handshake(const Handshake&) = delete;
  Handshake& operator=(const Handshake&) = delete;

  // Feed the bytes received from the peer (whole records, possibly
  // none) and run the handshake as far as it goes.  Bytes that must be
  // sent to the peer are appended to *out.
  //
  // Returns 1 when the handshake is complete, 0 when more input is
  // needed, and a negative errno on failure.  When this returns 1 on
  // the client, *out holds the client's Finished.
  int step(std::string_view in, std::string* out);

  bool is_done() const {
    return done;
  }
  // valid once is_done()
  const traffic_keys_t& get_tx_keys() const {
    return tx_keys;
  }
  const traffic_keys_t& get_rx_keys() const {
    return rx_keys;
  }
  // The application traffic secrets the keys above come from.  Whoever
  // takes them is responsible for key updates from then on.
  const std::string& get_tx_secret() const {
    return tx_secret;
  }
  const std::string& get_rx_secret() const {
    return rx_secret;
  }
  // name of the negotiated key exchange group, for example
  // "X25519MLKEM768"
  const std::string& get_group_name() const {
    return group_name;
  }
  // description of the last failure
  const std::string& get_error() const {
    return error;
  }

  // for tests
  ssl_st* get_ssl() const {
    return ssl;
  }

  // callbacks; not for callers
  void set_traffic_secret(bool client, const unsigned char* secret,
                          std::size_t len);
  const std::string& get_psk() const {
    return psk;
  }

private:
  int finish();
  void set_error(std::string_view what);

  const role_t role;
  std::string psk;
  ssl_st* ssl = nullptr;
  bio_st* rbio = nullptr;  // owned by ssl
  bio_st* wbio = nullptr;  // owned by ssl

  // application traffic secrets, as the TLS stack reported them
  std::string client_secret;
  std::string server_secret;

  bool done = false;
  bool failed = false;
  traffic_keys_t tx_keys;
  traffic_keys_t rx_keys;
  std::string tx_secret;
  std::string rx_secret;
  std::string group_name;
  std::string error;
};

// True if this kernel can protect a TCP socket with kTLS right now.
bool ktls_available();

// True if this kernel can also give a kTLS socket a new key later (a
// TLS 1.3 key update).  False if it cannot, and as long as there is no
// kTLS at all.
bool ktls_rekey_available();

// Hand one direction of a connected TCP socket to kTLS.  The record
// sequence number starts at zero, so no application data may have been
// sent (tx) or received (rx) under these keys.  Returns 0 or a negative
// errno.
//
// Calling either again with the next generation of keys is a key
// update for that direction.  It fails with EBUSY on kernels that
// cannot rekey a socket (before 6.14).
int ktls_set_tx(int fd, const traffic_keys_t& keys);
int ktls_set_rx(int fd, const traffic_keys_t& keys);

// TLS record types that matter once the kernel protects the records
inline constexpr unsigned char RECORD_TYPE_ALERT = 21;
inline constexpr unsigned char RECORD_TYPE_HANDSHAKE = 22;
inline constexpr unsigned char RECORD_TYPE_APPLICATION_DATA = 23;

// Send a KeyUpdate message (RFC 8446 4.6.3) on a kTLS socket.  It is the
// last record under the current transmit keys: follow it with
// ktls_set_tx() and the next generation.  The kernel closes any record
// it had open first.  Returns 0 or a negative errno; EAGAIN means the
// socket has no room right now and nothing was sent.
int ktls_send_key_update(int fd, bool request_update);

// On a kTLS socket, a plain read() fails with EIO when the next record
// is not application data.  This reads that record.  Returns its length,
// or a negative errno.
ssize_t ktls_recv_control(int fd, unsigned char* type, char* buf,
                          std::size_t len);

// Returns 1 if a handshake record is a KeyUpdate that asks for one in
// return, 0 if it is one that does not, and -EPROTO if it is anything
// else.
int parse_key_update(const char* buf, std::size_t len);

} // namespace ceph::tls::onwire

#endif // CEPH_MSG_ASYNC_TLS_ONWIRE_H
