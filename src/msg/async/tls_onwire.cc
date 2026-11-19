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

#include "tls_onwire.h"

#include <atomic>
#include <cerrno>
#include <cstring>

#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/ssl.h>

#if defined(__linux__)
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#if __has_include(<linux/tls.h>)
#include <linux/tls.h>
#endif
#endif

#if defined(TLS_1_3_VERSION) && defined(TLS_CIPHER_AES_GCM_256)
#define CEPH_HAVE_KTLS 1
#ifndef SOL_TLS
#define SOL_TLS 282
#endif
#ifndef TCP_ULP
#define TCP_ULP 31
#endif
#ifndef TLS_RX_EXPECT_NO_PAD
#define TLS_RX_EXPECT_NO_PAD 4
#endif
#endif

namespace ceph::tls::onwire {

namespace {

// The only cipher suite: it is the one kTLS, PSP and the rest of the
// design standardize on, and pinning it keeps the PSK's hash fixed.
const unsigned char CIPHER_SUITE_ID[] = {0x13, 0x02};
const char CIPHER_SUITE_NAME[] = "TLS_AES_256_GCM_SHA384";

// The PSK is per connection and both sides already know which one it
// is, so the identity carries no information.
const unsigned char PSK_IDENTITY[] = "ceph-msgr2-psk-v1";
const std::size_t PSK_IDENTITY_LEN = sizeof(PSK_IDENTITY) - 1;

const char PSK_LABEL[] = "ceph msgr2 tls 1.3 external psk v1";

// RFC 8446 5.2: TLSCiphertext.length MUST NOT exceed 2^14 + 256
const int RECORD_MAX_PAYLOAD_LEN = (1 << 14) + 256;

std::string last_error()
{
  const unsigned long e = ERR_peek_last_error();
  ERR_clear_error();
  if (e == 0) {
    return "unknown error";
  }
  char buf[256];
  ERR_error_string_n(e, buf, sizeof(buf));
  return buf;
}

int md_type(const EVP_MD* md)
{
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
  return EVP_MD_get_type(md);
#else
  return EVP_MD_type(md);
#endif
}

int get_ex_index()
{
  static const int index =
    SSL_get_ex_new_index(0, nullptr, nullptr, nullptr, nullptr);
  return index;
}

Handshake* get_handshake(const SSL* ssl)
{
  return static_cast<Handshake*>(SSL_get_ex_data(ssl, get_ex_index()));
}

// HKDF-Expand (extract == false) or HKDF (extract == true)
bool hkdf(const EVP_MD* md, bool extract,
          const unsigned char* key, std::size_t key_len,
          const unsigned char* info, std::size_t info_len,
          unsigned char* out, std::size_t out_len)
{
  EVP_PKEY_CTX* pctx = EVP_PKEY_CTX_new_id(EVP_PKEY_HKDF, nullptr);
  if (!pctx) {
    return false;
  }
  std::size_t len = out_len;
  const bool ok =
    EVP_PKEY_derive_init(pctx) > 0 &&
    EVP_PKEY_CTX_hkdf_mode(
      pctx, extract ? EVP_PKEY_HKDEF_MODE_EXTRACT_AND_EXPAND
                    : EVP_PKEY_HKDEF_MODE_EXPAND_ONLY) > 0 &&
    EVP_PKEY_CTX_set_hkdf_md(pctx, md) > 0 &&
    EVP_PKEY_CTX_set1_hkdf_key(pctx, key, key_len) > 0 &&
    EVP_PKEY_CTX_add1_hkdf_info(pctx, info, info_len) > 0 &&
    EVP_PKEY_derive(pctx, out, &len) > 0 &&
    len == out_len;
  EVP_PKEY_CTX_free(pctx);
  return ok;
}

// RFC 8446 7.1, with an empty Context
bool hkdf_expand_label(const EVP_MD* md, std::string_view secret,
                       std::string_view label,
                       unsigned char* out, std::size_t out_len)
{
  static const std::string_view prefix = "tls13 ";
  unsigned char info[2 + 1 + 255 + 1];
  const std::size_t label_len = prefix.size() + label.size();
  if (label_len > 255 || out_len > 0xffff) {
    return false;
  }
  std::size_t n = 0;
  info[n++] = static_cast<unsigned char>(out_len >> 8);
  info[n++] = static_cast<unsigned char>(out_len & 0xff);
  info[n++] = static_cast<unsigned char>(label_len);
  memcpy(info + n, prefix.data(), prefix.size());
  n += prefix.size();
  memcpy(info + n, label.data(), label.size());
  n += label.size();
  info[n++] = 0;
  return hkdf(md, false,
              reinterpret_cast<const unsigned char*>(secret.data()),
              secret.size(), info, n, out, out_len);
}

SSL_SESSION* make_psk_session(SSL* ssl, const std::string& psk)
{
  const SSL_CIPHER* cipher = SSL_CIPHER_find(ssl, CIPHER_SUITE_ID);
  if (!cipher) {
    return nullptr;
  }
  SSL_SESSION* sess = SSL_SESSION_new();
  if (!sess) {
    return nullptr;
  }
  if (!SSL_SESSION_set1_master_key(
        sess, reinterpret_cast<const unsigned char*>(psk.data()),
        psk.size()) ||
      !SSL_SESSION_set_cipher(sess, cipher) ||
      !SSL_SESSION_set_protocol_version(sess, TLS1_3_VERSION)) {
    SSL_SESSION_free(sess);
    return nullptr;
  }
  return sess;
}

int psk_use_session_cb(SSL* ssl, const EVP_MD* md,
                       const unsigned char** id, size_t* idlen,
                       SSL_SESSION** sess)
{
  Handshake* hs = get_handshake(ssl);
  if (!hs) {
    return 0;
  }
  SSL_SESSION* s = make_psk_session(ssl, hs->get_psk());
  if (!s) {
    return 0;
  }
  // md is set after a HelloRetryRequest: the hash is already chosen and
  // the PSK must have been established for it
  const SSL_CIPHER* cipher = SSL_SESSION_get0_cipher(s);
  if (md && md_type(SSL_CIPHER_get_handshake_digest(cipher)) != md_type(md)) {
    SSL_SESSION_free(s);
    return 0;
  }
  *id = PSK_IDENTITY;
  *idlen = PSK_IDENTITY_LEN;
  *sess = s;
  return 1;
}

int psk_find_session_cb(SSL* ssl, const unsigned char* identity,
                        size_t identity_len, SSL_SESSION** sess)
{
  *sess = nullptr;
  Handshake* hs = get_handshake(ssl);
  if (!hs) {
    return 0;
  }
  if (identity_len != PSK_IDENTITY_LEN ||
      memcmp(identity, PSK_IDENTITY, PSK_IDENTITY_LEN) != 0) {
    // not ours.  The handshake then fails, as there is no certificate
    // to fall back to.
    return 1;
  }
  *sess = make_psk_session(ssl, hs->get_psk());
  return *sess ? 1 : 0;
}

int hex_digit(char c)
{
  if (c >= '0' && c <= '9') {
    return c - '0';
  }
  if (c >= 'a' && c <= 'f') {
    return c - 'a' + 10;
  }
  if (c >= 'A' && c <= 'F') {
    return c - 'A' + 10;
  }
  return -1;
}

// The TLS stack has no call that returns the application traffic
// secrets, but it reports them in NSS key log format:
//   <label> <client random, hex> <secret, hex>
void keylog_cb(const SSL* ssl, const char* line)
{
  Handshake* hs = get_handshake(ssl);
  if (!hs) {
    return;
  }
  const std::string_view l(line);
  bool client;
  if (l.starts_with("CLIENT_TRAFFIC_SECRET_0 ")) {
    client = true;
  } else if (l.starts_with("SERVER_TRAFFIC_SECRET_0 ")) {
    client = false;
  } else {
    return;
  }
  const std::string_view hex = l.substr(l.rfind(' ') + 1);
  unsigned char secret[EVP_MAX_MD_SIZE];
  const std::size_t len = hex.size() / 2;
  if (hex.size() % 2 != 0 || len == 0 || len > sizeof(secret)) {
    return;
  }
  for (std::size_t i = 0; i < len; i++) {
    const int hi = hex_digit(hex[2 * i]);
    const int lo = hex_digit(hex[2 * i + 1]);
    if (hi < 0 || lo < 0) {
      OPENSSL_cleanse(secret, sizeof(secret));
      return;
    }
    secret[i] = static_cast<unsigned char>(hi << 4 | lo);
  }
  hs->set_traffic_secret(client, secret, len);
  OPENSSL_cleanse(secret, sizeof(secret));
}

void cleanse(std::string& s)
{
  if (!s.empty()) {
    OPENSSL_cleanse(s.data(), s.size());
  }
  s.clear();
}

} // anonymous namespace

int get_record_payload_len(const unsigned char* hdr)
{
  // change_cipher_spec(20), alert(21), handshake(22) and
  // application_data(23), which is what encrypted handshake records
  // look like
  if (hdr[0] < 20 || hdr[0] > 23) {
    return -1;
  }
  // legacy_record_version: 0x0303, or 0x0301 for an initial ClientHello
  if (hdr[1] != 0x03 || hdr[2] < 0x01 || hdr[2] > 0x03) {
    return -1;
  }
  const int len = hdr[3] << 8 | hdr[4];
  if (len == 0 || len > RECORD_MAX_PAYLOAD_LEN) {
    return -1;
  }
  return len;
}

traffic_keys_t::~traffic_keys_t()
{
  OPENSSL_cleanse(key.data(), key.size());
  OPENSSL_cleanse(iv.data(), iv.size());
}

// RFC 8446 7.3
bool derive_traffic_keys(std::string_view secret, traffic_keys_t* keys)
{
  const EVP_MD* md = EVP_sha384();
  const bool ok = secret.size() == TRAFFIC_SECRET_LEN &&
                  hkdf_expand_label(md, secret, "key",
                                    keys->key.data(), keys->key.size()) &&
                  hkdf_expand_label(md, secret, "iv",
                                    keys->iv.data(), keys->iv.size());
  if (!ok) {
    ERR_clear_error();
  }
  return ok;
}

// RFC 8446 7.2
std::string next_traffic_secret(std::string_view secret)
{
  std::string next(TRAFFIC_SECRET_LEN, '\0');
  if (secret.size() != TRAFFIC_SECRET_LEN ||
      !hkdf_expand_label(EVP_sha384(), secret, "traffic upd",
                         reinterpret_cast<unsigned char*>(next.data()),
                         next.size())) {
    ERR_clear_error();
    return {};
  }
  return next;
}

// RFC 8446 4.6.3: handshake type key_update(24), a 24-bit length of 1,
// and KeyUpdateRequest
int parse_key_update(const char* buf, std::size_t len)
{
  static const unsigned char head[] = {24, 0, 0, 1};
  if (len != sizeof(head) + 1 || memcmp(buf, head, sizeof(head)) != 0) {
    return -EPROTO;
  }
  const unsigned char request = static_cast<unsigned char>(buf[sizeof(head)]);
  if (request > 1) {
    return -EPROTO;
  }
  return request;
}

std::string derive_psk(std::string_view connection_secret)
{
  if (connection_secret.empty()) {
    return {};
  }
  std::string psk(PSK_LEN, '\0');
  if (!hkdf(EVP_sha384(), true,
            reinterpret_cast<const unsigned char*>(connection_secret.data()),
            connection_secret.size(),
            reinterpret_cast<const unsigned char*>(PSK_LABEL),
            sizeof(PSK_LABEL) - 1,
            reinterpret_cast<unsigned char*>(psk.data()), psk.size())) {
    ERR_clear_error();
    return {};
  }
  return psk;
}

Context::Context(ssl_ctx_st* ctx, std::string groups)
  : ctx(ctx), groups(std::move(groups))
{
}

Context::~Context()
{
  SSL_CTX_free(ctx);
}

std::unique_ptr<Context> Context::create(std::string_view groups,
                                         std::string* err)
{
  SSL_CTX* ctx = SSL_CTX_new(TLS_method());
  if (!ctx) {
    *err = "SSL_CTX_new: " + last_error();
    return nullptr;
  }
  auto fail = [&](std::string what) {
    *err = std::move(what);
    SSL_CTX_free(ctx);
    return nullptr;
  };

  if (!SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION) ||
      !SSL_CTX_set_max_proto_version(ctx, TLS1_3_VERSION)) {
    return fail("cannot require TLS 1.3: " + last_error());
  }
  if (!SSL_CTX_set_ciphersuites(ctx, CIPHER_SUITE_NAME)) {
    return fail(std::string("cannot select ") + CIPHER_SUITE_NAME + ": " +
                last_error());
  }

  // keep the groups this build knows.  A whole list is rejected if a
  // single name in it is unknown, so try them one at a time.
  std::string accepted;
  std::size_t pos = 0;
  while (pos <= groups.size()) {
    const std::size_t end = groups.find_first_of(":, ", pos);
    const std::string name(groups.substr(
      pos, end == std::string_view::npos ? end : end - pos));
    pos = end == std::string_view::npos ? groups.size() + 1 : end + 1;
    if (name.empty()) {
      continue;
    }
    if (SSL_CTX_set1_groups_list(ctx, name.c_str()) == 1) {
      if (!accepted.empty()) {
        accepted += ':';
      }
      accepted += name;
    }
  }
  ERR_clear_error();
  if (accepted.empty()) {
    return fail("no usable key exchange group in '" + std::string(groups) +
                "'");
  }
  if (SSL_CTX_set1_groups_list(ctx, accepted.c_str()) != 1) {
    return fail("cannot set groups '" + accepted + "': " + last_error());
  }

  // Nothing follows the client's Finished: no session tickets, as each
  // connection brings its own PSK, and no dummy change_cipher_spec
  // records, as there are no middleboxes to appease.
  SSL_CTX_set_num_tickets(ctx, 0);
  SSL_CTX_clear_options(ctx, SSL_OP_ENABLE_MIDDLEBOX_COMPAT);
  // psk_dhe_ke only: a PSK-only handshake has no forward secrecy
  SSL_CTX_clear_options(ctx, SSL_OP_ALLOW_NO_DHE_KEX);
  SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_OFF);
  SSL_CTX_set_psk_use_session_callback(ctx, psk_use_session_cb);
  SSL_CTX_set_psk_find_session_callback(ctx, psk_find_session_cb);
  SSL_CTX_set_keylog_callback(ctx, keylog_cb);

  return std::unique_ptr<Context>(new Context(ctx, std::move(accepted)));
}

Handshake::Handshake(const Context& ctx, role_t role, std::string psk_)
  : role(role), psk(std::move(psk_))
{
  ssl = SSL_new(ctx.get());
  rbio = BIO_new(BIO_s_mem());
  wbio = BIO_new(BIO_s_mem());
  if (!ssl || !rbio || !wbio || psk.empty() ||
      SSL_set_ex_data(ssl, get_ex_index(), this) != 1) {
    BIO_free(rbio);
    BIO_free(wbio);
    rbio = wbio = nullptr;
    failed = true;
    set_error("cannot set up TLS handshake");
    return;
  }
  // an empty read buffer means "come back with more", not end of stream
  BIO_set_mem_eof_return(rbio, -1);
  SSL_set_bio(ssl, rbio, wbio);
  if (role == role_t::CLIENT) {
    // There are no certificates and no trust anchors.  A server that
    // answers with a certificate instead of proving that it knows the
    // PSK must fail verification.  (The server side needs no such
    // guard: with no certificate of its own, the PSK is the only way it
    // can complete a handshake at all.)
    SSL_set_verify(ssl, SSL_VERIFY_PEER, nullptr);
    SSL_set_connect_state(ssl);
  } else {
    SSL_set_accept_state(ssl);
  }
}

Handshake::~Handshake()
{
  SSL_free(ssl);  // frees the BIOs it was given
  cleanse(psk);
  cleanse(client_secret);
  cleanse(server_secret);
  cleanse(tx_secret);
  cleanse(rx_secret);
}

void Handshake::set_error(std::string_view what)
{
  error = std::string(what) + ": " + last_error();
}

void Handshake::set_traffic_secret(bool client, const unsigned char* secret,
                                   std::size_t len)
{
  std::string& s = client ? client_secret : server_secret;
  cleanse(s);
  s.assign(reinterpret_cast<const char*>(secret), len);
}

int Handshake::step(std::string_view in, std::string* out)
{
  if (failed || done) {
    return failed ? -EPROTO : 1;
  }
  if (!in.empty() &&
      BIO_write(rbio, in.data(), in.size()) != static_cast<int>(in.size())) {
    failed = true;
    set_error("cannot buffer TLS input");
    return -ENOMEM;
  }

  ERR_clear_error();
  int ret;
  const int r = SSL_do_handshake(ssl);
  if (r == 1) {
    ret = finish();
  } else {
    const int e = SSL_get_error(ssl, r);
    if (e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) {
      ret = 0;
    } else {
      set_error("TLS handshake failed");
      ret = -EPROTO;
    }
  }
  if (ret < 0) {
    failed = true;
  }

  // collect what the handshake wants sent, a fatal alert included
  const std::size_t pending = BIO_ctrl_pending(wbio);
  if (pending > 0) {
    const std::size_t off = out->size();
    out->resize(off + pending);
    if (BIO_read(wbio, out->data() + off, pending) !=
        static_cast<int>(pending)) {
      out->resize(off);
      failed = true;
      set_error("cannot collect TLS output");
      return -EIO;
    }
  }
  return ret;
}

int Handshake::finish()
{
  if (SSL_version(ssl) != TLS1_3_VERSION) {
    error = "TLS handshake did not negotiate TLS 1.3";
    return -EPROTO;
  }
  const SSL_CIPHER* cipher = SSL_get_current_cipher(ssl);
  if (!cipher ||
      SSL_CIPHER_get_protocol_id(cipher) !=
        (CIPHER_SUITE_ID[0] << 8 | CIPHER_SUITE_ID[1])) {
    error = std::string("TLS handshake did not negotiate ") +
            CIPHER_SUITE_NAME;
    return -EPROTO;
  }
  // A handshake that used the PSK is a resumption to the TLS stack.
  // Anything else means the peer authenticated some other way, which
  // this mode does not allow.
  if (!SSL_session_reused(ssl)) {
    error = "TLS peer did not authenticate with the pre-shared key";
    return -EACCES;
  }
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
  // reports no group unless this handshake did a key exchange
  const long group = SSL_get_negotiated_group(ssl);
  if (group == NID_undef) {
    error = "TLS handshake had no key exchange (psk_ke)";
    return -EPROTO;
  }
  const char* name = SSL_group_to_name(ssl, static_cast<int>(group));
  group_name = name ? name : "unknown";
#else
  group_name = "unknown";
#endif

  if (client_secret.empty() || server_secret.empty()) {
    error = "TLS stack did not report the application traffic secrets";
    return -EIO;
  }
  traffic_keys_t client_keys;
  traffic_keys_t server_keys;
  const bool ok = derive_traffic_keys(client_secret, &client_keys) &&
                  derive_traffic_keys(server_secret, &server_keys);
  cleanse(psk);
  if (!ok) {
    cleanse(client_secret);
    cleanse(server_secret);
    error = "cannot derive traffic keys";
    return -EIO;
  }
  if (role == role_t::CLIENT) {
    tx_keys = client_keys;
    rx_keys = server_keys;
    tx_secret = std::move(client_secret);
    rx_secret = std::move(server_secret);
  } else {
    tx_keys = server_keys;
    rx_keys = client_keys;
    tx_secret = std::move(server_secret);
    rx_secret = std::move(client_secret);
  }
  client_secret.clear();
  server_secret.clear();
  done = true;
  return 1;
}

#ifdef CEPH_HAVE_KTLS

bool ktls_available()
{
  // Once there, it stays: nobody unloads the module under live sockets.
  // An absent module may still get loaded, so keep asking.
  static std::atomic<bool> available{false};
  if (available) {
    return true;
  }
  // Ask the kernel to attach the protocol to a socket that is not
  // connected.  It looks the protocol up first (ENOENT if it is neither
  // built in nor loaded) and only then refuses the socket (ENOTCONN).
  // net.ipv4.tcp_available_ulp would tell the same, but it does not
  // exist inside a container's network namespace.
  int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    fd = ::socket(AF_INET6, SOCK_STREAM | SOCK_CLOEXEC, 0);
  }
  if (fd < 0) {
    return false;
  }
  const int r = ::setsockopt(fd, SOL_TCP, TCP_ULP, "tls", sizeof("tls"));
  const bool found = r == 0 || errno == ENOTCONN;
  ::close(fd);
  if (found) {
    available = true;
  }
  return found;
}

static int ktls_set(int fd, int direction, const traffic_keys_t& keys);

bool ktls_rekey_available()
{
  // 0: not known yet, 1: yes, 2: no.  A kernel does not change its mind.
  static std::atomic<int> known{0};
  if (known != 0) {
    return known == 1;
  }
  // The only way to find out is to try: set a key on one end of a
  // loopback connection, twice.  Kernels that cannot rekey refuse the
  // second with EBUSY.
  int answer = 0;
  int client = -1;
  int server = -1;
  const int listener = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t len = sizeof(addr);
  if (listener >= 0 &&
      ::bind(listener, reinterpret_cast<struct sockaddr*>(&addr),
             sizeof(addr)) == 0 &&
      ::listen(listener, 1) == 0 &&
      ::getsockname(listener, reinterpret_cast<struct sockaddr*>(&addr),
                    &len) == 0) {
    client = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (client >= 0 &&
        ::connect(client, reinterpret_cast<struct sockaddr*>(&addr),
                  sizeof(addr)) == 0) {
      server = ::accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
    }
  }
  if (server >= 0) {
    const traffic_keys_t keys;  // all zero; nothing is ever sent
    if (ktls_set(client, TLS_TX, keys) == 0) {
      answer = ktls_set(client, TLS_TX, keys) == 0 ? 1 : 2;
    }
  }
  for (int fd : {listener, client, server}) {
    if (fd >= 0) {
      ::close(fd);
    }
  }
  if (answer != 0) {
    known = answer;
  }
  return answer == 1;
}

static int ktls_set(int fd, int direction, const traffic_keys_t& keys)
{
  static_assert(sizeof(keys.key) == TLS_CIPHER_AES_GCM_256_KEY_SIZE);
  static_assert(sizeof(keys.iv) == TLS_CIPHER_AES_GCM_256_SALT_SIZE +
                                   TLS_CIPHER_AES_GCM_256_IV_SIZE);

  // the second direction finds the protocol attached already
  if (::setsockopt(fd, SOL_TCP, TCP_ULP, "tls", sizeof("tls")) < 0 &&
      errno != EEXIST) {
    return -errno;
  }

  struct tls12_crypto_info_aes_gcm_256 info;
  memset(&info, 0, sizeof(info));
  info.info.version = TLS_1_3_VERSION;
  info.info.cipher_type = TLS_CIPHER_AES_GCM_256;
  memcpy(info.key, keys.key.data(), TLS_CIPHER_AES_GCM_256_KEY_SIZE);
  // the 12-byte TLS 1.3 IV, split the way TLS 1.2 used it
  memcpy(info.salt, keys.iv.data(), TLS_CIPHER_AES_GCM_256_SALT_SIZE);
  memcpy(info.iv, keys.iv.data() + TLS_CIPHER_AES_GCM_256_SALT_SIZE,
         TLS_CIPHER_AES_GCM_256_IV_SIZE);
  // rec_seq stays zero: nothing was sent under these keys yet
  const int r =
    ::setsockopt(fd, SOL_TLS, direction, &info, sizeof(info)) < 0 ? -errno : 0;
  OPENSSL_cleanse(&info, sizeof(info));
  return r;
}

int ktls_set_tx(int fd, const traffic_keys_t& keys)
{
  return ktls_set(fd, TLS_TX, keys);
}

int ktls_set_rx(int fd, const traffic_keys_t& keys)
{
  const int r = ktls_set(fd, TLS_RX, keys);
  if (r == 0) {
    // The peer's records come from kTLS too, which never pads.  Saying
    // so lets the kernel decrypt straight into the reader's buffer.
    // Kernels before 6.0 do not know the option; it is only a hint.
    int one = 1;
    (void)::setsockopt(fd, SOL_TLS, TLS_RX_EXPECT_NO_PAD, &one, sizeof(one));
  }
  return r;
}

int ktls_send_key_update(int fd, bool request_update)
{
  unsigned char msg[] = {24, 0, 0, 1,
                         static_cast<unsigned char>(request_update ? 1 : 0)};
  struct iovec iov = {msg, sizeof(msg)};
  alignas(struct cmsghdr) char control[CMSG_SPACE(sizeof(unsigned char))];
  memset(control, 0, sizeof(control));
  struct msghdr mh;
  memset(&mh, 0, sizeof(mh));
  mh.msg_iov = &iov;
  mh.msg_iovlen = 1;
  mh.msg_control = control;
  mh.msg_controllen = sizeof(control);
  struct cmsghdr* cmsg = CMSG_FIRSTHDR(&mh);
  cmsg->cmsg_level = SOL_TLS;
  cmsg->cmsg_type = TLS_SET_RECORD_TYPE;
  cmsg->cmsg_len = CMSG_LEN(sizeof(unsigned char));
  *CMSG_DATA(cmsg) = RECORD_TYPE_HANDSHAKE;

  const ssize_t r = ::sendmsg(fd, &mh, MSG_NOSIGNAL);
  if (r < 0) {
    return -errno;
  }
  // a record goes out whole or not at all
  return r == static_cast<ssize_t>(sizeof(msg)) ? 0 : -EIO;
}

ssize_t ktls_recv_control(int fd, unsigned char* type, char* buf,
                          std::size_t len)
{
  struct iovec iov = {buf, len};
  alignas(struct cmsghdr) char control[CMSG_SPACE(sizeof(unsigned char))];
  struct msghdr mh;
  memset(&mh, 0, sizeof(mh));
  mh.msg_iov = &iov;
  mh.msg_iovlen = 1;
  mh.msg_control = control;
  mh.msg_controllen = sizeof(control);

  const ssize_t r = ::recvmsg(fd, &mh, 0);
  if (r < 0) {
    return -errno;
  }
  // the kernel reports the type of anything but application data
  *type = RECORD_TYPE_APPLICATION_DATA;
  for (struct cmsghdr* cmsg = CMSG_FIRSTHDR(&mh); cmsg;
       cmsg = CMSG_NXTHDR(&mh, cmsg)) {
    if (cmsg->cmsg_level == SOL_TLS && cmsg->cmsg_type == TLS_GET_RECORD_TYPE) {
      *type = *CMSG_DATA(cmsg);
    }
  }
  if (mh.msg_flags & MSG_TRUNC) {
    return -EMSGSIZE;
  }
  return r;
}

#else // CEPH_HAVE_KTLS

bool ktls_available()
{
  return false;
}

bool ktls_rekey_available()
{
  return false;
}

int ktls_send_key_update(int, bool)
{
  return -EOPNOTSUPP;
}

ssize_t ktls_recv_control(int, unsigned char*, char*, std::size_t)
{
  return -EOPNOTSUPP;
}

int ktls_set_tx(int, const traffic_keys_t&)
{
  return -EOPNOTSUPP;
}

int ktls_set_rx(int, const traffic_keys_t&)
{
  return -EOPNOTSUPP;
}

#endif // CEPH_HAVE_KTLS

} // namespace ceph::tls::onwire
