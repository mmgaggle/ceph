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

#include "msg/async/tls_onwire.h"

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <thread>

#include <openssl/bio.h>
#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#ifdef __linux__
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

#include <gtest/gtest.h>

using namespace ceph::tls::onwire;
using role_t = Handshake::role_t;

namespace {

const std::string SECRET_A(64, 'a');
const std::string SECRET_B(64, 'b');

std::unique_ptr<Context> make_context(std::string_view groups = "X25519")
{
  std::string err;
  auto ctx = Context::create(groups, &err);
  EXPECT_TRUE(ctx) << err;
  return ctx;
}

// Feed a flight to `to` one record at a time, which is how the
// messenger reads it off the wire.
int feed_records(Handshake& to, std::string_view flight, std::string* out)
{
  int r = 0;
  while (!flight.empty()) {
    if (flight.size() < RECORD_HEADER_LEN) {
      return -EBADMSG;
    }
    const int len = get_record_payload_len(
      reinterpret_cast<const unsigned char*>(flight.data()));
    if (len < 0 || flight.size() < RECORD_HEADER_LEN + len) {
      return -EBADMSG;
    }
    r = to.step(flight.substr(0, RECORD_HEADER_LEN + len), out);
    if (r < 0) {
      return r;
    }
    flight.remove_prefix(RECORD_HEADER_LEN + len);
  }
  return r;
}

struct handshake_result_t {
  int r = 0;                 // 0 if both sides completed
  int flights = 0;           // flights exchanged
  bool trailing = false;     // the server had more to say after Finished
};

handshake_result_t run_handshake(Handshake& client, Handshake& server)
{
  handshake_result_t res;
  std::string to_server;
  std::string to_client;
  int cr = client.step({}, &to_server);
  int sr = 0;
  for (int i = 0; i < 10; i++) {
    if (cr < 0) {
      res.r = cr;
      return res;
    }
    if (to_server.empty()) {
      res.r = -ENODATA;
      return res;
    }
    res.flights++;
    sr = feed_records(server, to_server, &to_client);
    to_server.clear();
    if (sr < 0) {
      res.r = sr;
      return res;
    }
    if (cr == 1 && sr == 1) {
      res.trailing = !to_client.empty();
      return res;
    }
    if (to_client.empty()) {
      res.r = -ENODATA;
      return res;
    }
    res.flights++;
    cr = feed_records(client, to_client, &to_server);
    to_client.clear();
  }
  res.r = -ELOOP;
  return res;
}

// Open one TLS 1.3 record with nothing but the exported keys, the way
// a kTLS receiver does.
bool open_record(const traffic_keys_t& keys, uint64_t seq,
                 std::string_view record, std::string* plaintext,
                 unsigned char* type)
{
  const std::size_t tag_len = 16;
  if (record.size() < RECORD_HEADER_LEN + tag_len + 1) {
    return false;
  }
  // RFC 8446 5.3: the per-record nonce
  unsigned char nonce[12];
  memcpy(nonce, keys.iv.data(), sizeof(nonce));
  for (int i = 0; i < 8; i++) {
    nonce[sizeof(nonce) - 1 - i] ^= (seq >> (8 * i)) & 0xff;
  }
  auto hdr = reinterpret_cast<const unsigned char*>(record.data());
  const unsigned char* ct = hdr + RECORD_HEADER_LEN;
  const std::size_t ct_len = record.size() - RECORD_HEADER_LEN - tag_len;
  unsigned char tag[tag_len];
  memcpy(tag, ct + ct_len, tag_len);

  std::string pt(ct_len, '\0');
  int len = 0;
  int final_len = 0;
  EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
  const bool ok =
    EVP_DecryptInit_ex(ctx, EVP_aes_256_gcm(), nullptr, nullptr, nullptr) == 1 &&
    EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_IVLEN, sizeof(nonce), nullptr) == 1 &&
    EVP_DecryptInit_ex(ctx, nullptr, nullptr, keys.key.data(), nonce) == 1 &&
    EVP_DecryptUpdate(ctx, nullptr, &len, hdr, RECORD_HEADER_LEN) == 1 &&
    EVP_DecryptUpdate(ctx, reinterpret_cast<unsigned char*>(pt.data()), &len,
                      ct, ct_len) == 1 &&
    EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, tag_len, tag) == 1 &&
    EVP_DecryptFinal_ex(ctx, reinterpret_cast<unsigned char*>(pt.data()) + len,
                        &final_len) == 1;
  EVP_CIPHER_CTX_free(ctx);
  if (!ok) {
    return false;
  }
  // TLSInnerPlaintext: content, type, zero padding
  while (!pt.empty() && pt.back() == '\0') {
    pt.pop_back();
  }
  if (pt.empty()) {
    return false;
  }
  *type = pt.back();
  pt.pop_back();
  *plaintext = std::move(pt);
  return true;
}

} // anonymous namespace

TEST(TlsOnwire, RecordHeader)
{
  const unsigned char client_hello[] = {22, 3, 1, 0x01, 0x00};
  EXPECT_EQ(256, get_record_payload_len(client_hello));
  const unsigned char encrypted[] = {23, 3, 3, 0x40, 0x11};
  EXPECT_EQ(16401, get_record_payload_len(encrypted));
  const unsigned char alert[] = {21, 3, 3, 0x00, 0x02};
  EXPECT_EQ(2, get_record_payload_len(alert));

  const unsigned char too_long[] = {23, 3, 3, 0x41, 0x01};
  EXPECT_EQ(-1, get_record_payload_len(too_long));
  const unsigned char empty[] = {22, 3, 3, 0x00, 0x00};
  EXPECT_EQ(-1, get_record_payload_len(empty));
  const unsigned char bad_type[] = {24, 3, 3, 0x00, 0x10};
  EXPECT_EQ(-1, get_record_payload_len(bad_type));
  const unsigned char bad_version[] = {22, 2, 0, 0x00, 0x10};
  EXPECT_EQ(-1, get_record_payload_len(bad_version));
  // a msgr2 frame preamble does not pass for a record
  const unsigned char preamble[] = {1, 1, 0x20, 0x00, 0x00};
  EXPECT_EQ(-1, get_record_payload_len(preamble));
}

TEST(TlsOnwire, DerivePsk)
{
  const std::string a = derive_psk(SECRET_A);
  EXPECT_EQ(PSK_LEN, a.size());
  EXPECT_EQ(a, derive_psk(SECRET_A));
  EXPECT_NE(a, derive_psk(SECRET_B));
  EXPECT_NE(a.substr(0, 32), SECRET_A.substr(0, 32));
  EXPECT_TRUE(derive_psk({}).empty());
}

TEST(TlsOnwire, ContextGroups)
{
  std::string err;
  auto ctx = Context::create("NoSuchGroup:X25519, P-384", &err);
  ASSERT_TRUE(ctx) << err;
  EXPECT_EQ("X25519:P-384", ctx->get_groups());

  EXPECT_FALSE(Context::create("NoSuchGroup", &err));
  EXPECT_FALSE(err.empty());
  EXPECT_FALSE(Context::create("", &err));
}

TEST(TlsOnwire, Handshake)
{
  // the hybrid group where this OpenSSL has it
  auto ctx = make_context("X25519MLKEM768:X25519");
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));

  const auto res = run_handshake(client, server);
  ASSERT_EQ(0, res.r) << client.get_error() << " / " << server.get_error();
  EXPECT_TRUE(client.is_done());
  EXPECT_TRUE(server.is_done());
  // ClientHello, the server's flight, the client's Finished
  EXPECT_EQ(3, res.flights);
  // the messenger counts on the client's Finished being the last
  // handshake byte in either direction
  EXPECT_FALSE(res.trailing);

  EXPECT_EQ(client.get_tx_keys().key, server.get_rx_keys().key);
  EXPECT_EQ(client.get_tx_keys().iv, server.get_rx_keys().iv);
  EXPECT_EQ(client.get_rx_keys().key, server.get_tx_keys().key);
  EXPECT_EQ(client.get_rx_keys().iv, server.get_tx_keys().iv);
  EXPECT_NE(client.get_tx_keys().key, client.get_rx_keys().key);

  const std::string first = ctx->get_groups().substr(
    0, ctx->get_groups().find(':'));
  EXPECT_EQ(client.get_group_name(), server.get_group_name());
  EXPECT_FALSE(client.get_group_name().empty());
  std::cout << "groups " << ctx->get_groups() << ", negotiated "
            << client.get_group_name() << std::endl;
  if (first == "X25519MLKEM768") {
    EXPECT_EQ("X25519MLKEM768", client.get_group_name());
  }

  // a finished handshake stays finished
  std::string out;
  EXPECT_EQ(1, client.step({}, &out));
  EXPECT_TRUE(out.empty());
}

TEST(TlsOnwire, FreshKeysPerHandshake)
{
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake c1(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake s1(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  Handshake c2(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake s2(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  ASSERT_EQ(0, run_handshake(c1, s1).r);
  ASSERT_EQ(0, run_handshake(c2, s2).r);
  // same PSK, but the key exchange is fresh each time
  EXPECT_NE(c1.get_tx_keys().key, c2.get_tx_keys().key);
  EXPECT_NE(c1.get_rx_keys().key, c2.get_rx_keys().key);
}

TEST(TlsOnwire, WrongPsk)
{
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_B));

  const auto res = run_handshake(client, server);
  EXPECT_LT(res.r, 0);
  EXPECT_FALSE(client.is_done());
  EXPECT_FALSE(server.is_done());
  EXPECT_FALSE(server.get_error().empty());

  // and it stays failed
  std::string out;
  EXPECT_LT(server.step({}, &out), 0);
}

TEST(TlsOnwire, NoCommonGroup)
{
  auto cctx = make_context("X25519");
  auto sctx = make_context("P-384");
  ASSERT_TRUE(cctx && sctx);
  Handshake client(*cctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*sctx, role_t::SERVER, derive_psk(SECRET_A));
  // there is no PSK-only fallback
  EXPECT_LT(run_handshake(client, server).r, 0);
}

TEST(TlsOnwire, HelloRetryRequest)
{
  // the client offers a key share for its first group only, so the
  // server has to ask for the one it supports
  auto cctx = make_context("X25519:P-384");
  auto sctx = make_context("P-384");
  ASSERT_TRUE(cctx && sctx);
  Handshake client(*cctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*sctx, role_t::SERVER, derive_psk(SECRET_A));

  const auto res = run_handshake(client, server);
  ASSERT_EQ(0, res.r) << client.get_error() << " / " << server.get_error();
  EXPECT_EQ(5, res.flights);
  EXPECT_FALSE(res.trailing);
  EXPECT_EQ("secp384r1", client.get_group_name());
  EXPECT_EQ(client.get_tx_keys().key, server.get_rx_keys().key);
  EXPECT_EQ(client.get_rx_keys().key, server.get_tx_keys().key);
}

// A server that ignores the PSK and authenticates with a certificate
// of its own making has proven nothing.  The client must not take it.
TEST(TlsOnwire, CertificateServerRejected)
{
  EVP_PKEY* pkey = nullptr;
  EVP_PKEY_CTX* kctx = EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr);
  ASSERT_TRUE(kctx);
  ASSERT_EQ(1, EVP_PKEY_keygen_init(kctx));
  ASSERT_EQ(1, EVP_PKEY_CTX_set_ec_paramgen_curve_nid(
                 kctx, NID_X9_62_prime256v1));
  ASSERT_EQ(1, EVP_PKEY_keygen(kctx, &pkey));
  EVP_PKEY_CTX_free(kctx);

  X509* cert = X509_new();
  ASSERT_TRUE(cert);
  X509_set_version(cert, 2);
  ASN1_INTEGER_set(X509_get_serialNumber(cert), 1);
  X509_gmtime_adj(X509_getm_notBefore(cert), -60);
  X509_gmtime_adj(X509_getm_notAfter(cert), 3600);
  X509_set_pubkey(cert, pkey);
  X509_NAME* name = X509_get_subject_name(cert);
  X509_NAME_add_entry_by_txt(
    name, "CN", MBSTRING_ASC,
    reinterpret_cast<const unsigned char*>("impostor"), -1, -1, 0);
  X509_set_issuer_name(cert, name);
  ASSERT_GT(X509_sign(cert, pkey, EVP_sha256()), 0);

  SSL_CTX* sctx = SSL_CTX_new(TLS_method());
  ASSERT_TRUE(sctx);
  ASSERT_EQ(1, SSL_CTX_set_min_proto_version(sctx, TLS1_3_VERSION));
  ASSERT_EQ(1, SSL_CTX_use_certificate(sctx, cert));
  ASSERT_EQ(1, SSL_CTX_use_PrivateKey(sctx, pkey));
  SSL* server = SSL_new(sctx);
  ASSERT_TRUE(server);
  BIO* srbio = BIO_new(BIO_s_mem());
  BIO* swbio = BIO_new(BIO_s_mem());
  SSL_set_bio(server, srbio, swbio);
  SSL_set_accept_state(server);

  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  std::string to_server;
  ASSERT_EQ(0, client.step({}, &to_server));
  ASSERT_EQ(static_cast<int>(to_server.size()),
            BIO_write(srbio, to_server.data(), to_server.size()));
  // the server answers with its certificate flight and waits
  ASSERT_LE(SSL_do_handshake(server), 0);
  std::string to_client(BIO_ctrl_pending(swbio), '\0');
  ASSERT_GT(to_client.size(), 0u);
  ASSERT_EQ(static_cast<int>(to_client.size()),
            BIO_read(swbio, to_client.data(), to_client.size()));

  to_server.clear();
  EXPECT_LT(feed_records(client, to_client, &to_server), 0);
  EXPECT_FALSE(client.is_done());
  EXPECT_NE(std::string::npos, client.get_error().find("certificate"))
    << client.get_error();

  SSL_free(server);
  SSL_CTX_free(sctx);
  X509_free(cert);
  EVP_PKEY_free(pkey);
}

TEST(TlsOnwire, GarbageInput)
{
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  // a well-formed record header in front of something that is no
  // ClientHello
  std::string in("\x16\x03\x01\x00\x20", 5);
  in.append(32, '\x5a');
  std::string out;
  EXPECT_LT(server.step(in, &out), 0);
  EXPECT_FALSE(server.is_done());
}

// The keys we export must be the ones the TLS stack itself uses, or
// two Ceph peers would agree with each other and still not speak
// TLS 1.3.
TEST(TlsOnwire, KeysMatchTlsStack)
{
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  ASSERT_EQ(0, run_handshake(client, server).r);

  struct direction_t {
    Handshake* from;
    Handshake* to;
  };
  for (const auto& d : {direction_t{&client, &server},
                        direction_t{&server, &client}}) {
    for (uint64_t seq = 0; seq < 3; seq++) {
      const std::string msg = "record number " + std::to_string(seq);
      ASSERT_EQ(static_cast<int>(msg.size()),
                SSL_write(d.from->get_ssl(), msg.data(), msg.size()));
      BIO* wbio = SSL_get_wbio(d.from->get_ssl());
      std::string record(BIO_ctrl_pending(wbio), '\0');
      ASSERT_GT(record.size(), RECORD_HEADER_LEN);
      ASSERT_EQ(static_cast<int>(record.size()),
                BIO_read(wbio, record.data(), record.size()));
      ASSERT_EQ(static_cast<int>(record.size() - RECORD_HEADER_LEN),
                get_record_payload_len(
                  reinterpret_cast<const unsigned char*>(record.data())));

      std::string plaintext;
      unsigned char type = 0;
      ASSERT_TRUE(open_record(d.to->get_rx_keys(), seq, record,
                              &plaintext, &type));
      EXPECT_EQ(23, type);  // application_data
      EXPECT_EQ(msg, plaintext);

      // not with the other direction's keys, and not out of sequence
      EXPECT_FALSE(open_record(d.to->get_tx_keys(), seq, record,
                               &plaintext, &type));
      EXPECT_FALSE(open_record(d.to->get_rx_keys(), seq + 1, record,
                               &plaintext, &type));
    }
  }
}

TEST(TlsOnwire, ParseKeyUpdate)
{
  const char not_requested[] = {24, 0, 0, 1, 0};
  EXPECT_EQ(0, parse_key_update(not_requested, sizeof(not_requested)));
  const char requested[] = {24, 0, 0, 1, 1};
  EXPECT_EQ(1, parse_key_update(requested, sizeof(requested)));
  const char bad_request[] = {24, 0, 0, 1, 2};
  EXPECT_EQ(-EPROTO, parse_key_update(bad_request, sizeof(bad_request)));
  const char new_session_ticket[] = {4, 0, 0, 1, 0};
  EXPECT_EQ(-EPROTO,
            parse_key_update(new_session_ticket, sizeof(new_session_ticket)));
  EXPECT_EQ(-EPROTO, parse_key_update(not_requested, 4));
  const char trailing[] = {24, 0, 0, 1, 0, 0};
  EXPECT_EQ(-EPROTO, parse_key_update(trailing, sizeof(trailing)));
}

TEST(TlsOnwire, NextTrafficSecret)
{
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  ASSERT_EQ(0, run_handshake(client, server).r);

  EXPECT_EQ(TRAFFIC_SECRET_LEN, client.get_tx_secret().size());
  EXPECT_EQ(client.get_tx_secret(), server.get_rx_secret());
  EXPECT_EQ(client.get_rx_secret(), server.get_tx_secret());
  EXPECT_NE(client.get_tx_secret(), client.get_rx_secret());

  // the secrets are what the keys came from
  traffic_keys_t keys;
  ASSERT_TRUE(derive_traffic_keys(client.get_tx_secret(), &keys));
  EXPECT_EQ(client.get_tx_keys().key, keys.key);
  EXPECT_EQ(client.get_tx_keys().iv, keys.iv);

  const std::string next = next_traffic_secret(client.get_tx_secret());
  EXPECT_EQ(TRAFFIC_SECRET_LEN, next.size());
  EXPECT_NE(client.get_tx_secret(), next);
  EXPECT_EQ(next, next_traffic_secret(server.get_rx_secret()));
  traffic_keys_t next_keys;
  ASSERT_TRUE(derive_traffic_keys(next, &next_keys));
  EXPECT_NE(keys.key, next_keys.key);
  EXPECT_NE(keys.iv, next_keys.iv);

  EXPECT_TRUE(next_traffic_secret("too short").empty());
  EXPECT_FALSE(derive_traffic_keys("too short", &keys));
}

// A key update as the TLS stack does it: its KeyUpdate message parses,
// and the next generation we derive opens what it sends afterwards.
TEST(TlsOnwire, KeyUpdateMatchesTlsStack)
{
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  ASSERT_EQ(0, run_handshake(client, server).r);

  SSL* ssl = server.get_ssl();
  std::string rx_secret = client.get_rx_secret();
  for (int generation = 1; generation <= 3; generation++) {
    ASSERT_EQ(1, SSL_key_update(ssl, SSL_KEY_UPDATE_NOT_REQUESTED));
    const std::string msg = "generation " + std::to_string(generation);
    ASSERT_EQ(static_cast<int>(msg.size()),
              SSL_write(ssl, msg.data(), msg.size()));
    BIO* wbio = SSL_get_wbio(ssl);
    std::string out(BIO_ctrl_pending(wbio), '\0');
    ASSERT_EQ(static_cast<int>(out.size()),
              BIO_read(wbio, out.data(), out.size()));

    // two records: the KeyUpdate under the old keys, the data under the new
    const int len0 = get_record_payload_len(
      reinterpret_cast<const unsigned char*>(out.data()));
    ASSERT_GT(len0, 0);
    const std::string_view first(out.data(), RECORD_HEADER_LEN + len0);
    const std::string_view second(out.data() + first.size(),
                                  out.size() - first.size());
    ASSERT_GT(second.size(), RECORD_HEADER_LEN);

    traffic_keys_t keys;
    ASSERT_TRUE(derive_traffic_keys(rx_secret, &keys));
    std::string plaintext;
    unsigned char type = 0;
    // the first generation has seen no record yet; later ones have seen
    // one data record each
    ASSERT_TRUE(open_record(keys, generation == 1 ? 0 : 1, first,
                            &plaintext, &type));
    EXPECT_EQ(RECORD_TYPE_HANDSHAKE, type);
    EXPECT_EQ(0, parse_key_update(plaintext.data(), plaintext.size()));

    rx_secret = next_traffic_secret(rx_secret);
    ASSERT_FALSE(rx_secret.empty());
    ASSERT_TRUE(derive_traffic_keys(rx_secret, &keys));
    ASSERT_TRUE(open_record(keys, 0, second, &plaintext, &type));
    EXPECT_EQ(RECORD_TYPE_APPLICATION_DATA, type);
    EXPECT_EQ(msg, plaintext);
  }
}

#ifdef __linux__

namespace {

void make_tcp_pair(int* client, int* server)
{
  const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listener, 0);
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  ASSERT_EQ(0, ::bind(listener, reinterpret_cast<struct sockaddr*>(&addr),
                      sizeof(addr)));
  ASSERT_EQ(0, ::listen(listener, 1));
  socklen_t len = sizeof(addr);
  ASSERT_EQ(0, ::getsockname(listener,
                             reinterpret_cast<struct sockaddr*>(&addr), &len));
  *client = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(*client, 0);
  ASSERT_EQ(0, ::connect(*client, reinterpret_cast<struct sockaddr*>(&addr),
                         sizeof(addr)));
  *server = ::accept(listener, nullptr, nullptr);
  ASSERT_GE(*server, 0);
  ::close(listener);
  for (int fd : {*client, *server}) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
  }
}

bool write_all(int fd, std::string_view data)
{
  while (!data.empty()) {
    const ssize_t r = ::write(fd, data.data(), data.size());
    if (r <= 0) {
      return false;
    }
    data.remove_prefix(r);
  }
  return true;
}

bool read_exact(int fd, char* buf, std::size_t len)
{
  while (len > 0) {
    const ssize_t r = ::read(fd, buf, len);
    if (r <= 0) {
      return false;
    }
    buf += r;
    len -= r;
  }
  return true;
}

// header first, then exactly the payload: never a byte past the record
bool read_record(int fd, std::string* record)
{
  record->resize(RECORD_HEADER_LEN);
  if (!read_exact(fd, record->data(), RECORD_HEADER_LEN)) {
    return false;
  }
  const int len = get_record_payload_len(
    reinterpret_cast<const unsigned char*>(record->data()));
  if (len < 0) {
    return false;
  }
  record->resize(RECORD_HEADER_LEN + len);
  return read_exact(fd, record->data() + RECORD_HEADER_LEN, len);
}

// Handshake over TCP in the messenger's order.  The client hands its
// receive direction to the kernel before it sends Finished, and its
// transmit direction right after; the server switches once it has the
// client's Finished.
void handshake_over_tcp(Handshake& client, Handshake& server,
                        int cfd, int sfd, bool client_ktls, bool server_ktls)
{
  std::string out;
  std::string record;
  int cr = client.step({}, &out);
  int sr = 0;
  ASSERT_EQ(0, cr);
  ASSERT_TRUE(write_all(cfd, out));
  while (cr != 1 || sr != 1) {
    if (sr == 0) {
      do {
        ASSERT_TRUE(read_record(sfd, &record));
        out.clear();
        sr = server.step(record, &out);
        ASSERT_GE(sr, 0) << server.get_error();
      } while (sr == 0 && out.empty());
      ASSERT_TRUE(write_all(sfd, out));
    }
    if (cr == 0) {
      do {
        ASSERT_TRUE(read_record(cfd, &record));
        out.clear();
        cr = client.step(record, &out);
        ASSERT_GE(cr, 0) << client.get_error();
      } while (cr == 0 && out.empty());
      if (cr == 1 && client_ktls) {
        ASSERT_EQ(0, ktls_set_rx(cfd, client.get_rx_keys()));
      }
      ASSERT_TRUE(write_all(cfd, out));
      if (cr == 1 && client_ktls) {
        ASSERT_EQ(0, ktls_set_tx(cfd, client.get_tx_keys()));
      }
    }
  }
  if (server_ktls) {
    ASSERT_EQ(0, ktls_set_rx(sfd, server.get_rx_keys()));
    ASSERT_EQ(0, ktls_set_tx(sfd, server.get_tx_keys()));
  }
}

std::string make_pattern(std::size_t len)
{
  std::string s(len, '\0');
  uint32_t x = 12345;
  for (auto& c : s) {
    x = x * 1103515245 + 12345;
    c = static_cast<char>(x >> 16);
  }
  return s;
}

} // anonymous namespace

// both ends on kTLS: plain read() and write() carry the data
TEST(TlsOnwire, Ktls)
{
  if (!ktls_available()) {
    GTEST_SKIP() << "no kTLS on this host (is the tls module loaded?)";
  }
  auto ctx = make_context("X25519MLKEM768:X25519");
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  int cfd = -1;
  int sfd = -1;
  ASSERT_NO_FATAL_FAILURE(make_tcp_pair(&cfd, &sfd));
  ASSERT_NO_FATAL_FAILURE(
    handshake_over_tcp(client, server, cfd, sfd, true, true));

  // the server speaks first, as it does in msgr2
  const std::string hello = "hello from the server";
  ASSERT_TRUE(write_all(sfd, hello));
  std::string got(hello.size(), '\0');
  ASSERT_TRUE(read_exact(cfd, got.data(), got.size()));
  EXPECT_EQ(hello, got);

  // many records, in both directions at once
  const std::string big = make_pattern(8 << 20);
  std::string from_client(big.size(), '\0');
  std::string from_server(big.size(), '\0');
  bool ok[4] = {false, false, false, false};
  std::thread t0([&] { ok[0] = write_all(cfd, big); });
  std::thread t1([&] { ok[1] = write_all(sfd, big); });
  std::thread t2([&] {
    ok[2] = read_exact(sfd, from_client.data(), from_client.size());
  });
  std::thread t3([&] {
    ok[3] = read_exact(cfd, from_server.data(), from_server.size());
  });
  t0.join();
  t1.join();
  t2.join();
  t3.join();
  for (bool b : ok) {
    EXPECT_TRUE(b);
  }
  EXPECT_TRUE(big == from_client);
  EXPECT_TRUE(big == from_server);

  ::close(cfd);
  ::close(sfd);
}

// one end on kTLS, the other left to the TLS stack: what the kernel
// sends and accepts with our keys is TLS 1.3 as OpenSSL speaks it
TEST(TlsOnwire, KtlsAgainstTlsStack)
{
  if (!ktls_available()) {
    GTEST_SKIP() << "no kTLS on this host (is the tls module loaded?)";
  }
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  int cfd = -1;
  int sfd = -1;
  ASSERT_NO_FATAL_FAILURE(make_tcp_pair(&cfd, &sfd));
  ASSERT_NO_FATAL_FAILURE(
    handshake_over_tcp(client, server, cfd, sfd, true, false));
  SSL* ssl = server.get_ssl();

  for (int i = 0; i < 3; i++) {
    // kernel -> TLS stack
    const std::string to_server = make_pattern(1000 + i);
    ASSERT_TRUE(write_all(cfd, to_server));
    std::string record;
    ASSERT_TRUE(read_record(sfd, &record));
    ASSERT_EQ(static_cast<int>(record.size()),
              BIO_write(SSL_get_rbio(ssl), record.data(), record.size()));
    std::string got(to_server.size() + 1, '\0');
    ASSERT_EQ(static_cast<int>(to_server.size()),
              SSL_read(ssl, got.data(), got.size()));
    got.resize(to_server.size());
    EXPECT_EQ(to_server, got);

    // TLS stack -> kernel
    const std::string to_client = make_pattern(2000 + i);
    ASSERT_EQ(static_cast<int>(to_client.size()),
              SSL_write(ssl, to_client.data(), to_client.size()));
    BIO* wbio = SSL_get_wbio(ssl);
    record.assign(BIO_ctrl_pending(wbio), '\0');
    ASSERT_EQ(static_cast<int>(record.size()),
              BIO_read(wbio, record.data(), record.size()));
    ASSERT_TRUE(write_all(sfd, record));
    got.assign(to_client.size(), '\0');
    ASSERT_TRUE(read_exact(cfd, got.data(), got.size()));
    EXPECT_EQ(to_client, got);
  }

  ::close(cfd);
  ::close(sfd);
}

// Key updates between two kTLS ends, in both directions and over
// several generations.
TEST(TlsOnwire, KtlsKeyUpdate)
{
  if (!ktls_available()) {
    GTEST_SKIP() << "no kTLS on this host (is the tls module loaded?)";
  }
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  int cfd = -1;
  int sfd = -1;
  ASSERT_NO_FATAL_FAILURE(make_tcp_pair(&cfd, &sfd));
  ASSERT_NO_FATAL_FAILURE(
    handshake_over_tcp(client, server, cfd, sfd, true, true));

  struct end_t {
    int fd;
    std::string tx_secret;
    std::string rx_secret;
  };
  end_t c{cfd, client.get_tx_secret(), client.get_rx_secret()};
  end_t s{sfd, server.get_tx_secret(), server.get_rx_secret()};
  const std::string payload = make_pattern(1 << 20);

  for (int generation = 1; generation <= 6; generation++) {
    // alternate the direction, and ask for an update in return now and then
    end_t& from = generation % 2 ? c : s;
    end_t& to = generation % 2 ? s : c;
    const bool request = generation == 3;
    const std::string before = "before update " + std::to_string(generation);

    ASSERT_TRUE(write_all(from.fd, before));
    ASSERT_EQ(0, ktls_send_key_update(from.fd, request));
    from.tx_secret = next_traffic_secret(from.tx_secret);
    traffic_keys_t keys;
    ASSERT_TRUE(derive_traffic_keys(from.tx_secret, &keys));
    const int r = ktls_set_tx(from.fd, keys);
    if (r == -EBUSY && generation == 1) {
      ::close(cfd);
      ::close(sfd);
      GTEST_SKIP() << "this kernel cannot rekey a kTLS socket";
    }
    ASSERT_EQ(0, r);
    std::thread writer([&] { EXPECT_TRUE(write_all(from.fd, payload)); });

    std::string got(before.size(), '\0');
    ASSERT_TRUE(read_exact(to.fd, got.data(), got.size()));
    EXPECT_EQ(before, got);
    // next in line is the KeyUpdate, which a plain read does not take
    char byte;
    errno = 0;
    EXPECT_EQ(-1, ::read(to.fd, &byte, 1));
    EXPECT_EQ(EIO, errno);
    unsigned char type = 0;
    char control[64];
    const ssize_t n = ktls_recv_control(to.fd, &type, control, sizeof(control));
    ASSERT_GT(n, 0);
    EXPECT_EQ(RECORD_TYPE_HANDSHAKE, type);
    EXPECT_EQ(request ? 1 : 0, parse_key_update(control, n));
    // the kernel holds everything back until it has the next keys
    errno = 0;
    EXPECT_EQ(-1, ::read(to.fd, &byte, 1));
    EXPECT_EQ(EKEYEXPIRED, errno);
    to.rx_secret = next_traffic_secret(to.rx_secret);
    ASSERT_TRUE(derive_traffic_keys(to.rx_secret, &keys));
    ASSERT_EQ(0, ktls_set_rx(to.fd, keys));

    got.assign(payload.size(), '\0');
    ASSERT_TRUE(read_exact(to.fd, got.data(), got.size()));
    EXPECT_TRUE(payload == got) << "generation " << generation;
    writer.join();
  }

  ::close(cfd);
  ::close(sfd);
}

// The probe agrees with what a real connection does (KtlsKeyUpdate
// skips itself on kernels where a second key is refused).
TEST(TlsOnwire, KtlsRekeyProbe)
{
  if (!ktls_available()) {
    EXPECT_FALSE(ktls_rekey_available());
    GTEST_SKIP() << "no kTLS on this host (is the tls module loaded?)";
  }
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  int cfd = -1;
  int sfd = -1;
  ASSERT_NO_FATAL_FAILURE(make_tcp_pair(&cfd, &sfd));
  ASSERT_NO_FATAL_FAILURE(
    handshake_over_tcp(client, server, cfd, sfd, true, true));
  traffic_keys_t keys;
  ASSERT_TRUE(derive_traffic_keys(
                next_traffic_secret(client.get_tx_secret()), &keys));
  ASSERT_EQ(0, ktls_send_key_update(cfd, false));
  const int r = ktls_set_tx(cfd, keys);
  EXPECT_TRUE(r == 0 || r == -EBUSY) << r;
  EXPECT_EQ(r == 0, ktls_rekey_available());
  // and it says the same when asked again
  EXPECT_EQ(r == 0, ktls_rekey_available());
  std::cout << "this kernel " << (r == 0 ? "can" : "cannot")
            << " rekey a kTLS socket" << std::endl;
  ::close(cfd);
  ::close(sfd);
}

// Key updates between kTLS and the TLS stack, each way: what we send
// is a KeyUpdate to OpenSSL, and OpenSSL's is one to us.
TEST(TlsOnwire, KtlsKeyUpdateAgainstTlsStack)
{
  if (!ktls_available()) {
    GTEST_SKIP() << "no kTLS on this host (is the tls module loaded?)";
  }
  auto ctx = make_context();
  ASSERT_TRUE(ctx);
  Handshake client(*ctx, role_t::CLIENT, derive_psk(SECRET_A));
  Handshake server(*ctx, role_t::SERVER, derive_psk(SECRET_A));
  int cfd = -1;
  int sfd = -1;
  ASSERT_NO_FATAL_FAILURE(make_tcp_pair(&cfd, &sfd));
  ASSERT_NO_FATAL_FAILURE(
    handshake_over_tcp(client, server, cfd, sfd, true, false));
  SSL* ssl = server.get_ssl();
  std::string tx_secret = client.get_tx_secret();
  std::string rx_secret = client.get_rx_secret();
  traffic_keys_t keys;
  std::string record;

  // kernel -> TLS stack
  ASSERT_EQ(0, ktls_send_key_update(cfd, false));
  tx_secret = next_traffic_secret(tx_secret);
  ASSERT_TRUE(derive_traffic_keys(tx_secret, &keys));
  const int r = ktls_set_tx(cfd, keys);
  if (r == -EBUSY) {
    ::close(cfd);
    ::close(sfd);
    GTEST_SKIP() << "this kernel cannot rekey a kTLS socket";
  }
  ASSERT_EQ(0, r);
  const std::string to_server = make_pattern(3000);
  ASSERT_TRUE(write_all(cfd, to_server));
  std::string got(to_server.size() + 1, '\0');
  int have = 0;
  // the KeyUpdate record, then the data
  for (int i = 0; i < 2 && have <= 0; i++) {
    ASSERT_TRUE(read_record(sfd, &record));
    ASSERT_EQ(static_cast<int>(record.size()),
              BIO_write(SSL_get_rbio(ssl), record.data(), record.size()));
    have = SSL_read(ssl, got.data(), got.size());
  }
  ASSERT_EQ(static_cast<int>(to_server.size()), have);
  got.resize(to_server.size());
  EXPECT_EQ(to_server, got);

  // TLS stack -> kernel
  ASSERT_EQ(1, SSL_key_update(ssl, SSL_KEY_UPDATE_NOT_REQUESTED));
  const std::string to_client = make_pattern(5000);
  ASSERT_EQ(static_cast<int>(to_client.size()),
            SSL_write(ssl, to_client.data(), to_client.size()));
  BIO* wbio = SSL_get_wbio(ssl);
  record.assign(BIO_ctrl_pending(wbio), '\0');
  ASSERT_EQ(static_cast<int>(record.size()),
            BIO_read(wbio, record.data(), record.size()));
  ASSERT_TRUE(write_all(sfd, record));

  char byte;
  errno = 0;
  EXPECT_EQ(-1, ::read(cfd, &byte, 1));
  EXPECT_EQ(EIO, errno);
  unsigned char type = 0;
  char control[64];
  const ssize_t n = ktls_recv_control(cfd, &type, control, sizeof(control));
  ASSERT_GT(n, 0);
  EXPECT_EQ(RECORD_TYPE_HANDSHAKE, type);
  EXPECT_EQ(0, parse_key_update(control, n));
  rx_secret = next_traffic_secret(rx_secret);
  ASSERT_TRUE(derive_traffic_keys(rx_secret, &keys));
  ASSERT_EQ(0, ktls_set_rx(cfd, keys));
  got.assign(to_client.size(), '\0');
  ASSERT_TRUE(read_exact(cfd, got.data(), got.size()));
  EXPECT_EQ(to_client, got);

  ::close(cfd);
  ::close(sfd);
}

#endif // __linux__
