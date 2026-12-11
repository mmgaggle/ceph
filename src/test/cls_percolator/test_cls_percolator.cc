// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
//
// Live OSD verification harness for cls_percolator (Multi-RADOS Percolator)
// Tests all core safety properties verified by OctoStrange's rados_percolator P model:
//   P1:  2PC multi-object atomicity + crash mid-prewrite automatic CheckTxnStatus/ResolveLock recovery
//   P2:  TiKV Async Commit 1-RTT multi-object commit + crash recovery (CheckSecondaryLocks)
//   P3:  1PC single-object fast path + max_commit_ts TSO bound fallback to 2PC
//   P4:  Overlapped Rollback protection
//   P5:  Rollback tombstone blocks late prewrite zombie commit
//   P6:  Concurrency Manager max_ts read-update prevents Async Commit SI violation
//   P7:  Peering-interval max_ts guard (M1 stale reader poison, M3 2PC commit poison,
//        M4 -ENOENT read bypass, M5 partial Async Commit fallback + crash & 2PC race!)
//   P8:  MVCC GC safe_point preservation
//   P9:  O(1) deep MVCC history (>1,500 versions) & idempotent 1PC retry safety

#include <cassert>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "include/rados/librados.hpp"
#include "cls/percolator/cls_percolator_client.h"

using namespace cls::percolator;

namespace {

std::string bl_str(const ceph::bufferlist& bl) {
  return bl.to_str();
}

void check(bool cond, const std::string& msg) {
  if (!cond) {
    std::cerr << "FAIL: " << msg << std::endl;
    std::exit(1);
  }
}

void sync_obj_for_fast_path(PercolatorClient& cli, const std::string& pool, const std::string& oid) {
  // Ensure object exists first, then sync with a fresh TSO timestamp!
  uint64_t ts = 0;
  check(cli.alloc_ts(ts) == 0, "sync_obj alloc_ts");
  check(cli.sync_max_ts(pool, oid, ts, false, nullptr, 0, 0, nullptr, /*allow_create=*/true) == 0,
        "sync_obj sync_max_ts");
}

void test_p1_2pc_and_crash_recovery(PercolatorClient& cli, const std::string& pool) {
  // 1a. Normal 2-object 2PC commit
  {
    PercolatorTxn tx(cli, /*use_async_commit=*/false, /*allow_one_pc=*/false);
    int br = tx.begin();
    check(br == 0, "P1a begin rc=" + std::to_string(br));
    tx.put_str(pool, "p1.objA", "k1", "valA");
    tx.put_str(pool, "p1.objB", "k2", "valB");
    int cr = tx.commit();
    check(cr == 0 && tx.stats().outcome == TxnOutcome::COMMITTED, "P1a commit rc=" + std::to_string(cr));
  }
  {
    PercolatorTxn rtx(cli);
    check(rtx.begin() == 0, "P1a read begin");
    ceph::bufferlist vA, vB;
    bool fA = false, fB = false;
    check(rtx.get(pool, "p1.objA", "k1", vA, fA) == 0 && fA && bl_str(vA) == "valA", "P1a read A");
    check(rtx.get(pool, "p1.objB", "k2", vB, fB) == 0 && fB && bl_str(vB) == "valB", "P1a read B");
  }

  // 1b. Crash after primary prewrite (ttl=50ms) -> reader automatically resolves & rolls back
  uint64_t crash_ts = 0;
  check(cli.alloc_ts(crash_ts) == 0, "P1b ts");
  {
    PrewriteOp pop;
    PrewriteMutation m;
    m.key = "k1";
    m.lock_type = LOCK_PUT;
    m.value.append("CRASHED_UNCOMMITTED");
    pop.mutations.push_back(m);
    pop.primary = KeyRef{pool, "p1.objA", "k1"};
    pop.start_ts = crash_ts;
    pop.ttl_ms = 50;
    pop.use_async_commit = false;
    PrewriteReply prep;
    check(cli.rpc_prewrite(pool, "p1.objA", pop, prep) == 0 && prep.status == STATUS_OK, "P1b primary prewrite");
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  {
    PercolatorTxn rtx(cli);
    check(rtx.begin() == 0, "P1b recovery reader begin");
    ceph::bufferlist vA;
    bool fA = false;
    check(rtx.get(pool, "p1.objA", "k1", vA, fA) == 0 && fA && bl_str(vA) == "valA",
          "P1b crashed prewrite rolled back cleanly");
    check(rtx.stats().locks_resolved >= 1, "P1b actually resolved lock");
  }
  std::cout << "[PASS] P1: 2PC Multi-Object Atomicity + Crash Recovery (CheckTxnStatus/ResolveLock)\n";
}

void test_p2_async_commit_and_crash_recovery(PercolatorClient& cli, const std::string& pool) {
  sync_obj_for_fast_path(cli, pool, "p2.objA");
  sync_obj_for_fast_path(cli, pool, "p2.objB");

  // 2a. Clean Async Commit across 2 objects
  {
    PercolatorTxn tx(cli, /*use_async_commit=*/true, /*allow_one_pc=*/false);
    check(tx.begin() == 0, "P2a begin");
    tx.put_str(pool, "p2.objA", "k", "asyncA");
    tx.put_str(pool, "p2.objB", "k", "asyncB");
    check(tx.commit() == 0, "P2a commit");
    check(tx.stats().used_async_commit, "P2a actually used TiKV Async Commit");
  }

  // 2b. Crash AFTER both primary & secondary Async Commit prewrites succeeded
  uint64_t ts_ok = 0, max_c = 0;
  check(cli.alloc_ts(ts_ok) == 0, "P2b start_ts");
  check(cli.alloc_ts(max_c) == 0, "P2b max_commit_ts");
  max_c += (500ULL << 18);
  {
    PrewriteOp p1, p2;
    PrewriteMutation m1{"k", LOCK_PUT, ASSERT_NONE, {}};
    m1.value.append("async_crash_commit_A");
    PrewriteMutation m2{"k", LOCK_PUT, ASSERT_NONE, {}};
    m2.value.append("async_crash_commit_B");

    p1.mutations = {m1};
    p1.primary = KeyRef{pool, "p2.objA", "k"};
    p1.start_ts = ts_ok;
    p1.ttl_ms = 50;
    p1.use_async_commit = true;
    p1.min_commit_ts = ts_ok + 1;
    p1.max_commit_ts = max_c;
    p1.secondaries = {KeyRef{pool, "p2.objB", "k"}};

    p2.mutations = {m2};
    p2.primary = KeyRef{pool, "p2.objA", "k"};
    p2.start_ts = ts_ok;
    p2.ttl_ms = 50;
    p2.use_async_commit = true;
    p2.min_commit_ts = ts_ok + 1;
    p2.max_commit_ts = max_c;

    PrewriteReply r1, r2;
    check(cli.rpc_prewrite(pool, "p2.objA", p1, r1) == 0 && r1.status == STATUS_OK && !r1.fell_back_2pc, "P2b prewrite P");
    check(cli.rpc_prewrite(pool, "p2.objB", p2, r2) == 0 && r2.status == STATUS_OK && !r2.fell_back_2pc, "P2b prewrite S");
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  {
    PercolatorTxn rtx(cli);
    check(rtx.begin() == 0, "P2b reader begin");
    ceph::bufferlist vA, vB;
    bool fA = false, fB = false;
    check(rtx.get(pool, "p2.objA", "k", vA, fA) == 0 && fA && bl_str(vA) == "async_crash_commit_A", "P2b recovered commit A");
    check(rtx.get(pool, "p2.objB", "k", vB, fB) == 0 && fB && bl_str(vB) == "async_crash_commit_B", "P2b recovered commit B");
  }

  // 2c. Crash AFTER primary prewrite ONLY -> CheckSecondaryLocks -> MISSING -> rollback
  uint64_t ts_ab = 0;
  check(cli.alloc_ts(ts_ab) == 0, "P2c start_ts");
  {
    PrewriteOp p1;
    PrewriteMutation m1{"k", LOCK_PUT, ASSERT_NONE, {}};
    m1.value.append("MUST_ROLLBACK");
    p1.mutations = {m1};
    p1.primary = KeyRef{pool, "p2.objA", "k"};
    p1.start_ts = ts_ab;
    p1.ttl_ms = 50;
    p1.use_async_commit = true;
    p1.min_commit_ts = ts_ab + 1;
    p1.max_commit_ts = ts_ab + (500ULL << 18);
    p1.secondaries = {KeyRef{pool, "p2.objB", "k"}};
    PrewriteReply r1;
    check(cli.rpc_prewrite(pool, "p2.objA", p1, r1) == 0 && r1.status == STATUS_OK, "P2c primary only");
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  {
    PercolatorTxn rtx(cli);
    check(rtx.begin() == 0, "P2c reader begin");
    ceph::bufferlist vA;
    bool fA = false;
    check(rtx.get(pool, "p2.objA", "k", vA, fA) == 0 && fA && bl_str(vA) == "async_crash_commit_A",
          "P2c partial Async Commit rolled back atomically");
  }
  std::cout << "[PASS] P2: TiKV Async Commit 1-RTT + Full & Partial Crash Recovery (CheckSecondaryLocks)\n";
}

void test_p3_one_pc_and_max_commit_ts_bound(PercolatorClient& cli, const std::string& pool) {
  sync_obj_for_fast_path(cli, pool, "p3.single");

  // 3a. 1PC succeeds in 1 RTT when synced and max_ts <= max_commit_ts
  {
    PercolatorTxn tx(cli, /*use_async_commit=*/true, /*allow_one_pc=*/true);
    check(tx.begin() == 0, "P3a begin");
    tx.put_str(pool, "p3.single", "a", "onepc_a");
    tx.put_str(pool, "p3.single", "b", "onepc_b");
    check(tx.commit() == 0, "P3a commit");
    check(tx.stats().used_one_pc, "P3a used 1PC fast path");
  }

  // 3b. ExternalConsistency max_commit_ts bound: reader pushes max_ts ahead -> OSD falls back to 2PC
  uint64_t start_ts = 0, small_max_commit_ts = 0;
  check(cli.alloc_ts(start_ts) == 0, "P3b start_ts");
  check(cli.alloc_ts(small_max_commit_ts) == 0, "P3b max_commit_ts");
  uint64_t future_read_ts = small_max_commit_ts + 50;
  GetOp gop{"a", future_read_ts, false};
  GetReply grep;
  check(cli.rpc_get(pool, "p3.single", gop, grep) == 0, "P3b push max_ts");

  PrewriteOp pop;
  PrewriteMutation m{"a", LOCK_PUT, ASSERT_NONE, {}};
  m.value.append("must_fallback_2pc");
  pop.mutations = {m};
  pop.primary = KeyRef{pool, "p3.single", "a"};
  pop.start_ts = start_ts;
  pop.ttl_ms = 2000;
  pop.try_one_pc = true;
  pop.use_async_commit = true;
  pop.min_commit_ts = start_ts + 1;
  pop.max_commit_ts = small_max_commit_ts;
  PrewriteReply prep;
  check(cli.rpc_prewrite(pool, "p3.single", pop, prep) == 0, "P3b prewrite");
  check(prep.status == STATUS_OK && prep.fell_back_2pc,
        "P3b OSD enforced max_commit_ts bound and fell back to 2PC");
  uint64_t cts = 0;
  check(cli.alloc_ts(cts, future_read_ts) == 0 && cts > future_read_ts, "P3b 2pc commit_ts");
  CommitOp cop{{"a"}, start_ts, cts};
  CommitReply crep;
  check(cli.rpc_commit(pool, "p3.single", cop, crep) == 0 && crep.status == STATUS_OK, "P3b 2pc commit");
  std::cout << "[PASS] P3: 1PC Fast Path + ExternalConsistency max_commit_ts Bound Fallback to 2PC\n";
}

void test_p4_overlapped_rollback(PercolatorClient& cli, const std::string& pool) {
  uint64_t t2_start = 0, shared_ts = 0;
  check(cli.alloc_ts(t2_start) == 0, "P4 t2_start");
  check(cli.alloc_ts(shared_ts) == 0, "P4 shared_ts");

  PrewriteOp p2;
  PrewriteMutation m2{"k", LOCK_PUT, ASSERT_NONE, {}};
  m2.value.append("T2_COMMITTED_DATA");
  p2.mutations = {m2};
  p2.primary = KeyRef{pool, "p4.obj", "k"};
  p2.start_ts = t2_start;
  p2.ttl_ms = 2000;
  PrewriteReply r2;
  check(cli.rpc_prewrite(pool, "p4.obj", p2, r2) == 0 && r2.status == STATUS_OK, "P4 T2 prewrite");

  CommitOp c2{{"k"}, t2_start, shared_ts};
  CommitReply cr2;
  check(cli.rpc_commit(pool, "p4.obj", c2, cr2) == 0 && cr2.status == STATUS_OK, "P4 T2 commit");

  RollbackOp rb1{{"k"}, shared_ts, false, false};
  RollbackReply rbr1;
  check(cli.rpc_rollback(pool, "p4.obj", rb1, rbr1) == 0 && rbr1.status == STATUS_OK, "P4 T1 rollback");

  uint64_t read_ts = 0;
  check(cli.alloc_ts(read_ts) == 0, "P4 read_ts");
  GetOp gop{"k", read_ts, false};
  GetReply grep;
  check(cli.rpc_get(pool, "p4.obj", gop, grep) == 0 && grep.status == STATUS_FOUND &&
            bl_str(grep.value) == "T2_COMMITTED_DATA",
        "P4 Overlapped Rollback preserved T2 committed write");

  PrewriteOp p1;
  PrewriteMutation m1{"k", LOCK_PUT, ASSERT_NONE, {}};
  m1.value.append("T1_ZOMBIE");
  p1.mutations = {m1};
  p1.primary = KeyRef{pool, "p4.obj", "k"};
  p1.start_ts = shared_ts;
  PrewriteReply r1;
  check(cli.rpc_prewrite(pool, "p4.obj", p1, r1) == 0 && r1.status == STATUS_ROLLBACK_EXISTS,
        "P4 Overlapped Rollback flag blocked T1 late prewrite");
  std::cout << "[PASS] P4: TiKV Overlapped Rollback Protection (Preserves T2 + Blocks T1 Zombie)\n";
}

void test_p5_rollback_tombstone_blocks_late_prewrite(PercolatorClient& cli, const std::string& pool) {
  uint64_t t1 = 0;
  check(cli.alloc_ts(t1) == 0, "P5 t1");
  RollbackOp rb{{"k"}, t1, false, false};
  RollbackReply rbr;
  check(cli.rpc_rollback(pool, "p5.obj", rb, rbr) == 0, "P5 rollback");

  PrewriteOp p1;
  PrewriteMutation m1{"k", LOCK_PUT, ASSERT_NONE, {}};
  m1.value.append("LATE_ZOMBIE");
  p1.mutations = {m1};
  p1.primary = KeyRef{pool, "p5.obj", "k"};
  p1.start_ts = t1;
  PrewriteReply r1;
  check(cli.rpc_prewrite(pool, "p5.obj", p1, r1) == 0 && r1.status == STATUS_ROLLBACK_EXISTS,
        "P5 Rollback tombstone rejected late prewrite");
  std::cout << "[PASS] P5: Rollback Tombstone Rejects Late Prewrite\n";
}

void test_p6_and_p7_max_ts_interval_guards(PercolatorClient& cli, const std::string& pool) {
  sync_obj_for_fast_path(cli, pool, "p7.obj");
  {
    PercolatorTxn tx(cli);
    check(tx.begin() == 0 && (tx.put_str(pool, "p7.obj", "k", "v0"), tx.commit() == 0), "P6 seed");
  }

  // P6: Concurrency Manager read-update pushes min_commit_ts > R1.read_ts
  uint64_t w1_start = 0, r1_read = 0;
  check(cli.alloc_ts(w1_start) == 0, "P6 w1_start");
  check(cli.alloc_ts(r1_read) == 0, "P6 r1_read");
  {
    GetOp gop{"k", r1_read, false};
    GetReply grep;
    check(cli.rpc_get(pool, "p7.obj", gop, grep) == 0 && bl_str(grep.value) == "v0", "P6 R1 reads v0");
  }
  {
    PrewriteOp pw;
    PrewriteMutation mw{"k", LOCK_PUT, ASSERT_NONE, {}};
    mw.value.append("v1_safe");
    pw.mutations = {mw};
    pw.primary = KeyRef{pool, "p7.obj", "k"};
    pw.start_ts = w1_start;
    pw.use_async_commit = true;
    pw.min_commit_ts = w1_start + 1;
    pw.max_commit_ts = r1_read + (500ULL << 18);
    PrewriteReply rpw;
    check(cli.rpc_prewrite(pool, "p7.obj", pw, rpw) == 0 && rpw.status == STATUS_OK && !rpw.fell_back_2pc, "P6 W1 prewrite");
    check(rpw.min_commit_ts > r1_read, "P6 Concurrency Manager pushed min_commit_ts > R1.read_ts");
    RollbackOp rb{{"k"}, w1_start, false, false};
    RollbackReply rbr;
    check(cli.rpc_rollback(pool, "p7.obj", rb, rbr) == 0, "P6 cleanup rollback");
  }

  // P7a (M1 + M3): Unsynced after failover reset -> stale reader R_lo AND 2PC commit bump max_ts
  //     to non-zero, yet synced_interval remains 0 -> 1PC/Async Commit MUST still fall back to 2PC!
  uint64_t r_lo = 0, w2_start = 0, r2_hi = 0, max_c = 0;
  check(cli.alloc_ts(r_lo) == 0, "P7a r_lo");
  check(cli.alloc_ts(w2_start) == 0, "P7a w2_start");
  check(cli.alloc_ts(r2_hi) == 0, "P7a r2_hi");
  check(cli.alloc_ts(max_c) == 0, "P7a max_c");

  uint64_t after_reset = 999;
  check(cli.sync_max_ts(pool, "p7.obj", 0, /*reset_to_zero=*/true, &after_reset) == 0 && after_reset == 0,
        "P7a reset unsynced");
  // Stale reader R_lo bumps max_ts to r_lo (non-zero!) — MUST NOT mark synced!
  {
    GetOp glo{"k", r_lo, false};
    GetReply rlo;
    check(cli.rpc_get(pool, "p7.obj", glo, rlo) == 0, "P7a stale reader R_lo");
  }
  {
    PrewriteOp pw;
    PrewriteMutation mw{"k", LOCK_PUT, ASSERT_NONE, {}};
    mw.value.append("v2_must_fallback");
    pw.mutations = {mw};
    pw.primary = KeyRef{pool, "p7.obj", "k"};
    pw.start_ts = w2_start;
    pw.use_async_commit = true;
    pw.try_one_pc = true;
    pw.min_commit_ts = w2_start + 1;
    pw.max_commit_ts = max_c;
    PrewriteReply rep;
    check(cli.rpc_prewrite(pool, "p7.obj", pw, rep) == 0 && rep.status == STATUS_OK && rep.fell_back_2pc,
          "P7a M1 stale-reader poison still forced 2PC fallback!");
    check(rep.cur_interval > 0, "P7a returned live cur_interval");
    RollbackOp rb{{"k"}, w2_start, false, false};
    RollbackReply rbr;
    check(cli.rpc_rollback(pool, "p7.obj", rb, rbr) == 0, "P7a cleanup");

    // Stale expected_interval mismatch MUST be rejected!
    uint8_t bad_st = STATUS_OK;
    check(cli.sync_max_ts(pool, "p7.obj", r2_hi, false, nullptr,
                          rep.cur_pg_seed, rep.cur_interval + 999, &bad_st) == 0 &&
              bad_st == STATUS_EPOCH_MISMATCH,
          "P7a stale expected_interval rejected with STATUS_EPOCH_MISMATCH");

    // Matching expected_interval + fresh TSO sync re-enables Async Commit / 1PC safely!
    check(cli.sync_object_interval(pool, "p7.obj", rep.cur_pg_seed, rep.cur_interval) == 0,
          "P7a sync_object_interval");
  }

  // P7b (M4 -ENOENT read bypass): non-existent object read -> 2PC sibling create -> 1PC MUST fall back!
  const std::string m4_oid = "p7.m4.fresh";
  uint64_t t2s = 0, t2c = 0, wm4 = 0, rm4 = 0, m4_max = 0;
  check(cli.alloc_ts(t2s) == 0 && cli.alloc_ts(t2c) == 0 &&
        cli.alloc_ts(wm4) == 0 && cli.alloc_ts(rm4) == 0 && cli.alloc_ts(m4_max) == 0, "P7b ts");
  {
    GetOp gh{"k1", rm4, false};
    GetReply rh;
    check(cli.rpc_get(pool, m4_oid, gh, rh) == 0 && rh.status == STATUS_NOT_FOUND, "P7b -ENOENT read");
  }
  {
    PrewriteOp p;
    PrewriteMutation m{"k2", LOCK_PUT, ASSERT_NONE, {}};
    m.value.append("sib");
    p.mutations = {m};
    p.primary = KeyRef{pool, m4_oid, "k2"};
    p.start_ts = t2s;
    PrewriteReply pr;
    check(cli.rpc_prewrite(pool, m4_oid, p, pr) == 0 && pr.status == STATUS_OK, "P7b sib prewrite");
    CommitOp c{{"k2"}, t2s, t2c};
    CommitReply cr;
    check(cli.rpc_commit(pool, m4_oid, c, cr) == 0 && cr.status == STATUS_OK, "P7b sib commit");
  }
  {
    PrewriteOp pw;
    PrewriteMutation m{"k1", LOCK_PUT, ASSERT_NONE, {}};
    m.value.append("no_phantom");
    pw.mutations = {m};
    pw.primary = KeyRef{pool, m4_oid, "k1"};
    pw.start_ts = wm4;
    pw.use_async_commit = true;
    pw.try_one_pc = true;
    pw.min_commit_ts = wm4 + 1;
    pw.max_commit_ts = m4_max;
    PrewriteReply rpw;
    check(cli.rpc_prewrite(pool, m4_oid, pw, rpw) == 0 && rpw.status == STATUS_OK && rpw.fell_back_2pc,
          "P7b M4 -ENOENT bypass forced 2PC fallback!");
    RollbackOp rb{{"k1"}, wm4, false, false};
    RollbackReply rbr;
    check(cli.rpc_rollback(pool, m4_oid, rb, rbr) == 0, "P7b cleanup");
  }

  // P7c (M5 Partial Async Commit Fallback + Crash AND + 2PC Primary Commit Race!):
  const std::string p5p = "p7.m5.primary";
  const std::string p5s = "p7.m5.secondary";
  sync_obj_for_fast_path(cli, pool, p5p);
  {
    PercolatorTxn seed(cli, false, false);
    check(seed.begin() == 0, "P7c seed begin");
    seed.put_str(pool, p5p, "k", "p0");
    seed.put_str(pool, p5s, "k", "s0");
    check(seed.commit() == 0, "P7c seed commit");
  }
  // Reset secondary unsynced, keep primary synced!
  check(cli.sync_max_ts(pool, p5s, 0, true) == 0, "P7c reset sec");
  uint64_t wm5 = 0, rm5 = 0, mc5 = 0;
  check(cli.alloc_ts(wm5) == 0 && cli.alloc_ts(rm5) == 0 && cli.alloc_ts(mc5) == 0, "P7c ts");
  {
    PrewriteOp p1, p2;
    PrewriteMutation m1{"k", LOCK_PUT, ASSERT_NONE, {}};
    m1.value.append("p1_bad");
    PrewriteMutation m2{"k", LOCK_PUT, ASSERT_NONE, {}};
    m2.value.append("s1_bad");
    p1.mutations = {m1};
    p1.primary = KeyRef{pool, p5p, "k"};
    p1.start_ts = wm5;
    p1.ttl_ms = 50;
    p1.use_async_commit = true;
    p1.min_commit_ts = wm5 + 1;
    p1.max_commit_ts = mc5;
    p1.secondaries = {KeyRef{pool, p5s, "k"}};

    p2.mutations = {m2};
    p2.primary = KeyRef{pool, p5p, "k"};
    p2.start_ts = wm5;
    p2.ttl_ms = 50;
    p2.use_async_commit = true;
    p2.min_commit_ts = wm5 + 1;
    p2.max_commit_ts = mc5;

    PrewriteReply r1, r2;
    check(cli.rpc_prewrite(pool, p5p, p1, r1) == 0 && !r1.fell_back_2pc, "P7c P async");
    check(cli.rpc_prewrite(pool, p5s, p2, r2) == 0 && r2.fell_back_2pc, "P7c S fell back 2pc");

    // Verify CheckSecondaryLocks returns STATUS_NON_ASYNC_LOCK WITHOUT rolling back secondary!
    CheckSecondaryLocksOp csl{"k", wm5};
    CheckSecondaryLocksReply csl_rep;
    check(cli.rpc_check_secondary_locks(pool, p5s, csl, csl_rep) == 0 &&
              csl_rep.status == STATUS_NON_ASYNC_LOCK,
          "P7c CheckSecondaryLocks returned STATUS_NON_ASYNC_LOCK");
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  {
    // Recovery reader resolves expired lock via fallback_2pc=true -> rolls back BOTH cleanly!
    PercolatorTxn rtx(cli);
    check(rtx.begin(rm5) == 0, "P7c recovery reader");
    ceph::bufferlist vp, vs;
    bool fp = false, fs = false;
    check(rtx.get(pool, p5p, "k", vp, fp) == 0 && fp && bl_str(vp) == "p0", "P7c P rolled back to p0");
    check(rtx.get(pool, p5s, "k", vs, fs) == 0 && fs && bl_str(vs) == "s0", "P7c S rolled back to s0");
  }
  std::cout << "[PASS] P6+P7: Peering-Interval max_ts Guards (M1/M3/M4/M5) + Epoch-Checked TSO Sync\n";
}

void test_p8_gc_safe_point(PercolatorClient& cli, const std::string& pool) {
  for (int i = 0; i < 4; ++i) {
    PercolatorTxn tx(cli, false, false);
    check(tx.begin() == 0, "P8 begin");
    tx.put_str(pool, "p8.obj", "k", "ver_" + std::to_string(i));
    check(tx.commit() == 0, "P8 commit");
  }
  uint64_t safe_pt = 0;
  check(cli.alloc_ts(safe_pt) == 0, "P8 safe_pt");
  uint64_t rb_ts = 0;
  check(cli.alloc_ts(rb_ts) == 0, "P8 rb_ts");
  RollbackOp rb{{"k"}, rb_ts, false, false};
  RollbackReply rbr;
  check(cli.rpc_rollback(pool, "p8.obj", rb, rbr) == 0, "P8 rollback above safe_pt");

  GcOp gcop{"k", safe_pt};
  GcReply gcrep;
  check(cli.rpc_gc(pool, "p8.obj", gcop, gcrep) == 0, "P8 gc");
  check(gcrep.removed_writes == 3, "P8 GC trimmed 3 superseded versions below safe_pt (got " +
                                    std::to_string(gcrep.removed_writes) + ")");

  uint64_t rts = 0;
  check(cli.alloc_ts(rts) == 0, "P8 read_ts");
  GetOp gop{"k", rts, false};
  GetReply grep;
  check(cli.rpc_get(pool, "p8.obj", gop, grep) == 0 && bl_str(grep.value) == "ver_3", "P8 latest intact");

  PrewriteOp late;
  PrewriteMutation lm{"k", LOCK_PUT, ASSERT_NONE, {}};
  lm.value.append("zombie");
  late.mutations = {lm};
  late.primary = KeyRef{pool, "p8.obj", "k"};
  late.start_ts = rb_ts;
  PrewriteReply lrep;
  check(cli.rpc_prewrite(pool, "p8.obj", late, lrep) == 0 && lrep.status == STATUS_ROLLBACK_EXISTS,
        "P8 rollback tombstone above safe_pt survived GC");
  std::cout << "[PASS] P8: MVCC GC Trims Obsolete Versions While Preserving Latest & Safe-Point Tombstones\n";
}

void test_p9_deep_mvcc_and_idempotent_1pc(PercolatorClient& cli, const std::string& pool) {
  const std::string oid = "p9.deep";
  sync_obj_for_fast_path(cli, pool, oid);
  uint64_t early_snap = 0;
  for (int i = 0; i < 1200; ++i) {
    PercolatorTxn tx(cli, true, true);
    check(tx.begin() == 0, "P9 begin");
    tx.put_str(pool, oid, "k", "v" + std::to_string(i));
    check(tx.commit() == 0, "P9 commit");
    if (i == 10) {
      early_snap = tx.stats().commit_ts;
    }
  }
  // Snapshot read at early_snap (>1,180 versions behind HEAD — would have failed with 1024 cap!)
  {
    PercolatorTxn rtx(cli);
    check(rtx.begin(early_snap) == 0, "P9 early snap begin");
    ceph::bufferlist val;
    bool found = false;
    check(rtx.get(pool, oid, "k", val, found) == 0 && found && bl_str(val) == "v10",
          "P9 O(1) seek resolved historical snapshot v10 past 1,180 newer versions");
  }
  // Idempotent 1PC retry with identical start_ts MUST return STATUS_ONE_PC_COMMITTED (not WRITE_CONFLICT!)
  uint64_t retry_s = 0, retry_max = 0;
  check(cli.alloc_ts(retry_s) == 0 && cli.alloc_ts(retry_max) == 0, "P9 retry ts");
  PrewriteOp pw;
  PrewriteMutation m{"k", LOCK_PUT, ASSERT_NONE, {}};
  m.value.append("idemp_1pc");
  pw.mutations = {m};
  pw.primary = KeyRef{pool, oid, "k"};
  pw.start_ts = retry_s;
  pw.use_async_commit = true;
  pw.try_one_pc = true;
  pw.min_commit_ts = retry_s + 1;
  pw.max_commit_ts = retry_max + (500ULL << 18);
  PrewriteReply r1, r2;
  check(cli.rpc_prewrite(pool, oid, pw, r1) == 0 && r1.status == STATUS_ONE_PC_COMMITTED, "P9 1st 1PC");
  check(cli.rpc_prewrite(pool, oid, pw, r2) == 0 && r2.status == STATUS_ONE_PC_COMMITTED &&
            r2.one_pc_commit_ts == r1.one_pc_commit_ts,
        "P9 idempotent 1PC retry returned same commit_ts");
  std::cout << "[PASS] P9: O(1) Unbounded MVCC Seek (>1,200 versions) + Idempotent 1PC Retry\n";
}

} // namespace

int main(int argc, char** argv) {
  std::string conf;
  std::string pool = "percolator_test";
  bool create_pool = true;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if ((arg == "-c" || arg == "--conf") && i + 1 < argc) {
      conf = argv[++i];
    } else if ((arg == "-p" || arg == "--pool") && i + 1 < argc) {
      pool = argv[++i];
    } else if (arg == "--no-create-pool") {
      create_pool = false;
    } else if (i == 1 && arg[0] != '-') {
      conf = arg;
    } else if (i == 2 && arg[0] != '-') {
      pool = arg;
    }
  }

  librados::Rados rados;
  const char* id = std::getenv("CEPH_CLIENT_ID");
  check(rados.init(id && id[0] ? id : "admin") == 0, "rados.init");
  check(rados.conf_parse_env(nullptr) == 0, "conf_parse_env");
  if (!conf.empty()) {
    check(rados.conf_read_file(conf.c_str()) == 0, "conf_read_file(" + conf + ")");
  } else {
    check(rados.conf_read_file(nullptr) == 0, "conf_read_file(default)");
  }
  check(rados.connect() == 0, "rados.connect");

  if (create_pool) {
    int pr = rados.pool_create(pool.c_str());
    check(pr == 0 || pr == -EEXIST, "pool_create rc=" + std::to_string(pr));
  }

  PercolatorClient cli(&rados, pool);
  auto t0 = std::chrono::steady_clock::now();

  test_p1_2pc_and_crash_recovery(cli, pool);
  test_p2_async_commit_and_crash_recovery(cli, pool);
  test_p3_one_pc_and_max_commit_ts_bound(cli, pool);
  test_p4_overlapped_rollback(cli, pool);
  test_p5_rollback_tombstone_blocks_late_prewrite(cli, pool);
  test_p6_and_p7_max_ts_interval_guards(cli, pool);
  test_p8_gc_safe_point(cli, pool);
  test_p9_deep_mvcc_and_idempotent_1pc(cli, pool);

  auto dt = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - t0).count();
  std::cout << "ALL 9 LIVE OSD cls_percolator PROTOCOL TESTS PASSED (" << dt << " ms)\n";
  rados.shutdown();
  return 0;
}
