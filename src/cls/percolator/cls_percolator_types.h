// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_PERCOLATOR_TYPES_H
#define CEPH_CLS_PERCOLATOR_TYPES_H

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/rados/cls_traits.hpp"

namespace cls::percolator {

enum LockType : uint8_t {
  LOCK_NONE = 0,
  LOCK_PUT = 1,
  LOCK_DELETE = 2,
  LOCK_ONLY = 3,
};

enum WriteType : uint8_t {
  WRITE_NONE = 0,
  WRITE_PUT = 1,
  WRITE_DELETE = 2,
  WRITE_ROLLBACK = 3,
};

enum AssertMode : uint8_t {
  ASSERT_NONE = 0,
  ASSERT_NOT_EXISTS = 1,
  ASSERT_EXISTS = 2,
};

enum Status : uint8_t {
  STATUS_OK = 0,
  STATUS_LOCKED = 1,
  STATUS_WRITE_CONFLICT = 2,
  STATUS_ALREADY_EXISTS = 3,
  STATUS_NOT_EXISTS = 4,
  STATUS_ROLLBACK_EXISTS = 5,
  STATUS_ONE_PC_COMMITTED = 6,
  STATUS_ALREADY_COMMITTED = 7,
  STATUS_ROLLED_BACK = 8,
  STATUS_LOCK_NOT_FOUND = 9,
  STATUS_FOUND = 10,
  STATUS_NOT_FOUND = 11,
  STATUS_COMMITTED = 12,
  STATUS_MISSING = 13,
  STATUS_NON_ASYNC_LOCK = 14,
  STATUS_EPOCH_MISMATCH = 15,
};

struct KeyRef {
  std::string pool;
  std::string oid;
  std::string key;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(pool, bl);
    encode(oid, bl);
    encode(key, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(pool, bl);
    decode(oid, bl);
    decode(key, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(KeyRef)

struct LockRecord {
  KeyRef primary;
  uint64_t start_ts = 0;
  uint64_t ttl_ms = 3000;
  uint64_t created_ms = 0;
  uint8_t lock_type = LOCK_NONE;
  uint64_t min_commit_ts = 0;
  bool use_async_commit = false;
  std::vector<KeyRef> secondaries;
  bool has_short_value = false;
  ceph::bufferlist short_value;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(primary, bl);
    encode(start_ts, bl);
    encode(ttl_ms, bl);
    encode(created_ms, bl);
    encode(lock_type, bl);
    encode(min_commit_ts, bl);
    encode(use_async_commit, bl);
    encode(secondaries, bl);
    encode(has_short_value, bl);
    encode(short_value, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(primary, bl);
    decode(start_ts, bl);
    decode(ttl_ms, bl);
    decode(created_ms, bl);
    decode(lock_type, bl);
    decode(min_commit_ts, bl);
    decode(use_async_commit, bl);
    decode(secondaries, bl);
    decode(has_short_value, bl);
    decode(short_value, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(LockRecord)

struct WriteRecord {
  uint8_t write_type = WRITE_NONE;
  uint64_t start_ts = 0;
  bool overlapped_rollback = false;
  bool has_short_value = false;
  ceph::bufferlist short_value;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(write_type, bl);
    encode(start_ts, bl);
    encode(overlapped_rollback, bl);
    encode(has_short_value, bl);
    encode(short_value, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(write_type, bl);
    decode(start_ts, bl);
    decode(overlapped_rollback, bl);
    decode(has_short_value, bl);
    decode(short_value, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(WriteRecord)

// ---- RPC 1: tso_alloc ----
struct TsoAllocOp {
  uint32_t batch_size = 1;
  uint64_t min_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(batch_size, bl);
    encode(min_ts, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(batch_size, bl);
    decode(min_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(TsoAllocOp)

struct TsoAllocReply {
  uint64_t base_ts = 0;
  uint32_t count = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(base_ts, bl);
    encode(count, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(base_ts, bl);
    decode(count, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(TsoAllocReply)

// ---- RPC 2: sync_max_ts (Concurrency Manager & PG interval sync) ----
struct SyncMaxTsOp {
  uint64_t new_max_ts = 0;
  bool reset_to_zero = false;       // test toggle to simulate unsynced failover
  uint32_t expected_pg_seed = 0;    // when expected_interval > 0, must match live PG
  uint32_t expected_interval = 0;   // same_interval_since observed before alloc_ts()

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(new_max_ts, bl);
    encode(reset_to_zero, bl);
    encode(expected_pg_seed, bl);
    encode(expected_interval, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(new_max_ts, bl);
    decode(reset_to_zero, bl);
    if (struct_v >= 2) {
      decode(expected_pg_seed, bl);
      decode(expected_interval, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(SyncMaxTsOp)

struct SyncMaxTsReply {
  uint64_t current_max_ts = 0;
  uint8_t status = STATUS_OK;
  uint32_t pg_seed = 0;
  uint32_t interval = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(current_max_ts, bl);
    encode(status, bl);
    encode(pg_seed, bl);
    encode(interval, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(current_max_ts, bl);
    if (struct_v >= 2) {
      decode(status, bl);
      decode(pg_seed, bl);
      decode(interval, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(SyncMaxTsReply)

// ---- RPC 3: prewrite (supports 2PC, TiKV Async Commit, and 1PC) ----
struct PrewriteMutation {
  std::string key;
  uint8_t lock_type = LOCK_PUT;
  uint8_t assert_mode = ASSERT_NONE;
  ceph::bufferlist value;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(lock_type, bl);
    encode(assert_mode, bl);
    encode(value, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(lock_type, bl);
    decode(assert_mode, bl);
    decode(value, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PrewriteMutation)

struct PrewriteOp {
  std::vector<PrewriteMutation> mutations;
  KeyRef primary;
  uint64_t start_ts = 0;
  uint64_t ttl_ms = 3000;
  bool use_async_commit = false;
  bool try_one_pc = false;
  uint64_t min_commit_ts = 0;
  uint64_t max_commit_ts = 0;
  std::vector<KeyRef> secondaries;
  bool allow_zero_max_ts_bug = false; // negative-control test toggle

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(mutations, bl);
    encode(primary, bl);
    encode(start_ts, bl);
    encode(ttl_ms, bl);
    encode(use_async_commit, bl);
    encode(try_one_pc, bl);
    encode(min_commit_ts, bl);
    encode(max_commit_ts, bl);
    encode(secondaries, bl);
    encode(allow_zero_max_ts_bug, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(mutations, bl);
    decode(primary, bl);
    decode(start_ts, bl);
    decode(ttl_ms, bl);
    decode(use_async_commit, bl);
    decode(try_one_pc, bl);
    decode(min_commit_ts, bl);
    decode(max_commit_ts, bl);
    decode(secondaries, bl);
    decode(allow_zero_max_ts_bug, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PrewriteOp)

struct PrewriteReply {
  uint8_t status = STATUS_OK;
  uint64_t min_commit_ts = 0;
  uint64_t one_pc_commit_ts = 0;
  bool fell_back_2pc = false;
  std::string conflict_key;
  LockRecord blocking_lock;
  uint32_t cur_pg_seed = 0;
  uint32_t cur_interval = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(status, bl);
    encode(min_commit_ts, bl);
    encode(one_pc_commit_ts, bl);
    encode(fell_back_2pc, bl);
    encode(conflict_key, bl);
    encode(blocking_lock, bl);
    encode(cur_pg_seed, bl);
    encode(cur_interval, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(status, bl);
    decode(min_commit_ts, bl);
    decode(one_pc_commit_ts, bl);
    decode(fell_back_2pc, bl);
    decode(conflict_key, bl);
    decode(blocking_lock, bl);
    if (struct_v >= 2) {
      decode(cur_pg_seed, bl);
      decode(cur_interval, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PrewriteReply)

// ---- RPC 4: commit ----
struct CommitOp {
  std::vector<std::string> keys;
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(keys, bl);
    encode(start_ts, bl);
    encode(commit_ts, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(keys, bl);
    decode(start_ts, bl);
    decode(commit_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(CommitOp)

struct CommitReply {
  uint8_t status = STATUS_OK;
  uint64_t commit_ts = 0;
  std::string failed_key;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    encode(commit_ts, bl);
    encode(failed_key, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    decode(commit_ts, bl);
    decode(failed_key, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(CommitReply)

// ---- RPC 5: rollback ----
struct RollbackOp {
  std::vector<std::string> keys;
  uint64_t start_ts = 0;
  bool skip_tombstone_bug = false;      // negative-control test toggle
  bool clobber_overlapped_bug = false;  // negative-control test toggle

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(keys, bl);
    encode(start_ts, bl);
    encode(skip_tombstone_bug, bl);
    encode(clobber_overlapped_bug, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(keys, bl);
    decode(start_ts, bl);
    decode(skip_tombstone_bug, bl);
    decode(clobber_overlapped_bug, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(RollbackOp)

struct RollbackReply {
  uint8_t status = STATUS_OK;
  uint64_t existing_commit_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    encode(existing_commit_ts, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    decode(existing_commit_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(RollbackReply)

// ---- RPC 6: get (Snapshot Isolation read) ----
struct GetOp {
  std::string key;
  uint64_t read_ts = 0;
  bool skip_max_ts_update_bug = false; // negative-control test toggle

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(read_ts, bl);
    encode(skip_max_ts_update_bug, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(read_ts, bl);
    decode(skip_max_ts_update_bug, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(GetOp)

struct GetReply {
  uint8_t status = STATUS_NOT_FOUND;
  uint64_t commit_ts = 0;
  ceph::bufferlist value;
  LockRecord blocking_lock;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    encode(commit_ts, bl);
    encode(value, bl);
    encode(blocking_lock, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    decode(commit_ts, bl);
    decode(value, bl);
    decode(blocking_lock, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(GetReply)

// ---- RPC 7: scan (Snapshot Isolation prefix scan) ----
struct ScanOp {
  std::string prefix;
  uint64_t read_ts = 0;
  uint32_t max_items = 1000;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(prefix, bl);
    encode(read_ts, bl);
    encode(max_items, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(prefix, bl);
    decode(read_ts, bl);
    decode(max_items, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(ScanOp)

struct ScanReply {
  uint8_t status = STATUS_OK;
  std::map<std::string, ceph::bufferlist> items;
  std::string locked_key;
  LockRecord blocking_lock;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    encode(items, bl);
    encode(locked_key, bl);
    encode(blocking_lock, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    decode(items, bl);
    decode(locked_key, bl);
    decode(blocking_lock, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(ScanReply)

// ---- RPC 8: check_txn_status ----
struct CheckTxnStatusOp {
  std::string key;
  uint64_t start_ts = 0;
  uint64_t caller_start_ts = 0;
  bool force_rollback_if_expired = true;
  bool rollback_if_not_exist = true;
  bool fallback_2pc = false; // set true after secondary returned STATUS_NON_ASYNC_LOCK

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(key, bl);
    encode(start_ts, bl);
    encode(caller_start_ts, bl);
    encode(force_rollback_if_expired, bl);
    encode(rollback_if_not_exist, bl);
    encode(fallback_2pc, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(key, bl);
    decode(start_ts, bl);
    decode(caller_start_ts, bl);
    decode(force_rollback_if_expired, bl);
    decode(rollback_if_not_exist, bl);
    if (struct_v >= 2) {
      decode(fallback_2pc, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(CheckTxnStatusOp)

struct CheckTxnStatusReply {
  uint8_t status = STATUS_NOT_FOUND;
  uint64_t commit_ts = 0;
  uint64_t lock_ttl_ms = 0;
  uint64_t min_commit_ts = 0;
  LockRecord lock;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    encode(commit_ts, bl);
    encode(lock_ttl_ms, bl);
    encode(min_commit_ts, bl);
    encode(lock, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    decode(commit_ts, bl);
    decode(lock_ttl_ms, bl);
    decode(min_commit_ts, bl);
    decode(lock, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(CheckTxnStatusReply)

// ---- RPC 9: check_secondary_locks ----
struct CheckSecondaryLocksOp {
  std::string key;
  uint64_t start_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(start_ts, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(start_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(CheckSecondaryLocksOp)

struct CheckSecondaryLocksReply {
  uint8_t status = STATUS_MISSING;
  uint64_t commit_ts = 0;
  uint64_t min_commit_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    encode(commit_ts, bl);
    encode(min_commit_ts, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    decode(commit_ts, bl);
    decode(min_commit_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(CheckSecondaryLocksReply)

// ---- RPC 10: resolve_lock ----
struct ResolveLockOp {
  std::string key;
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0; // 0 => rollback, >0 => commit

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(start_ts, bl);
    encode(commit_ts, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(start_ts, bl);
    decode(commit_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(ResolveLockOp)

struct ResolveLockReply {
  uint8_t status = STATUS_OK;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(ResolveLockReply)

// ---- RPC 11: gc ----
struct GcOp {
  std::string key;
  uint64_t safe_point = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(safe_point, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(safe_point, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(GcOp)

struct GcReply {
  uint32_t removed_writes = 0;
  uint32_t removed_data = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(removed_writes, bl);
    encode(removed_data, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(removed_writes, bl);
    decode(removed_data, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(GcReply)

struct ClassId {
  static constexpr auto name = "percolator";
};

namespace method {
constexpr auto tso_alloc             = ClsMethod<RdWrTag, ClassId>("tso_alloc");
constexpr auto sync_max_ts           = ClsMethod<RdWrTag, ClassId>("sync_max_ts");
constexpr auto prewrite              = ClsMethod<RdWrTag, ClassId>("prewrite");
constexpr auto commit                = ClsMethod<RdWrTag, ClassId>("commit");
constexpr auto rollback              = ClsMethod<RdWrTag, ClassId>("rollback");
constexpr auto get                   = ClsMethod<RdTag,   ClassId>("get");
constexpr auto scan                  = ClsMethod<RdTag,   ClassId>("scan");
constexpr auto check_txn_status      = ClsMethod<RdWrTag, ClassId>("check_txn_status");
constexpr auto check_secondary_locks = ClsMethod<RdWrTag, ClassId>("check_secondary_locks");
constexpr auto resolve_lock          = ClsMethod<RdWrTag, ClassId>("resolve_lock");
constexpr auto gc                    = ClsMethod<RdWrTag, ClassId>("gc");
} // namespace method

} // namespace cls::percolator

#endif // CEPH_CLS_PERCOLATOR_TYPES_H
