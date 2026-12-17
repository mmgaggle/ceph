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

#ifndef CEPH_RGW_PERCOLATOR_MPU_H
#define CEPH_RGW_PERCOLATOR_MPU_H

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "include/buffer.h"
#include "include/encoding.h"
#include "rgw_cksum.h"
#include "rgw_percolator_core.h"
#include "rgw_sal.h"

namespace rgw::percolator {

// Atomic Multipart Upload (MPU) state machine:
//   ABSENT     -> OPEN       (mpu_init)
//   OPEN       -> COMPLETING (mpu_begin_complete)
//   COMPLETING -> COMPLETED  (mpu_transition_complete, + atomic perc.s3.obj.* marker)
//   COMPLETING -> OPEN       (mpu_revert_completing, ONLY on definite pre-write rejection)
//   OPEN       -> ABORTED    (mpu_transition_abort / mpu_abort_unused)
//
// Terminal states COMPLETED and ABORTED are mutually exclusive and irreversible.
// COMPLETING durably fences AbortMultipartUpload and Lifecycle
// AbortIncompleteMultipartUpload before the target head object is written, and
// records the unique completion intent (tag, version_id, etag, selected part
// prefixes) so crash retries can verify the exact target head and recover
// forward to COMPLETED without ever creating duplicate versions or GCing live parts.
enum class MpuState : uint8_t {
  UNKNOWN = 0,
  OPEN = 1,
  COMPLETING = 2,
  COMPLETED = 3,
  ABORTED = 4,
};

std::string mpu_state_to_str(MpuState s);
MpuState mpu_state_from_str(std::string_view s);

// Deterministic Percolator RADOS object IDs (hashes >512 B or NUL keys via safe_oid).
inline std::string s3_mpu_oid(const std::string& bucket_id,
                              const std::string& upload_id) {
  return safe_oid("perc.s3.mpu." + bucket_id + ".", upload_id);
}

inline std::string s3_obj_oid(const std::string& bucket_id,
                              const std::string& oid) {
  return safe_oid("perc.s3.obj." + bucket_id + ".", oid);
}

struct MpuStateRecord {
  uint8_t state = static_cast<uint8_t>(MpuState::UNKNOWN);
  std::string bucket_id;
  std::string upload_id;
  std::string oid;
  std::string tag;           // RGW_ATTR_ID_TAG / RGW_ATTR_TAIL_TAG written on head
  std::string version_id;    // "" for unversioned, "null" or instance ID for versioned
  std::string etag;          // final multipart ETag ("<md5>-<nparts>")
  uint64_t size = 0;         // final object size (ofs)
  uint64_t accounted_size = 0;
  uint64_t created_ts = 0;
  uint64_t completing_ts = 0;
  uint64_t completed_ts = 0;
  bool head_canceled = false; // true when write_meta() returned 0 with meta.canceled == true
  std::optional<rgw::cksum::Cksum> cksum;

  // Compact representation of the exact part manifest prefixes selected by this
  // completion, used to reconstruct processed_prefixes safely on recovery so
  // cleanup_orphaned_parts() never touches committed parts.
  std::string default_part_prefix;
  std::vector<uint32_t> part_nums;
  std::map<uint32_t, std::string> override_part_prefixes;

  MpuState get_state() const { return static_cast<MpuState>(state); }
  void set_state(MpuState s) { state = static_cast<uint8_t>(s); }

  void populate_selected_prefixes(
      const rgw::sal::MultipartUpload::prefix_map_t& prefixes,
      const std::string& default_prefix);

  void extract_selected_prefixes(
      rgw::sal::MultipartUpload::prefix_map_t& out_prefixes) const;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(state, bl);
    encode(bucket_id, bl);
    encode(upload_id, bl);
    encode(oid, bl);
    encode(tag, bl);
    encode(version_id, bl);
    encode(etag, bl);
    encode(size, bl);
    encode(accounted_size, bl);
    encode(created_ts, bl);
    encode(completing_ts, bl);
    encode(completed_ts, bl);
    encode(head_canceled, bl);
    const bool has_cksum = cksum.has_value();
    encode(has_cksum, bl);
    if (has_cksum) {
      cksum->encode(bl);
    }
    encode(default_part_prefix, bl);
    encode(part_nums, bl);
    encode(override_part_prefixes, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(state, bl);
    decode(bucket_id, bl);
    decode(upload_id, bl);
    decode(oid, bl);
    decode(tag, bl);
    decode(version_id, bl);
    decode(etag, bl);
    decode(size, bl);
    decode(accounted_size, bl);
    decode(created_ts, bl);
    decode(completing_ts, bl);
    decode(completed_ts, bl);
    decode(head_canceled, bl);
    bool has_cksum = false;
    decode(has_cksum, bl);
    if (has_cksum) {
      rgw::cksum::Cksum c;
      c.decode(bl);
      cksum = std::move(c);
    } else {
      cksum.reset();
    }
    decode(default_part_prefix, bl);
    decode(part_nums, bl);
    decode(override_part_prefixes, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(MpuStateRecord)

// Completed head object marker stored atomically under perc.s3.obj.<bucket_id>.<oid>
// in the same multi-RADOS Percolator transaction as perc.s3.mpu.<bucket_id>.<upload_id>
// -> COMPLETED.
struct S3ObjMarkerRecord {
  bool exists = false;
  std::string upload_id;
  std::string tag;
  std::string version_id;
  std::string etag;
  uint64_t size = 0;
  uint64_t completed_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(exists, bl);
    encode(upload_id, bl);
    encode(tag, bl);
    encode(version_id, bl);
    encode(etag, bl);
    encode(size, bl);
    encode(completed_ts, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(exists, bl);
    decode(upload_id, bl);
    decode(tag, bl);
    decode(version_id, bl);
    decode(etag, bl);
    decode(size, bl);
    decode(completed_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(S3ObjMarkerRecord)

#ifdef WITH_RADOSGW_RADOS

// Read-only linearizable snapshot of perc.s3.mpu.<bucket_id>.<upload_id>.
int mpu_get_state(Core& core,
                  const std::string& bucket_id,
                  const std::string& upload_id,
                  MpuStateRecord& out_rec,
                  bool& out_found);

// Atomically initialize perc.s3.mpu.<bucket_id>.<upload_id> ABSENT -> OPEN.
// Returns -EEXIST if upload_id already exists in COMPLETING/COMPLETED/ABORTED.
int mpu_init(Core& core,
             const std::string& bucket_id,
             const std::string& upload_id,
             const std::string& oid);

// Best-effort cleanup of an OPEN record if .meta creation failed in init().
int mpu_abort_unused(Core& core,
                     const std::string& bucket_id,
                     const std::string& upload_id);

// Atomically guard BEFORE exposing the completed head object:
//   OPEN -> COMPLETING(intent)
// Returns:
//   0                   : transitioned to COMPLETING (Abort/LC are now blocked)
//   -ERR_NO_SUCH_UPLOAD : ABSENT or ABORTED (caller MUST NOT write head)
//   -EALREADY           : already COMPLETED (out_existing populated for idempotency)
//   -EBUSY              : already COMPLETING (out_existing populated for forward recovery)
//   < 0                 : backend/TSO error (mapped to -ERR_SERVICE_UNAVAILABLE)
int mpu_begin_complete(Core& core,
                       const MpuStateRecord& intent,
                       MpuStateRecord& out_existing);

// Revert COMPLETING -> OPEN ONLY when a definite pre-write or precondition
// rejection proved RADOS head was never mutated, and ONLY if cur.tag == tag.
int mpu_revert_completing(Core& core,
                          const std::string& bucket_id,
                          const std::string& upload_id,
                          const std::string& tag);

// Atomically finalize COMPLETING(tag) -> COMPLETED.
// When write_obj_marker is true, atomically writes perc.s3.obj.<bucket_id>.<oid>
// in the SAME multi-object Percolator transaction (TiKV Async Commit / 2PC).
int mpu_transition_complete(Core& core,
                            const MpuStateRecord& completed_rec,
                            bool write_obj_marker,
                            MpuStateRecord& out_existing);

// Atomically transition OPEN -> ABORTED.
// Returns:
//   0                   : atomically committed ABORTED (caller may safely GC parts & .meta)
//   -EALREADY           : already COMPLETED (out_existing populated; MUST NOT GC parts!)
//   -ERR_NO_SUCH_UPLOAD : ABSENT or already ABORTED (out_existing populated)
//   -EBUSY              : currently COMPLETING (out_existing populated; MUST NOT GC parts!)
//   < 0                 : backend/TSO error (MUST NOT GC parts!)
int mpu_transition_abort(Core& core,
                         const std::string& bucket_id,
                         const std::string& upload_id,
                         const std::string& oid,
                         MpuStateRecord& out_existing);

#endif // WITH_RADOSGW_RADOS

} // namespace rgw::percolator

#endif // CEPH_RGW_PERCOLATOR_MPU_H
