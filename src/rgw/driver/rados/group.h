// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <map>
#include <memory>
#include <string>
#include <string_view>
#include "include/buffer_fwd.h"
#include "common/ceph_time.h"

class DoutPrefixProvider;
struct RGWGroupInfo;
class RGWMetadataHandler;
class RGWObjVersionTracker;
class RGWRados;

namespace rgwrados::group {

/// Group metadata handler factory
auto create_metadata_handler(RGWRados* store)
    -> std::unique_ptr<RGWMetadataHandler>;

/// Read group info by id
int read(const DoutPrefixProvider* dpp,
         RGWRados& store,
         std::string_view id,
         RGWGroupInfo& info,
         std::map<std::string, ceph::buffer::list>& attrs,
         ceph::real_time& mtime,
         RGWObjVersionTracker& objv);

/// Read group info by name
int read_by_name(const DoutPrefixProvider* dpp,
                 RGWRados& store,
                 std::string_view account_id,
                 std::string_view name,
                 RGWGroupInfo& info,
                 std::map<std::string, ceph::buffer::list>& attrs,
                 RGWObjVersionTracker& objv);

/// Write group info and update name & account indices atomically
int write(const DoutPrefixProvider* dpp,
          RGWRados& store,
          const RGWGroupInfo& info,
          const RGWGroupInfo* old_info,
          const std::map<std::string, ceph::buffer::list>& attrs,
          ceph::real_time mtime,
          bool exclusive,
          RGWObjVersionTracker& objv);

/// Remove group info and name & account indices atomically
int remove(const DoutPrefixProvider* dpp,
           RGWRados& store,
           const RGWGroupInfo& info,
           RGWObjVersionTracker& objv);

} // namespace rgwrados::group
