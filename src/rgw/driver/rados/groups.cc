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

#include "groups.h"

#include "common/ceph_json.h"

namespace rgwrados::groups {

void resource_metadata::dump(ceph::Formatter* f) const
{
  encode_json("group_id", group_id, f);
}

std::list<resource_metadata> resource_metadata::generate_test_instances()
{
  std::list<resource_metadata> o;
  o.emplace_back();
  resource_metadata m;
  m.group_id = "id";
  o.push_back(std::move(m));
  return o;
}

} // namespace rgwrados::groups
