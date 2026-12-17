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

#include <list>
#include <string>
#include "include/encoding.h"

namespace ceph { class Formatter; }

namespace rgwrados::groups {

// Historical cls_user_account_resource metadata kept for ceph-dencoder corpus
// compatibility; live account-group indexing is handled by Percolator.
struct resource_metadata {
  std::string group_id;

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(group_id, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(group_id, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<resource_metadata> generate_test_instances();
};
WRITE_CLASS_ENCODER(resource_metadata);

} // namespace rgwrados::groups
