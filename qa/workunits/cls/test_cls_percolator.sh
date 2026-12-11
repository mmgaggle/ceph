#!/usr/bin/env bash
set -ex

POOL_REP="${PERCOLATOR_TEST_POOL:-percolator_test_rep}"
POOL_EC="${PERCOLATOR_TEST_EC_POOL:-percolator_test_ec21}"
EC_PROFILE="${PERCOLATOR_EC_PROFILE:-percolator_ec21}"

# 1. Replicated pool
ceph osd pool create "${POOL_REP}" 32 32 replicated || true
ceph osd pool application enable "${POOL_REP}" rados --yes-i-really-mean-it || true
ceph_test_cls_percolator --pool "${POOL_REP}" --no-create-pool

# 2. 2+1 Erasure-Coded pool with EC OMAP support (allow_ec_overwrites + allow_ec_optimizations)
ceph osd erasure-code-profile set "${EC_PROFILE}" k=2 m=1 crush-failure-domain=osd --force
ceph osd pool create "${POOL_EC}" 32 32 erasure "${EC_PROFILE}" || true
ceph osd pool set "${POOL_EC}" allow_ec_overwrites true
ceph osd pool set "${POOL_EC}" allow_ec_optimizations true
ceph osd pool application enable "${POOL_EC}" rados --yes-i-really-mean-it || true
ceph osd pool get "${POOL_EC}" supports_omap | grep -q "true"
ceph_test_cls_percolator --pool "${POOL_EC}" --no-create-pool

exit 0
