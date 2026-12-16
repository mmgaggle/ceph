.. _rgw-percolator-iam-groups:

=====================================
 Percolator-Backed Atomic IAM Groups
=====================================

Ceph Object Gateway (RGW) can optionally coordinate IAM Group CRUD, per-account
group limits, user-group membership transitions, metadata-sync name swaps, and
linearizable reads with multi-object ACID transactions powered by
:ref:`librados-percolator <librados-percolator>` (``cls_percolator``) and
:ref:`librados-tso <librados-tso>` (``ceph-tso`` / ``TSOMonitor``).

Overview & Problem Statement
============================

Without multi-object ACID transactions, RGW stores IAM group metadata,
case-insensitive group name indexes, per-account group lists, and group member
lists across separate RADOS objects and ``cls_user`` indexes. Under concurrent
requests or multisite metadata sync, this non-atomic layout is susceptible to
several correctness races:

* **Concurrent same-name ``CreateGroup`` / ``UpdateGroup``:** two requests
  creating or renaming groups to the same case-insensitive name can both pass
  the initial existence check, creating duplicate or orphaned group objects.
* **Per-account ``max_groups`` enforcement:** checking ``count_account_groups``
  and then writing the group object is non-atomic, allowing concurrent
  ``CreateGroup`` calls to exceed the account's configured ``max_groups`` limit.
* **``AddUserToGroup`` vs ``DeleteGroup``:** ``DeleteGroup`` checks whether the
  group has members and then deletes the group object in separate operations; a
  concurrent ``AddUserToGroup`` can add a user to a group that is simultaneously
  deleted, leaving dangling membership references.
* **User renames while in a group:** keying group member lists by mutable
  ``display_name`` leaves stale entries after ``UpdateUser`` renames; a renamed
  and deleted member can leave an orphan entry that breaks ``DeleteGroup``
  emptiness checks or hides remaining live members.
* **Case-only renames & out-of-order metadata-sync name swaps
  (PRs #72948, #74117):** renaming a group only by case (e.g., ``Devs`` to
  ``devs``) or replicating an out-of-order swap (``G1: alpha -> beta``,
  ``G2: beta -> alpha``) can self-delete or clobber another group's active name
  index.
* **Stale metadata cache reads (PR #71143):** dropped cache invalidation
  notifications between RGW daemons or ``radosgw-admin`` CLI mutations can
  cause gateways to serve stale cached group metadata.

Enabling ``rgw_percolator_iam_groups`` executes group metadata, name index,
account group counter/index, and membership updates inside linearizable
Percolator transactions over ``cls_percolator`` and ``librados-tso``.

Data Model & Safety Properties
==============================

When ``rgw_percolator_iam_groups`` is enabled, RGW stores IAM Group state in
the Percolator coordination pool (the zone's ``control_pool`` by default, or
``rgw_percolator_pool``) across four object families:

* ``perc.group.info.<group_id>``: key ``"info"`` holds an encoded
  ``PercolatorGroupRecord`` containing the serialized ``RGWGroupInfo``, group
  attributes (inline and managed policies), and a monotonically incremented
  ``membership_ver`` counter.
* ``perc.group.name.<account_id>.<lower_name>``: key ``"id"`` maps the
  lowercased group name to its owning ``group_id`` for case-insensitive
  uniqueness and lookup.
* ``perc.acct.groups.<account_id>``: keys ``"item:<lower_name>"`` map each
  group name in the account to its ``group_id`` for ordered ``ListGroups``
  pagination, and key ``"meta:count"`` maintains the exact atomic group count
  for ``max_groups`` enforcement.
* ``perc.group.members.<group_id>``: keys ``"u:<user_id>"`` record group
  members keyed by immutable ``user_id`` (never mutable ``display_name``).

Key guarantees:

1. **Atomic Creation, Case-Insensitive Uniqueness & Account Limits:**
   ``CreateGroup`` atomically writes ``perc.group.info.<gid>``
   (``AssertMode::NOT_EXISTS``), ``perc.group.name.<acct>.<lower>``
   (``AssertMode::NOT_EXISTS``), ``perc.acct.groups.<acct>``
   (``item:<lower>`` and ``meta:count``) in a single multi-object transaction.
   Concurrent same-name creations serialize to strictly one winner (others
   receive ``409 EntityAlreadyExists``), and concurrent creations against
   ``max_groups`` never exceed the configured limit (returning
   ``409 LimitExceeded``). ``DeleteGroup`` atomically decrements
   ``meta:count`` to free the slot.
2. **Atomic Membership & ``DeleteGroup`` Mutual Exclusion:**
   ``AddUserToGroup`` and ``RemoveUserFromGroup`` atomically update
   ``perc.group.members.<gid>`` and increment ``membership_ver`` on
   ``perc.group.info.<gid>`` (with ``AssertMode::EXISTS``). ``DeleteGroup``
   scans ``perc.group.members.<gid>`` and deletes ``perc.group.info.<gid>``
   inside the same transaction; any concurrent membership or policy mutation
   triggers a strict write-write conflict on ``perc.group.info.<gid>`` so
   ``DeleteGroup`` can never delete a non-empty group (returning
   ``409 DeleteConflict``) and ``AddUserToGroup`` on a deleted group returns
   ``404 NoSuchEntity`` with zero dangling memberships.
3. **Rename-Safe Membership & User Deletion Cleanup:**
   Because ``perc.group.members.<gid>`` is keyed by immutable ``u:<user_id>``,
   renaming a user via ``UpdateUser`` never orphans group membership entries
   and never allows a renamed-and-deleted member to mask remaining live
   members. ``DeleteUser`` atomically unlinks ``u:<user_id>`` across all groups
   and bumps ``membership_ver``.
4. **Case-Only Renames & Atomic Metadata-Sync Name Swaps (#72948, #74117):**
   ``UpdateGroup`` detects case-insensitive ``same_lower_name`` transitions
   (such as ``Devs -> devs -> DEVS``) so the name index is preserved in place
   without self-deletion. For metadata-sync writes (``from_remote_zone`` or
   ``RGWMDLogSyncType::APPLY_ALWAYS``), ``group::write`` always reads the
   stored ``perc.group.info.<gid>`` record, verifies ownership of both
   ``perc.group.name`` and ``perc.acct.groups`` before deleting a group's
   previous name, and allows atomic name reassignment without deadlocking on
   ``-EEXIST``—while foreground ``CreateGroup`` and ``UpdateGroup`` continue to
   enforce strict ``409 EntityAlreadyExists``.
5. **Linearizable Version-Fresh Reads (#71143):**
   ``read``, ``read_by_name``, ``list_group_users``, ``count_account_groups``,
   and ``list_account_groups`` execute read-only Percolator snapshots via
   ``librados-tso`` ``alloc_read_ts()`` directly against the PG primary,
   bypassing stale ``sysobj`` caches, and populate
   ``objv.read_version = {"percolator", commit_ts}`` with strictly monotonic
   commit timestamps. ``verify_expected_version()`` allows metadata-sync
   callers to validate version freshness against expected versions.
6. **Fail-Closed Behavior:**
   When ``rgw_percolator_iam_groups`` is ``true``, RGW never silently bypasses
   Percolator if ``ceph-tso`` or the coordination pool is unavailable. Backend
   TSO and pool unavailability errors (including ``-ENOENT`` from an
   unregistered TSO domain or missing pool, ``-ETIMEDOUT``, ``-ECONNREFUSED``,
   ``-EHOSTUNREACH``, and ``-ENETUNREACH``) are mapped to
   ``-ERR_SERVICE_UNAVAILABLE`` (HTTP ``503 ServiceUnavailable``) so they never
   collide with logical ``404 NoSuchEntity`` responses.

Prerequisites
=============

1. Deploy at least one (two or more recommended for HA) :ref:`ceph-tso
   <librados-tso>` daemon in the configured ``rgw_percolator_tso_domain``
   (default ``"default"``).
2. Ensure ``cls_percolator`` is loaded on OSDs (enabled by default in
   ``osd_class_load_list`` and ``osd_class_default_list``).
3. Ensure the RGW and ``radosgw-admin`` client keyrings have MON read access
   (``mon 'allow r'``) for ``librados-tso`` leader discovery and read/write
   access on the Percolator coordination pool (the zone's ``control_pool`` by
   default, or ``rgw_percolator_pool``). Replicated pools work out of the box;
   erasure-coded pools require ``allow_ec_overwrites=true`` and
   ``allow_ec_optimizations=true`` (``supports_omap=true``).

Configuration Options
=====================

.. confval:: rgw_percolator_iam_groups
.. confval:: rgw_percolator_tso_domain
.. confval:: rgw_percolator_pool
.. confval:: rgw_percolator_lock_ttl_ms
.. confval:: rgw_percolator_tso_failover_timeout_ms
.. confval:: rgw_percolator_tso_transport

Enabling Percolator IAM Groups
------------------------------

Enable ``rgw_percolator_iam_groups`` across both ``radosgw`` daemons and
``radosgw-admin`` clients (for example via ``global`` or ``client`` config, or
in ``ceph.conf`` under ``[global]`` / ``[client]``):

.. code-block:: bash

   ceph config set global rgw_percolator_iam_groups true
   ceph config set global rgw_percolator_tso_domain default
   # Optional: dedicate a separate RADOS pool instead of the zone control_pool
   ceph config set global rgw_percolator_pool rgw.percolator

.. note::
   Setting ``rgw_percolator_iam_groups = true`` in ``[global]`` or ``[client]``
   (rather than only on a single ``client.rgw.*`` entity) ensures that
   ``radosgw-admin`` commands such as ``metadata get/put group:<id>`` and
   ``user rm`` share the same Percolator IAM Groups storage path as live
   ``radosgw`` gateways.

Rolling Upgrades
----------------

Percolator IAM Groups is upgrade-safe on clusters with existing legacy IAM
groups. When a group key has never been written in Percolator (``!found`` with
``commit_ts == 0``), reads, listings, membership updates, and deletes
transparently fall back to the legacy ``group_pool`` / ``cls_user`` objects,
and the first update migrates the group cleanly into Percolator. Once a group
is explicitly deleted in Percolator, its MVCC deletion tombstone
(``commit_ts > 0``) prevents stale fallback to any legacy object.

Testing
=======

* **Live Integration Workunit
  (``qa/workunits/rgw/test_rgw_percolator_iam_groups.py``):**
  Exercises IAM Group CRUD, case-insensitive uniqueness, ``ListGroups``
  pagination, inline policy ``DeleteConflict`` guards, concurrent same-name
  ``CreateGroup`` races, concurrent ``CreateGroup`` races against account
  ``max_groups`` limits and ``DeleteGroup`` slot reclamation, concurrent
  ``AddUserToGroup`` vs ``DeleteGroup`` barrier races, user rename and
  renamed-then-deleted member ``DeleteConflict`` preservation, case-only
  renames (``Devs -> devs -> DEVS``), concurrent foreground ``UpdateGroup``
  rename races, atomic out-of-order metadata-sync name swaps
  (``#72948``/``#74117``), and linearizable fresh reads across alternating
  HTTP and cache-disabled CLI mutations (``#71143``).
