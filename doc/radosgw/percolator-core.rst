.. _rgw-percolator-core:

================================================
 RGW Embedded TSO and Shared Percolator Runtime
================================================

Ceph Object Gateway (RGW) embeds a :ref:`librados-tso <librados-tso>` server
and a shared :ref:`librados-percolator <librados-percolator>` client inside
``RGWRados`` (``rgw::percolator::Core``). This removes the need to deploy a
separate ``ceph-tso`` daemon on RGW clusters while remaining interoperable with
dedicated ``ceph-tso`` deployments.

Overview
========

When ``rgw_percolator_tso_embed`` is enabled (default ``true`` in ``radosgw``,
``false`` in ``radosgw-admin``):

* **Zero extra daemons:** Each ``radosgw`` daemon starts an in-process
  ``rados::tso::Server`` participating in ``TSOMonitor`` leader election for
  ``rgw_percolator_tso_domain``.
* **Zero-socket leader fast path:** ``RGWRados`` wires its embedded
  ``rados::tso::Server*`` into ``rados::tso::ClientConfig::local_server``,
  serving timestamp allocations on the active leader gateway directly from
  in-process atomics without a socket hop.
* **Co-located HA without port conflicts:** Binding defaults to ``0.0.0.0:0``
  (auto-resolved to the daemon's ``librados`` IP + an OS-assigned ephemeral
  port), allowing multiple ``radosgw`` daemons on the same host to elect an
  active leader and standbys automatically.
* **Bounded fleet beacon rate:** Once a domain already has an active leader and
  at least ``rgw_percolator_tso_max_standbys`` standbys (default ``3``),
  additional ``radosgw`` daemons skip starting redundant embedded TSO servers
  and operate purely as TSO clients.
* **Cold-start ``radosgw-admin`` fallback:** When ``radosgw-admin`` runs while
  no ``radosgw`` or standalone ``ceph-tso`` leader is active and
  ``rgw_percolator_tso_admin_fallback`` is ``true``, it starts an ephemeral
  local TSO server and gracefully yields its lease on exit (skipping quarantine
  for the next leader).
* **Dedicated ``ceph-tso`` coexistence:** Operators who prefer standalone
  ``ceph-tso`` daemons can set ``rgw_percolator_tso_embed = false``.

Capabilities
============

``mon 'allow profile rgw'`` includes ``tso rw`` and ``tso keepalive`` grants in
``MonCap`` alongside ``mon r``, allowing gateways using the standard RGW
profile (as well as ``cephadm``'s default ``mon 'allow *'``) to host embedded
TSO leadership without manual capability edits.

Configuration Options
=====================

.. confval:: rgw_percolator_tso_domain
.. confval:: rgw_percolator_pool
.. confval:: rgw_percolator_lock_ttl_ms
.. confval:: rgw_percolator_tso_failover_timeout_ms
.. confval:: rgw_percolator_tso_transport
.. confval:: rgw_percolator_tso_embed
.. confval:: rgw_percolator_tso_bind_addr
.. confval:: rgw_percolator_tso_advertise_addr
.. confval:: rgw_percolator_tso_eligible
.. confval:: rgw_percolator_tso_max_standbys
.. confval:: rgw_percolator_tso_udp_threads
.. confval:: rgw_percolator_tso_admin_fallback

Diagnostics & Testing
=====================

* Admin socket commands on ``radosgw``:
  ``ceph --admin-daemon <rgw.asok> percolator status`` and
  ``ceph --admin-daemon <rgw.asok> percolator ping``.
* CLI diagnostics:
  ``radosgw-admin percolator status`` and ``radosgw-admin percolator ping``.
* Live workunit (``qa/workunits/rgw/test_rgw_percolator_core.py``): verifies
  embedded single-RGW leadership with ``local_allocs``, co-located 2-RGW
  ephemeral-port HA, ``SIGKILL`` leader failover between gateways, standby cap
  enforcement, and cold-start ``radosgw-admin`` fallback with graceful yield
  using zero external ``ceph-tso`` daemons.
