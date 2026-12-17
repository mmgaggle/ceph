#!/usr/bin/env python3
"""
Live workunit verifying RGW's embedded TSO & shared Percolator core
(`rgw::percolator::Core`) with ZERO external `ceph-tso` daemons running.

Tests:
  T1: Single radosgw boots with embedded TSO enabled by default, elects itself
      as active TSOMonitor leader on an ephemeral port, and executes a 1PC
      `percolator ping` via the zero-socket in-process `local_allocs` fast path.
  T2: Second radosgw boots co-located on the same host with zero port
      configuration, joins the domain as standby on a distinct ephemeral port,
      and executes `percolator ping` via remote UDP RPC to the leader gateway.
  T3: SIGKILL the leader radosgw daemon -> standby radosgw automatically
      promotes to active TSO leader (epoch advances) and serves `percolator ping`
      via `local_allocs` with zero external ceph-tso daemons.
  T4: Stop ALL radosgw daemons -> cold-start `radosgw-admin percolator ping`
      activates ephemeral admin fallback TSO, completes a 1PC transaction, and
      gracefully yields on exit (`done=true`) so a newly started radosgw takes
      over immediately without quarantine delay.
  T5: Standby cap (`rgw_percolator_tso_max_standbys=1`): a third co-located
      radosgw skips starting a redundant embedded TSO server and still executes
      `percolator ping` as a pure client.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import time


def run_cmd(cmd, check=True):
    p = subprocess.run(cmd, capture_output=True, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={p.returncode}): {' '.join(cmd)}\n"
            f"stdout: {p.stdout}\nstderr: {p.stderr}"
        )
    return p


def daemon_asok(ceph_bin, asok, args):
    p = run_cmd([ceph_bin, "--admin-daemon", asok] + args)
    return json.loads(p.stdout)


def tso_status(ceph_bin, ceph_conf, domain="default"):
    p = run_cmd([ceph_bin, "-c", ceph_conf, "tso", "status", domain, "-f", "json"])
    return json.loads(p.stdout)


def wait_http(port, timeout=20.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        p = subprocess.run(
            ["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", f"http://127.0.0.1:{port}/"],
            capture_output=True, text=True,
        )
        if p.stdout.strip() in ("200", "403", "404"):
            return
        time.sleep(0.25)
    raise RuntimeError(f"radosgw on port {port} did not become ready within {timeout}s")


def start_rgw(rgw_bin, ceph_conf, name, port, asok, extra_args=None):
    if os.path.exists(asok):
        os.unlink(asok)
    cmd = [
        rgw_bin, "-c", ceph_conf, "-n", name,
        "--rgw-frontends", f"beast port={port}",
        "--admin-socket", asok,
        "-f",
    ] + (extra_args or [])
    log_path = f"/tmp/{name.replace('.', '_')}_{port}.out"
    lf = open(log_path, "wb")
    proc = subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT)
    wait_http(port)
    return proc, lf


def stop_proc(proc, sig=signal.SIGTERM):
    if proc is None:
        return
    if proc.poll() is None:
        proc.send_signal(sig)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def main():
    ap = argparse.ArgumentParser(description="Live test for RGW embedded TSO & Percolator core")
    ap.add_argument("--ceph-conf", default=os.environ.get("CEPH_CONF", "/cluster/ceph.conf"))
    ap.add_argument("--ceph-bin", default="ceph")
    ap.add_argument("--rgw-bin", default="radosgw")
    ap.add_argument("--rgw-admin-bin", default="radosgw-admin")
    ap.add_argument("--domain", default="default")
    args = ap.parse_args()

    procs = []
    files = []
    try:
        # Ensure clean slate: kill any running radosgw or ceph-tso
        subprocess.run(["pkill", "-9", "-f", "ceph-tso"], check=False)
        subprocess.run(["pkill", "-9", "-f", "radosgw "], check=False)
        time.sleep(1.0)

        # ---- T4 first (cold cluster: 0 radosgw, 0 ceph-tso) ----
        print("[T4-pre] Cold-start radosgw-admin percolator ping with ZERO radosgw / ZERO ceph-tso...")
        p = run_cmd([args.rgw_admin_bin, "-c", args.ceph_conf, "percolator", "ping"])
        res = json.loads(p.stdout)
        assert res["ok"] is True, res
        assert res["tso_admin_fallback_active"] is True, f"Expected admin fallback TSO, got {res}"
        assert res["commit_ts"] >= res["start_ts"] > 0, res
        assert res["local_allocs"] > 0, f"Expected zero-socket local_allocs > 0, got {res}"
        print(f"  PASS [T4-pre] cold-start admin fallback ping ok (epoch={res['last_epoch']}, local_allocs={res['local_allocs']})")

        # Verify clean yield left no active leader
        st_cold = tso_status(args.ceph_bin, args.ceph_conf, args.domain)
        assert st_cold.get("active_id", "") == "", f"Expected clean yield after admin exit, got {st_cold}"
        print("  PASS [T4-yield] admin fallback yielded cleanly on exit")

        # ---- T1: Single radosgw boots with embedded TSO ----
        print("[T1] Single radosgw boots with embedded TSO (default enabled, ephemeral port)...")
        asok1 = "/tmp/rgw_core_1.asok"
        p1, f1 = start_rgw(args.rgw_bin, args.ceph_conf, "client.rgw.1", 8011, asok1)
        procs.append(p1); files.append(f1)

        # Wait briefly for embedded TSO leadership & quarantine completion
        deadline = time.time() + 15.0
        st1 = None
        while time.time() < deadline:
            st1 = daemon_asok(args.ceph_bin, asok1, ["percolator", "status"])
            et = st1.get("embedded_tso", {})
            if et.get("is_active_leader") and et.get("quarantine_done"):
                break
            time.sleep(0.25)
        assert st1["tso_embedded_running"] is True, st1
        assert st1["embedded_tso"]["is_active_leader"] is True, st1
        addr1 = st1["embedded_tso"]["advertise_addr"]
        assert addr1 and not addr1.endswith(":0"), f"Expected resolved ephemeral port, got {addr1}"

        ping1 = daemon_asok(args.ceph_bin, asok1, ["percolator", "ping"])
        assert ping1["ok"] is True and ping1["local_allocs"] > 0 and ping1["remote_rpcs"] == 0, ping1
        ep1 = ping1["last_epoch"]
        print(f"  PASS [T1] rgw.1 active leader at {addr1} epoch={ep1}, local_allocs={ping1['local_allocs']}, remote_rpcs=0")

        # ---- T2: Second co-located radosgw joins as standby on distinct ephemeral port ----
        print("[T2] Second co-located radosgw joins as standby on distinct ephemeral port...")
        asok2 = "/tmp/rgw_core_2.asok"
        p2, f2 = start_rgw(args.rgw_bin, args.ceph_conf, "client.rgw.2", 8012, asok2)
        procs.append(p2); files.append(f2)
        time.sleep(1.5)

        st2 = daemon_asok(args.ceph_bin, asok2, ["percolator", "status"])
        assert st2["tso_embedded_running"] is True, st2
        assert st2["embedded_tso"]["is_active_leader"] is False, st2
        addr2 = st2["embedded_tso"]["advertise_addr"]
        assert addr2 and addr2 != addr1, f"Expected distinct ephemeral ports, got addr1={addr1} addr2={addr2}"

        ping2 = daemon_asok(args.ceph_bin, asok2, ["percolator", "ping"])
        assert ping2["ok"] is True and ping2["remote_rpcs"] > 0 and ping2["commit_ts"] > ping1["commit_ts"], ping2
        print(f"  PASS [T2] rgw.2 standby at {addr2} routed to {ping2['leader_addr']} (remote_rpcs={ping2['remote_rpcs']})")

        # Also verify radosgw-admin uses live rgw.1 leader (NOT admin fallback!)
        p_adm = run_cmd([args.rgw_admin_bin, "-c", args.ceph_conf, "percolator", "ping"])
        adm_res = json.loads(p_adm.stdout)
        assert adm_res["ok"] is True and adm_res["tso_admin_fallback_active"] is False and adm_res["remote_rpcs"] > 0, adm_res
        print(f"  PASS [T2-admin] radosgw-admin routed to live embedded leader {adm_res['leader_addr']} without spawning fallback")

        # ---- T5: Third radosgw respects rgw_percolator_tso_max_standbys=1 ----
        print("[T5] Third co-located radosgw skips redundant embedded TSO when max_standbys=1...")
        asok3 = "/tmp/rgw_core_3.asok"
        p3, f3 = start_rgw(
            args.rgw_bin, args.ceph_conf, "client.rgw.3", 8013, asok3,
            ["--rgw-percolator-tso-max-standbys=1"],
        )
        procs.append(p3); files.append(f3)

        st3 = daemon_asok(args.ceph_bin, asok3, ["percolator", "status"])
        assert st3["tso_embedded_running"] is False, f"Expected rgw.3 to skip embedded TSO, got {st3}"
        assert st3["tso_skipped_standby_cap"] is True, st3
        ping3 = daemon_asok(args.ceph_bin, asok3, ["percolator", "ping"])
        assert ping3["ok"] is True and ping3["remote_rpcs"] > 0, ping3
        print("  PASS [T5] rgw.3 skipped redundant embedded TSO (standby cap=1) and ran cleanly as TSO client")

        # ---- T3: SIGKILL leader rgw.1 -> standby rgw.2 promotes automatically ----
        print("[T3] SIGKILL active leader rgw.1 -> verify rgw.2 promotes and serves Percolator txns...")
        stop_proc(p1, sig=signal.SIGKILL)
        procs.remove(p1)

        deadline = time.time() + 20.0
        promoted = False
        while time.time() < deadline:
            st2_after = daemon_asok(args.ceph_bin, asok2, ["percolator", "status"])
            et2 = st2_after.get("embedded_tso", {})
            if et2.get("is_active_leader") and et2.get("active_epoch", 0) > ep1 and et2.get("quarantine_done"):
                promoted = True
                break
            time.sleep(0.3)
        assert promoted, f"Expected rgw.2 to promote after rgw.1 SIGKILL, got {st2_after}"

        ping2_after = daemon_asok(args.ceph_bin, asok2, ["percolator", "ping"])
        assert ping2_after["ok"] is True and ping2_after["local_allocs"] > 0 and ping2_after["last_epoch"] > ep1, ping2_after
        ping3_after = daemon_asok(args.ceph_bin, asok3, ["percolator", "ping"])
        assert ping3_after["ok"] is True and ping3_after["last_epoch"] == ping2_after["last_epoch"], ping3_after
        print(f"  PASS [T3] rgw.2 promoted to epoch={ping2_after['last_epoch']} (local_allocs={ping2_after['local_allocs']}); rgw.3 followed failover")

        print("ALL RGW EMBEDDED TSO & PERCOLATOR CORE TESTS PASSED!")
    finally:
        for pr in procs:
            stop_proc(pr, sig=signal.SIGTERM)
        for fh in files:
            try:
                fh.close()
            except Exception:
                pass


if __name__ == "__main__":
    main()
