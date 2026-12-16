#!/usr/bin/env python3
"""
Live RGW IAM Groups over librados-percolator / librados-tso verification workunit.

Requires `rgw_percolator_iam_groups = true` enabled in Ceph configuration
(for both `radosgw` and `radosgw-admin`) and an active `ceph-tso` daemon in
`rgw_percolator_tso_domain`.

Tests:
  1. Group CRUD, case-insensitive uniqueness, case-only rename, inline policy
     DeleteConflict guard, and ListGroups pagination.
  2. Concurrent CreateGroup with identical name (strict uniqueness, #81348).
  3. Concurrent CreateGroup with distinct names against account max_groups limit
     (strict atomic limit enforcement & decrement on DeleteGroup, #81347/#81349).
  4. Concurrent AddUserToGroup vs DeleteGroup (strict WW-conflict on
     membership_ver — DeleteGroup never deletes a non-empty group, #81348/#81349).
  5. User rename while in group (direct rename + stale-member-hiding-live-user
     DeleteUser scenario) — DeleteGroup MUST still return DeleteConflict
     (#81350/#81351).
  6. Case-only group rename ('Devs' -> 'devs' -> 'DEVS'), concurrent foreground
     UpdateGroup rename race onto same target name, and atomic out-of-order
     metadata-sync name swap (#72948/#74117).
  7. Linearizable version-fresh reads for IAM Groups across rapid sequential
     mutations alternating HTTP UpdateGroup and cache-disabled CLI metadata put
     (zero stale cache observations, strictly monotonic commit_ts, #71143).

Usage:
  ./qa/workunits/rgw/test_rgw_percolator_iam_groups.py \
      [--endpoint http://127.0.0.1:8000] [--ceph-conf /path/to/ceph.conf]
"""

import argparse
import concurrent.futures
import json
import os
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request
import uuid
from typing import Dict, List, Optional, Tuple

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


POLICY_DOC = json.dumps({
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": "s3:ListBucket",
            "Resource": "*",
        }
    ],
})


def err_code(exc: ClientError) -> str:
    return exc.response.get("Error", {}).get("Code", "Unknown")


def detect_endpoint() -> str:
    for key in ("RGW_ENDPOINT", "AWS_ENDPOINT_URL", "S3_ENDPOINT"):
        val = os.environ.get(key)
        if val:
            return val.rstrip("/")
    host = os.environ.get("RGW_HOST", "127.0.0.1")
    for candidate in (f"http://{host}:8000", f"http://{host}:80"):
        try:
            with urllib.request.urlopen(candidate, timeout=2):
                return candidate
        except urllib.error.HTTPError:
            return candidate
        except Exception:
            continue
    return f"http://{host}:8000"


class RGWAdmin:
    def __init__(
        self,
        binary: str = "radosgw-admin",
        ceph_conf: str = "",
        keyring: str = "",
    ) -> None:
        self.binary = binary
        self.ceph_conf = ceph_conf
        self.keyring = keyring

    def _base_cmd(self, format_json: bool = True) -> List[str]:
        cmd = [self.binary]
        if self.ceph_conf:
            cmd += ["-c", self.ceph_conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        if format_json:
            cmd.append("--format=json")
        return cmd

    def run_raw(
        self,
        args: List[str],
        check: bool = True,
        format_json: bool = True,
    ) -> subprocess.CompletedProcess:
        cmd = self._base_cmd(format_json=format_json) + args
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"Command failed ({proc.returncode}): {' '.join(cmd)}\n"
                f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
            )
        return proc

    def run(self, args: List[str]) -> Dict:
        proc = self.run_raw(args, check=True, format_json=True)
        out = proc.stdout.strip()
        return json.loads(out) if out else {}

    def create_account(self, name: str, max_groups: Optional[int] = None) -> str:
        args = ["account", "create", "--account-name", name]
        if max_groups is not None:
            args += ["--max-groups", str(max_groups)]
        res = self.run(args)
        return res["id"]

    def modify_account(self, account_id: str, max_groups: int) -> None:
        self.run([
            "account", "modify",
            "--account-id", account_id,
            "--max-groups", str(max_groups),
        ])

    def create_account_root_user(self, account_id: str, uid: str) -> Tuple[str, str]:
        res = self.run([
            "user", "create",
            "--uid", uid,
            "--display-name", uid,
            "--account-id", account_id,
            "--account-root",
            "--gen-access-key",
            "--gen-secret",
        ])
        key = res["keys"][0]
        return key["access_key"], key["secret_key"]

    def remove_user_best_effort(self, uid: Optional[str]) -> None:
        if not uid:
            return
        self.run_raw(
            ["user", "rm", "--uid", uid, "--purge-data"],
            check=False,
            format_json=False,
        )

    def remove_account(self, account_id: str) -> None:
        self.run_raw(
            ["account", "rm", "--account-id", account_id, "--purge-data"],
            check=False,
            format_json=False,
        )

    def metadata_get(self, key: str) -> Dict:
        return self.run(["metadata", "get", key])

    def metadata_put(self, key: str, payload: Dict, extra_args: Optional[List[str]] = None) -> None:
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tf:
            json.dump(payload, tf)
            tf_path = tf.name
        try:
            args = ["metadata", "put", key, f"--infile={tf_path}"]
            if extra_args:
                args.extend(extra_args)
            self.run_raw(args, check=True, format_json=False)
        finally:
            os.unlink(tf_path)


def make_iam_client(endpoint: str, access_key: str, secret_key: str, region: str):
    cfg = Config(
        retries={"max_attempts": 1},
        max_pool_connections=64,
        connect_timeout=10,
        read_timeout=30,
    )
    return boto3.client(
        "iam",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=cfg,
    )


def list_all_groups(iam, path_prefix: Optional[str] = None, max_items: int = 100) -> List[Dict]:
    groups: List[Dict] = []
    marker: Optional[str] = None
    while True:
        kwargs: Dict = {"MaxItems": max_items}
        if path_prefix is not None:
            kwargs["PathPrefix"] = path_prefix
        if marker:
            kwargs["Marker"] = marker
        resp = iam.list_groups(**kwargs)
        groups.extend(resp.get("Groups", []))
        if not resp.get("IsTruncated"):
            break
        marker = resp["Marker"]
    return groups


def expect_client_error(fn, expected_codes: Tuple[str, ...], desc: str) -> str:
    try:
        fn()
    except ClientError as exc:
        code = err_code(exc)
        assert code in expected_codes, (
            f"{desc}: expected {expected_codes}, got {code}: {exc}"
        )
        return code
    raise AssertionError(f"{desc}: expected error {expected_codes}, but succeeded")


def run_concurrent(fn, items, max_workers: Optional[int] = None):
    workers = max_workers or len(items)
    barrier = threading.Barrier(len(items))

    def wrapped(item):
        barrier.wait()
        return fn(item)

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(wrapped, item) for item in items]
        return [f.result() for f in futs]


def test_group_crud_and_pagination(iam, prefix: str) -> None:
    print("[TEST 1] Group CRUD, case-insensitive uniqueness, rename, policy guard & pagination")
    gname = f"{prefix}-CrudGroup"
    created = iam.create_group(GroupName=gname, Path="/eng/")["Group"]
    assert created["GroupName"] == gname
    assert created["Path"] == "/eng/"
    gid = created["GroupId"]

    # Case-insensitive duplicate must fail with EntityAlreadyExists
    expect_client_error(
        lambda: iam.create_group(GroupName=gname.lower()),
        ("EntityAlreadyExists",),
        "case-insensitive duplicate CreateGroup",
    )

    # PathPrefix filtering
    eng_groups = list_all_groups(iam, path_prefix="/eng/")
    assert any(g["GroupId"] == gid for g in eng_groups), f"group {gid} missing from /eng/"
    other_groups = list_all_groups(iam, path_prefix="/other/")
    assert not any(g["GroupId"] == gid for g in other_groups)

    # Case-only rename + path update must succeed on the same group
    iam.update_group(GroupName=gname, NewGroupName=gname.lower(), NewPath="/dev/")
    got = iam.get_group(GroupName=gname.lower())["Group"]
    assert got["GroupId"] == gid
    assert got["GroupName"] == gname.lower()
    assert got["Path"] == "/dev/"

    # Rename to a distinct name
    renamed = f"{prefix}-RenamedGroup"
    iam.update_group(GroupName=gname.lower(), NewGroupName=renamed)
    expect_client_error(
        lambda: iam.get_group(GroupName=gname.lower()),
        ("NoSuchEntity",),
        "old name after UpdateGroup rename",
    )
    got2 = iam.get_group(GroupName=renamed)["Group"]
    assert got2["GroupId"] == gid

    # Inline policy prevents DeleteGroup until removed
    iam.put_group_policy(GroupName=renamed, PolicyName="p1", PolicyDocument=POLICY_DOC)
    pols = iam.list_group_policies(GroupName=renamed)["PolicyNames"]
    assert pols == ["p1"], f"unexpected policies: {pols}"
    expect_client_error(
        lambda: iam.delete_group(GroupName=renamed),
        ("DeleteConflict",),
        "DeleteGroup with inline policy attached",
    )
    iam.delete_group_policy(GroupName=renamed, PolicyName="p1")
    iam.delete_group(GroupName=renamed)
    expect_client_error(
        lambda: iam.get_group(GroupName=renamed),
        ("NoSuchEntity",),
        "GetGroup after DeleteGroup",
    )

    # Pagination across 3 groups with MaxItems=1
    page_names = [f"{prefix}-page-a", f"{prefix}-page-b", f"{prefix}-page-c"]
    for name in page_names:
        iam.create_group(GroupName=name, Path="/page/")
    listed = list_all_groups(iam, path_prefix="/page/", max_items=1)
    listed_names = sorted(g["GroupName"] for g in listed)
    assert listed_names == sorted(page_names), (
        f"paginated ListGroups mismatch: {listed_names} != {sorted(page_names)}"
    )
    for name in page_names:
        iam.delete_group(GroupName=name)
    print("  PASS")


def test_concurrent_same_name_uniqueness(iam, prefix: str, threads: int, rounds: int) -> None:
    print(f"[TEST 2] Concurrent CreateGroup same-name uniqueness ({rounds} rounds x {threads} threads, #81348)")
    for rnd in range(rounds):
        gname = f"{prefix}-same-{rnd}"
        barrier = threading.Barrier(threads)
        results: List[Tuple[str, Optional[str]]] = []
        lock = threading.Lock()

        def worker():
            barrier.wait()
            try:
                resp = iam.create_group(GroupName=gname)
                with lock:
                    results.append(("OK", resp["Group"]["GroupId"]))
            except ClientError as exc:
                with lock:
                    results.append((err_code(exc), None))

        workers = [threading.Thread(target=worker) for _ in range(threads)]
        for t in workers:
            t.start()
        for t in workers:
            t.join()

        ok_ids = [gid for status, gid in results if status == "OK"]
        dup_errs = [s for s, _ in results if s == "EntityAlreadyExists"]
        other_errs = [s for s, _ in results if s not in ("OK", "EntityAlreadyExists")]

        assert len(ok_ids) == 1, (
            f"round {rnd}: expected exactly 1 winner, got {len(ok_ids)} (results={results})"
        )
        assert not other_errs, f"round {rnd}: unexpected error codes: {other_errs}"
        assert len(dup_errs) == threads - 1

        got = iam.get_group(GroupName=gname)["Group"]
        assert got["GroupId"] == ok_ids[0]
        listed = [g for g in list_all_groups(iam) if g["GroupName"].lower() == gname.lower()]
        assert len(listed) == 1, f"duplicate entries in ListGroups: {listed}"

        iam.delete_group(GroupName=gname)
    print("  PASS")


def test_concurrent_account_group_limit(
    admin: RGWAdmin, endpoint: str, region: str, prefix: str, threads: int
) -> None:
    limit = 3
    print(f"[TEST 3] Concurrent CreateGroup account limit={limit} ({threads} threads, #81347/#81349)")
    acct_id = admin.create_account(f"{prefix}-lim-acct", max_groups=limit)
    root_uid = f"{prefix}-lim-root"
    try:
        ak, sk = admin.create_account_root_user(acct_id, root_uid)
        iam = make_iam_client(endpoint, ak, sk, region)

        barrier = threading.Barrier(threads)
        results: List[Tuple[str, str, Optional[str]]] = []
        lock = threading.Lock()

        def worker(idx: int):
            gname = f"{prefix}-lim-grp-{idx:02d}"
            barrier.wait()
            try:
                resp = iam.create_group(GroupName=gname)
                with lock:
                    results.append(("OK", gname, resp["Group"]["GroupId"]))
            except ClientError as exc:
                with lock:
                    results.append((err_code(exc), gname, None))

        workers = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
        for t in workers:
            t.start()
        for t in workers:
            t.join()

        winners = [(n, gid) for s, n, gid in results if s == "OK"]
        limit_errs = [s for s, _, _ in results if s == "LimitExceeded"]
        other_errs = [s for s, _, _ in results if s not in ("OK", "LimitExceeded")]

        assert len(winners) == limit, (
            f"expected exactly {limit} winners under max_groups={limit}, "
            f"got {len(winners)} (results={results})"
        )
        assert not other_errs, f"unexpected error codes: {other_errs}"
        assert len(limit_errs) == threads - limit

        listed = list_all_groups(iam)
        assert len(listed) == limit, (
            f"ListGroups count {len(listed)} != limit {limit}: {listed}"
        )
        assert {g["GroupId"] for g in listed} == {gid for _, gid in winners}

        # Deleting one group must atomically free one slot
        victim_name = winners[0][0]
        iam.delete_group(GroupName=victim_name)

        replacement = f"{prefix}-lim-replacement"
        iam.create_group(GroupName=replacement)
        expect_client_error(
            lambda: iam.create_group(GroupName=f"{prefix}-lim-overflow"),
            ("LimitExceeded",),
            "CreateGroup after refilling freed group slot",
        )
        assert len(list_all_groups(iam)) == limit
    finally:
        admin.remove_user_best_effort(root_uid)
        admin.remove_account(acct_id)
    print("  PASS")


def test_concurrent_add_user_vs_delete_group(iam, prefix: str, rounds: int) -> None:
    print(f"[TEST 4] Concurrent AddUserToGroup vs DeleteGroup ({rounds} rounds, #81348/#81349)")
    uname = f"{prefix}-race-user"
    iam.create_user(UserName=uname)
    add_wins = 0
    del_wins = 0
    try:
        for rnd in range(rounds):
            gname = f"{prefix}-race-grp-{rnd}"
            iam.create_group(GroupName=gname)

            barrier = threading.Barrier(2)
            out: Dict[str, str] = {}

            def do_add():
                barrier.wait()
                try:
                    iam.add_user_to_group(GroupName=gname, UserName=uname)
                    out["add"] = "OK"
                except ClientError as exc:
                    out["add"] = err_code(exc)

            def do_del():
                barrier.wait()
                try:
                    iam.delete_group(GroupName=gname)
                    out["del"] = "OK"
                except ClientError as exc:
                    out["del"] = err_code(exc)

            t1 = threading.Thread(target=do_add)
            t2 = threading.Thread(target=do_del)
            t1.start()
            t2.start()
            t1.join()
            t2.join()

            add_res = out["add"]
            del_res = out["del"]

            assert not (add_res == "OK" and del_res == "OK"), (
                f"round {rnd}: LINEARIZABILITY VIOLATION (#81348/#81349) — "
                f"both AddUserToGroup and DeleteGroup succeeded for {gname}!"
            )

            if add_res == "OK":
                add_wins += 1
                assert del_res == "DeleteConflict", (
                    f"round {rnd}: AddUserToGroup succeeded so DeleteGroup must return "
                    f"DeleteConflict, got {del_res}"
                )
                members = [u["UserName"] for u in iam.get_group(GroupName=gname)["Users"]]
                assert uname in members, f"round {rnd}: {uname} missing from {gname}: {members}"
                user_groups = [
                    g["GroupName"] for g in iam.list_groups_for_user(UserName=uname)["Groups"]
                ]
                assert gname in user_groups
                iam.remove_user_from_group(GroupName=gname, UserName=uname)
                iam.delete_group(GroupName=gname)
            else:
                del_wins += 1
                assert del_res == "OK", (
                    f"round {rnd}: unexpected pair add={add_res}, del={del_res}"
                )
                assert add_res == "NoSuchEntity", (
                    f"round {rnd}: DeleteGroup succeeded so AddUserToGroup must return "
                    f"NoSuchEntity, got {add_res}"
                )
                expect_client_error(
                    lambda: iam.get_group(GroupName=gname),
                    ("NoSuchEntity",),
                    f"round {rnd}: GetGroup after DeleteGroup won",
                )
                user_groups = [
                    g["GroupName"] for g in iam.list_groups_for_user(UserName=uname)["Groups"]
                ]
                assert gname not in user_groups, (
                    f"round {rnd}: dangling membership {gname} left on {uname}!"
                )
    finally:
        try:
            iam.delete_user(UserName=uname)
        except ClientError:
            pass
    print(f"  PASS (add_wins={add_wins}, del_wins={del_wins})")


def test_user_rename_in_group(iam, prefix: str) -> None:
    print("[TEST 5] User rename while in group -> DeleteGroup MUST return DeleteConflict (#81350/#81351)")

    # Subtest 5a: Direct user rename while in group
    u_old = f"{prefix}-alice"
    u_new = f"{prefix}-bob"
    grp_a = f"{prefix}-ren-grp-a"
    iam.create_user(UserName=u_old)
    iam.create_group(GroupName=grp_a)
    iam.add_user_to_group(GroupName=grp_a, UserName=u_old)

    iam.update_user(UserName=u_old, NewUserName=u_new)

    members = [u["UserName"] for u in iam.get_group(GroupName=grp_a)["Users"]]
    assert members == [u_new], f"expected renamed member [{u_new}], got {members}"

    expect_client_error(
        lambda: iam.delete_group(GroupName=grp_a),
        ("DeleteConflict",),
        "DeleteGroup after member rename",
    )

    # Removing renamed user must cleanly empty the group (no stale old-name entry!)
    iam.remove_user_from_group(GroupName=grp_a, UserName=u_new)
    assert iam.get_group(GroupName=grp_a)["Users"] == []
    iam.delete_group(GroupName=grp_a)
    iam.delete_user(UserName=u_new)

    # Subtest 5b: Exact #81351 reproducer (stale renamed+deleted user must NOT hide live member!)
    u_first = f"aaa-{prefix}-victim"
    u_first_renamed = f"mmm-{prefix}-renamed"
    u_second = f"zzz-{prefix}-live"
    grp_b = f"{prefix}-ren-grp-b"

    iam.create_user(UserName=u_first)
    iam.create_user(UserName=u_second)
    iam.create_group(GroupName=grp_b)
    iam.add_user_to_group(GroupName=grp_b, UserName=u_first)
    iam.add_user_to_group(GroupName=grp_b, UserName=u_second)

    # Rename first member, then DeleteUser without calling RemoveUserFromGroup
    iam.update_user(UserName=u_first, NewUserName=u_first_renamed)
    iam.delete_user(UserName=u_first_renamed)

    # DeleteGroup MUST still see u_second and reject with DeleteConflict!
    expect_client_error(
        lambda: iam.delete_group(GroupName=grp_b),
        ("DeleteConflict",),
        "DeleteGroup when live member remains after renamed+deleted member (#81351)",
    )

    members_b = [u["UserName"] for u in iam.get_group(GroupName=grp_b)["Users"]]
    assert members_b == [u_second], (
        f"expected only live member [{u_second}], got {members_b}"
    )

    iam.remove_user_from_group(GroupName=grp_b, UserName=u_second)
    iam.delete_group(GroupName=grp_b)
    iam.delete_user(UserName=u_second)
    print("  PASS")


def test_group_case_rename_concurrent_rename_and_sync_swap(
    admin: RGWAdmin,
    endpoint: str,
    region: str,
    prefix: str,
    threads: int,
) -> None:
    print(
        "[TEST 6] Case-only rename ('Devs' -> 'devs' -> 'DEVS'), concurrent rename "
        "& atomic metadata-sync swap (#72948/#74117)"
    )
    acct_id = admin.create_account(f"{prefix}-swap-acct", max_groups=100)
    root_uid = f"{prefix}-swap-root"
    try:
        ak, sk = admin.create_account_root_user(acct_id, root_uid)
        iam = make_iam_client(endpoint, ak, sk, region)

        # 6a. Case-only group rename: "Devs" -> "devs" -> "DEVS" (zero self-delete!)
        created = iam.create_group(GroupName="Devs", Path="/eng/")["Group"]
        gid = created["GroupId"]
        assert created["GroupName"] == "Devs"

        iam.update_group(GroupName="Devs", NewGroupName="devs")

        got_lower = iam.get_group(GroupName="devs")["Group"]
        assert got_lower["GroupId"] == gid, f"GroupId changed after case-only rename: {got_lower}"
        assert got_lower["GroupName"] == "devs", f"Expected 'devs', got {got_lower}"

        # Case-insensitive lookup by original casing must still resolve to same group
        got_mixed = iam.get_group(GroupName="Devs")["Group"]
        assert got_mixed["GroupId"] == gid and got_mixed["GroupName"] == "devs"

        # Lookup by group ID via metadata get must return updated name & percolator version
        meta_devs = admin.metadata_get(f"group:{gid}")
        assert meta_devs["data"]["id"] == gid
        assert meta_devs["data"]["name"] == "devs"
        assert meta_devs["ver"]["tag"] == "percolator", f"unexpected version tag: {meta_devs['ver']}"

        listed = list_all_groups(iam)
        assert len(listed) == 1 and listed[0]["GroupId"] == gid and listed[0]["GroupName"] == "devs", (
            f"Unexpected ListGroups after case-only rename: {listed}"
        )

        # Second case-only flip: "devs" -> "DEVS"
        iam.update_group(GroupName="devs", NewGroupName="DEVS")
        got_upper = iam.get_group(GroupName="DEVS")["Group"]
        assert got_upper["GroupId"] == gid and got_upper["GroupName"] == "DEVS"
        iam.delete_group(GroupName="DEVS")
        assert list_all_groups(iam) == []
        print("  6a PASS: case-only rename 'Devs' -> 'devs' -> 'DEVS'")

        # 6b. Foreground strict -EEXIST + concurrent rename race onto same target
        n_racers = max(6, min(threads, 10))
        racer_names = [f"racer-{i:02d}" for i in range(n_racers)]
        racer_ids: Dict[str, str] = {}
        for rname in racer_names:
            racer_ids[rname] = iam.create_group(GroupName=rname)["Group"]["GroupId"]

        expect_client_error(
            lambda: iam.update_group(GroupName=racer_names[0], NewGroupName=racer_names[1]),
            ("EntityAlreadyExists",),
            "foreground UpdateGroup onto existing group name",
        )

        target_name = "concurrent-target"

        def rename_worker(orig_name: str):
            cli = make_iam_client(endpoint, ak, sk, region)
            try:
                cli.update_group(GroupName=orig_name, NewGroupName=target_name)
                return (orig_name, "OK")
            except ClientError as exc:
                return (orig_name, err_code(exc))

        res = run_concurrent(rename_worker, racer_names)
        wins = [name for name, st in res if st == "OK"]
        dups = [name for name, st in res if st == "EntityAlreadyExists"]
        unexpected = [(name, st) for name, st in res if st not in ("OK", "EntityAlreadyExists")]

        assert not unexpected, f"Unexpected errors during concurrent group rename: {unexpected}"
        assert len(wins) == 1, f"Expected strictly 1 rename winner, got {res}"
        assert len(dups) == n_racers - 1

        winner_orig = wins[0]
        winner_gid = racer_ids[winner_orig]
        assert iam.get_group(GroupName=target_name)["Group"]["GroupId"] == winner_gid
        expect_client_error(
            lambda: iam.get_group(GroupName=winner_orig),
            ("NoSuchEntity",),
            "old name of rename winner",
        )
        # Every loser MUST still own its original name
        for rname in racer_names:
            if rname == winner_orig:
                continue
            assert iam.get_group(GroupName=rname)["Group"]["GroupId"] == racer_ids[rname]

        iam.delete_group(GroupName=target_name)
        for rname in racer_names:
            if rname != winner_orig:
                iam.delete_group(GroupName=rname)
        assert list_all_groups(iam) == []
        print(f"  6b PASS: concurrent rename race -> 1 winner ({winner_orig}), {len(dups)} EntityAlreadyExists")

        # 6c. Atomic out-of-order metadata-sync name swap (#72948 / #74117)
        g1 = iam.create_group(GroupName="alpha")["Group"]["GroupId"]
        g2 = iam.create_group(GroupName="beta")["Group"]["GroupId"]

        meta_g1 = admin.metadata_get(f"group:{g1}")
        meta_g2 = admin.metadata_get(f"group:{g2}")

        # Step 1: G2 arrives with name="alpha" WHILE G1 still holds "alpha" locally!
        meta_g2["data"]["name"] = "alpha"
        admin.metadata_put(f"group:{g2}", meta_g2)

        # Step 2: G1 arrives with name="beta"; its prev_name ("alpha") is now owned by G2,
        # so updating G1 MUST NOT wipe G2's "alpha" name index!
        meta_g1["data"]["name"] = "beta"
        admin.metadata_put(f"group:{g1}", meta_g1)

        got_alpha = iam.get_group(GroupName="alpha")["Group"]
        got_beta = iam.get_group(GroupName="beta")["Group"]
        assert got_alpha["GroupId"] == g2 and got_alpha["GroupName"] == "alpha", (
            f"Swap failed: expected 'alpha' -> {g2}, got {got_alpha}"
        )
        assert got_beta["GroupId"] == g1 and got_beta["GroupName"] == "beta", (
            f"Swap failed: expected 'beta' -> {g1}, got {got_beta}"
        )
        listed_swap = list_all_groups(iam)
        assert {(g["GroupId"], g["GroupName"]) for g in listed_swap} == {
            (g2, "alpha"),
            (g1, "beta"),
        }, f"Unexpected ListGroups after metadata-sync swap: {listed_swap}"

        # Foreground strict uniqueness must STILL reject swapping directly without temp name
        expect_client_error(
            lambda: iam.update_group(GroupName="alpha", NewGroupName="beta"),
            ("EntityAlreadyExists",),
            "foreground UpdateGroup collision after metadata-sync swap",
        )

        iam.delete_group(GroupName="alpha")
        iam.delete_group(GroupName="beta")
        assert list_all_groups(iam) == []
        print("  6c PASS: out-of-order metadata-sync group name swap atomic with zero lost names")
    finally:
        admin.remove_user_best_effort(root_uid)
        admin.remove_account(acct_id)


def test_group_linearizable_fresh_reads(
    admin: RGWAdmin,
    endpoint: str,
    region: str,
    prefix: str,
    rounds: int,
) -> None:
    iters = max(6, min(rounds, 12))
    print(
        f"[TEST 7] Rapid sequential Group mutations (HTTP & cache-disabled CLI) — "
        f"linearizable fresh reads ({iters} iters, #71143)"
    )
    acct_id = admin.create_account(f"{prefix}-fresh-acct", max_groups=100)
    root_uid = f"{prefix}-fresh-root"
    try:
        ak, sk = admin.create_account_root_user(acct_id, root_uid)
        iam = make_iam_client(endpoint, ak, sk, region)

        gname = "fresh-group"
        gid = iam.create_group(GroupName=gname, Path="/init/")["Group"]["GroupId"]

        # Prime RGW HTTP gateway caches by reading first
        assert iam.get_group(GroupName=gname)["Group"]["GroupId"] == gid

        prev_grp_ver = 0
        for i in range(1, iters + 1):
            expected_path = f"/step-{i}/"
            if i % 2 == 1:
                # Out-of-band cache-disabled metadata update simulating dropped cache
                # invalidation (#71143): HTTP GetGroup MUST still read the fresh snapshot!
                meta_cur = admin.metadata_get(f"group:{gid}")
                meta_cur["data"]["path"] = expected_path
                admin.metadata_put(
                    f"group:{gid}",
                    meta_cur,
                    extra_args=["--rgw-cache-enabled=false"],
                )
            else:
                iam.update_group(GroupName=gname, NewPath=expected_path)

            got = iam.get_group(GroupName=gname)["Group"]
            assert got["Path"] == expected_path, (
                f"STALE READ (#71143) on Group iter {i}: expected Path={expected_path}, got {got}"
            )

            meta = admin.metadata_get(f"group:{gid}")
            ver = meta["ver"]
            assert ver["tag"] == "percolator", f"Expected percolator version tag on group, got {ver}"
            assert ver["ver"] > prev_grp_ver, (
                f"Non-monotonic group commit_ts: {ver['ver']} <= {prev_grp_ver}"
            )
            assert meta["data"]["path"] == expected_path
            prev_grp_ver = ver["ver"]

        iam.delete_group(GroupName=gname)
        print(f"  PASS (iters={iters}, final_ver={prev_grp_ver})")
    finally:
        admin.remove_user_best_effort(root_uid)
        admin.remove_account(acct_id)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verify RGW IAM Groups over librados-percolator and librados-tso"
    )
    parser.add_argument(
        "--endpoint",
        default=None,
        help="RGW endpoint URL (default: auto-detect or http://127.0.0.1:8000)",
    )
    parser.add_argument(
        "--region",
        default=os.environ.get("AWS_DEFAULT_REGION", "default"),
        help="RGW zonegroup/region name (default: default)",
    )
    parser.add_argument(
        "--radosgw-admin",
        default=os.environ.get("RADOSGW_ADMIN", "radosgw-admin"),
        help="Path to radosgw-admin binary",
    )
    parser.add_argument(
        "--ceph-conf",
        default=os.environ.get("CEPH_CONF", ""),
        help="Optional path to ceph.conf for radosgw-admin",
    )
    parser.add_argument(
        "--keyring",
        default=os.environ.get("CEPH_KEYRING", ""),
        help="Optional path to keyring for radosgw-admin",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=12,
        help="Concurrency level for race tests (default: 12)",
    )
    parser.add_argument(
        "--rounds",
        type=int,
        default=10,
        help="Number of race/freshness iterations (default: 10)",
    )
    args = parser.parse_args()

    endpoint = (args.endpoint or detect_endpoint()).rstrip("/")
    admin = RGWAdmin(
        binary=args.radosgw_admin,
        ceph_conf=args.ceph_conf,
        keyring=args.keyring,
    )
    prefix = f"percgrp-{uuid.uuid4().hex[:8]}"

    acct_id = admin.create_account(f"{prefix}-main-acct", max_groups=100)
    root_uid = f"{prefix}-main-root"
    try:
        ak, sk = admin.create_account_root_user(acct_id, root_uid)
        iam = make_iam_client(endpoint, ak, sk, args.region)

        test_group_crud_and_pagination(iam, prefix)
        test_concurrent_same_name_uniqueness(iam, prefix, args.threads, max(3, args.rounds // 2))
        test_concurrent_account_group_limit(admin, endpoint, args.region, prefix, args.threads)
        test_concurrent_add_user_vs_delete_group(iam, prefix, args.rounds)
        test_user_rename_in_group(iam, prefix)
        test_group_case_rename_concurrent_rename_and_sync_swap(
            admin, endpoint, args.region, prefix, args.threads
        )
        test_group_linearizable_fresh_reads(admin, endpoint, args.region, prefix, args.rounds)
    finally:
        admin.remove_user_best_effort(root_uid)
        admin.remove_account(acct_id)

    print("ALL RGW PERCOLATOR IAM GROUPS TESTS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
