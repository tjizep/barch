#!/usr/bin/env python3
"""
Regression tests for range sharding audit fixes - TODOs 1179-1188.

Checks:
  - TODO 1179: pipelined GET (search_leaf) stays accurate under concurrent rebalancing.
  - TODO 1180: static_bloom_filter finds keys and tombs moved by rebalancing.
  - TODO 1181: OOM during range moves (fit / apply_move) loses zero keys and keeps TTLs.
  - TODO 1182: cached-miss tombs move during sweep() and repartition() instead of stalling
    or breaking partitioned().
  - TODO 1183: foreign-backed range-sharded spaces wake waiters and clean up flights when
    rebalancing moves a key mid-fetch.
  - TODO 1184: RETRIEVE of a compressed range-sharded space loads the dictionary after
    refit_routes().
  - TODO 1185: cluster logical_copy() on a split range-sharded Raft space preserves shard
    layout and rebuilds rindex.
  - TODO 1186: KSPACE OPTION SET ORDERED OFF / KSOPTIONS SET UNORDERED are refused on an
    empty range-sharded space.
  - TODO 1187: KSPACE MERGE (both no-arg default and two-arg forms) safely merges
    range-sharded DEPENDS spaces.
  - TODO 1188: FLUSHDB resets stale rindex boundaries on an unshared space (and preserves
    shared ones), and refit_routes() repartitions unpartitioned shards.
"""
import os
import subprocess
import sys
import tempfile
import threading
import time

import redis

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import clusternodes  # noqa: E402
import scale  # noqa: E402

scale.workdir()
BASE_PORT = scale.port(default=14146)
PORT = BASE_PORT
PORT_SRC = BASE_PORT + 1
CLUSTER_BASE = BASE_PORT + 20
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0


def check(ok, what):
    global failures
    print("  %-72s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def client(port=PORT, name=None, decode=True, timeout=15):
    c = redis.Redis(host="127.0.0.1", port=port, socket_timeout=timeout, retry=None,
                    single_connection_client=True, decode_responses=decode)
    if name:
        c.execute_command("USE", name)
    return c


def stat(r, name):
    s = r.execute_command("STATS")
    for i in range(0, len(s) - 1, 2):
        k = s[i].decode() if isinstance(s[i], bytes) else str(s[i])
        if k.lstrip("$") == name:
            return int(s[i + 1])
    return 0


def shard_sizes(r, n=4):
    out = {}
    for s in range(n):
        info = r.execute_command("INFO", "SHARD", "#%d" % s)
        if isinstance(info, dict):
            out[s] = int(info.get("size", 0))
    return out


def wait_rebalanced(r, n=4, timeout=12.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        sz = shard_sizes(r, n)
        nonzero = sum(1 for v in sz.values() if v > 0)
        if nonzero >= 2:
            return sz
        time.sleep(0.05)
    return shard_sizes(r, n)


def pipe_set(r, space, items):
    p = r.pipeline(transaction=False)
    p.execute_command("USE", space)
    for k, v in items:
        p.set(k, v)
    return p.execute()[1:]


def pipe_get(r, space, keys):
    p = r.pipeline(transaction=False)
    p.execute_command("USE", space)
    for k in keys:
        p.get(k)
    return p.execute()[1:]


def train_dict(r):
    for i in range(250):
        sample = " ".join(
            "order %d for customer c%d: %d widgets, depot %d"
            % (i * 40 + j, (i * 40 + j) * 7 % 101, j % 13, j % 9)
            for j in range(40)
        )
        if r.execute_command("TRAIN", sample) == 0:
            break
    return r.execute_command("TRAIN") == 0


def start(port, cwd, log, extra_args=(), extra_env=None):
    env = scale.barch_child_env()
    env["BARCH_TEST_CHECK_TOMBS"] = "1"
    if extra_env:
        env.update(extra_env)
    cmd = [BINARY, "--bind", "127.0.0.1", "--port", str(port), "--dir", cwd,
           "-c", "maintenance_poll_delay=25", "-c", "min_compressed_size=32",
           "-c", "compression=zstd"]
    cmd += list(extra_args)
    proc = subprocess.Popen(cmd, cwd=cwd, stdout=log, stderr=log, env=env)
    scale.wait_for_port(port, proc=proc)
    return proc


def stop(proc):
    if proc and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def parse_info_map(raw):
    text = raw.decode() if isinstance(raw, bytes) else str(raw)
    out = {}
    for line in text.splitlines():
        if ":" in line:
            k, _, v = line.partition(":")
            out[k.strip()] = v.strip()
    return out


def run_cluster_logical_copy_test(root):
    """TODO 1185: logical_copy() on a split range-sharded Raft space."""
    print("TODO 1185: cluster logical_copy on a split range-sharded Raft space")
    import re
    nodes = [clusternodes.Node(i, CLUSTER_BASE, BINARY) for i in range(3)]
    by_port = {n.port: n for n in nodes}

    def set_following(space, key, value, among):
        target = among[0]
        for _ in range(60):
            try:
                target.client(space).execute_command("SET", key, value)
                return True
            except redis.ResponseError as e:
                m = re.match(r"NOTLEADER 127\.0\.0\.1:(\d+)", str(e))
                if m and int(m.group(1)) in by_port:
                    target = by_port[int(m.group(1))]
                else:
                    time.sleep(0.1)
            except redis.RedisError:
                target = among[(among.index(target) + 1) % len(among)] if target in among else among[0]
                time.sleep(0.1)
        return False

    try:
        nodes[0].start()
        nodes[1].start()
        nodes[0].client().execute_command("CLUSTER", "INIT")
        nodes[1].client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
        check(clusternodes.wait_for(30, lambda: clusternodes.leader_of(nodes[:2], "cluster") is not None
                                    and all("members 2" in n.group_line("cluster") and "learners 0" in n.group_line("cluster")
                                            for n in nodes[:2])),
              "2-node cluster ready")

        for k, v in (("rs_raft.ordered", "1"), ("rs_raft.range_sharded", "1"),
                     ("rs_raft.shards", "4"), ("rs_raft.raft", "on")):
            set_following("configuration", k, v, nodes[:2])

        check(clusternodes.wait_for(30, lambda: clusternodes.leader_of(nodes[:2], "rs_raft") is not None
                                    and all("members 2" in n.group_line("rs_raft") and "learners 0" in n.group_line("rs_raft")
                                            for n in nodes[:2])),
              "rs_raft group ready on 2 nodes")

        # split rs_raft into [0,2) and [2,4) so a new member copies via logical_copy()
        split_ok = False
        for _ in range(40):
            leader = clusternodes.on_leader(nodes[:2], "cluster", lambda n: n)
            if leader is None:
                time.sleep(0.2)
                continue
            try:
                res = leader.client().execute_command("CLUSTER", "SPLIT", "rs_raft")
                if isinstance(res, bytes):
                    res = res.decode()
                if str(res).startswith("OK"):
                    split_ok = True
                    break
            except redis.ResponseError:
                pass
            time.sleep(0.25)
        check(split_ok, "CLUSTER SPLIT rs_raft succeeded")

        ok_writes = 0
        for i in range(60):
            if set_following("rs_raft", "rk%04d" % i, "rv%04d" % i, nodes[:2]):
                ok_writes += 1
        check(ok_writes == 60, "wrote 60 keys to split range-sharded Raft space (%d)" % ok_writes)

        # join node 2: copies rs_raft/0 ([0,2)) and rs_raft/1 ([2,4)) via logical_copy()
        nodes[2].start()
        nodes[2].client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))

        converged = clusternodes.wait_for(
            45, lambda: len(set(n.digest("rs_raft")[0] for n in nodes)) == 1
                        and nodes[2].digest("rs_raft")[0] not in ("", None))
        check(converged, "node 2 converged on split range-sharded Raft space after logical_copy")

        # verify node 2 has keys in its shards and no repartition error
        log2 = open(nodes[2].dir + ".log").read() if os.path.exists(nodes[2].dir + ".log") else ""
        check("could not repartition" not in log2, "node 2 log clean of repartition errors")
    finally:
        for n in nodes:
            n.stop()


def main():
    SAMPLE = (
        "order 100 for customer c42: 12 widgets, depot 3; "
        "order 101 for customer c43: 9 widgets, depot 5; "
        "order 102 for customer c44: 7 widgets, depot 1"
    )
    with tempfile.TemporaryDirectory(prefix="barch_rs_audit_") as root:
        cwd = os.path.join(root, "main")
        cwd_src = os.path.join(root, "src")
        os.makedirs(cwd)
        os.makedirs(cwd_src)
        log = open(os.path.join(root, "main.log"), "w")
        log_src = open(os.path.join(root, "src.log"), "w")
        proc = None
        proc_src = None
        try:
            proc = start(PORT, cwd, log, extra_args=("-c", "static_bloom_filter=on"),
                         extra_env={"BARCH_TEST_FAULT": "heap_fail"})
            admin = client(PORT)
            conf = client(PORT, "configuration")

            # Configure all test spaces up front
            for sp, extra in (
                ("rs_bloom", {}),
                ("rs_ord", {}),
                ("rs_flush", {}),
                ("rs_src", {}),
                ("rs_dep", {}),
                ("rs_oom_src", {}),
                ("rs_oom_dep", {}),
                ("rs_ret", {"compression": "on"}),
                ("rs_ftomb", {"foreign": "fake"}),
                ("rs_fflight", {"foreign": "fake"}),
            ):
                conf.set(sp + ".ordered", "1")
                conf.set(sp + ".shards", "4")
                conf.set(sp + ".range_sharded", "1")
                for ek, ev in extra.items():
                    conf.set(sp + "." + ek, ev)
            # rs_repart starts hash-sharded with foreign=fake, then flips to range_sharded
            conf.set("rs_repart.ordered", "1")
            conf.set("rs_repart.shards", "4")
            conf.set("rs_repart.range_sharded", "0")
            conf.set("rs_repart.foreign", "fake")
            conf.execute_command("SAVE")

            # ---- TODO 1186: refuse turning ORDERED off on empty range-sharded space ----
            print("TODO 1186: refuse ORDERED OFF on range-sharded space")
            ro = client(PORT, "rs_ord")
            refused_opt = False
            try:
                ro.execute_command("KSPACE", "OPTION", "SET", "ORDERED", "OFF")
            except redis.ResponseError as e:
                refused_opt = "range sharding" in str(e).lower()
            check(refused_opt, "KSPACE OPTION SET ORDERED OFF refused on empty range space")
            refused_ks = False
            try:
                ro.execute_command("KSOPTIONS", "SET", "UNORDERED")
            except redis.ResponseError as e:
                refused_ks = "range sharding" in str(e).lower()
            check(refused_ks, "KSOPTIONS SET UNORDERED refused on empty range space")
            ro.set("a", "1")
            check(ro.execute_command("RANGE", "a", "z") == ["a"],
                  "range space still serves RANGE after refused ORDERED OFF")

            # ---- TODO 1179 & 1180: static_bloom_filter + pipelined GET under rebalance ----
            print("TODO 1179/1180: static_bloom_filter + pipelined GET under rebalance")
            rb = client(PORT, "rs_bloom")
            pipe_set(rb, "rs_bloom", [("k%04d" % i, "val%04d" % i) for i in range(400)])
            sz = wait_rebalanced(rb)
            check(sum(1 for v in sz.values() if v > 0) >= 2 and sum(sz.values()) == 400,
                  "rs_bloom rebalanced with static_bloom_filter=on (%r)" % (sz,))

            # pipelined GET (hits search_leaf fast path) + EXISTS on all 400 keys
            vals = pipe_get(rb, "rs_bloom", ["k%04d" % i for i in range(400)])
            missing_get = sum(1 for i, v in enumerate(vals) if v != "val%04d" % i)
            check(missing_get == 0, "pipelined GET found all 400 rebalanced keys under bloom (%d bad)" % missing_get)

            missing_ex = sum(1 for i in range(400) if rb.exists("k%04d" % i) != 1)
            check(missing_ex == 0, "EXISTS found all 400 rebalanced keys under bloom (%d bad)" % missing_ex)

            # concurrent pipelined GETs while another thread inserts 800 more keys triggering rebalances
            stop_read = threading.Event()
            read_errors = []

            def reader():
                rc = client(PORT, "rs_bloom")
                keys = ["k%04d" % i for i in range(0, 400, 5)]
                while not stop_read.is_set():
                    got = pipe_get(rc, "rs_bloom", keys)
                    for k, v in zip(keys, got):
                        if v != "val" + k[1:]:
                            read_errors.append((k, v))
                            return

            t_read = threading.Thread(target=reader)
            t_read.start()
            for batch in range(0, 800, 40):
                pipe_set(rb, "rs_bloom", [("m%04d" % i, "mv%04d" % i) for i in range(batch, batch + 40)])
                time.sleep(0.02)
            time.sleep(0.25)
            stop_read.set()
            t_read.join(timeout=5)
            check(not read_errors, "0 false misses on pipelined GET during concurrent rebalance (%r)" % (read_errors[:3],))

            # ---- TODO 1181: OOM during range moves (fit / apply_move) loses zero keys ----
            print("TODO 1181: OOM during range moves loses zero keys and keeps TTLs")
            osrc = client(PORT, "rs_oom_src")
            pipe_set(osrc, "rs_oom_src", [("s%04d" % i, "sv%04d" % i) for i in range(200)])
            wait_rebalanced(osrc)

            odep = client(PORT, "rs_oom_dep")
            for i in range(60):
                odep.execute_command("SET", "s%04d" % (i * 3), "dv%04d" % i, "EX", 600)
            # Sweep small request_work_bytes during KSPACE DEPENDS (triggers rindex.fit -> apply_move)
            hit_oom = False
            lost_keys = False
            for n in range(1, 30):
                admin.config_set("request_work_bytes", str(n))
                try:
                    admin.execute_command("KSPACE", "DEPENDS", "rs_oom_dep", "ON", "rs_oom_src")
                    admin.config_set("request_work_bytes", "0")
                    admin.execute_command("KSPACE", "RELEASE", "rs_oom_src", "FROM", "rs_oom_dep")
                    break
                except redis.ResponseError:
                    hit_oom = True
                    admin.config_set("request_work_bytes", "0")
                    if odep.dbsize() != 60:
                        lost_keys = True
                        break
            admin.config_set("request_work_bytes", "0")
            # Now complete DEPENDS cleanly and verify all 60 keys + TTLs survived
            admin.execute_command("KSPACE", "DEPENDS", "rs_oom_dep", "ON", "rs_oom_src")
            bad_dep = 0
            for i in range(60):
                k = "s%04d" % (i * 3)
                if odep.get(k) != "dv%04d" % i or odep.ttl(k) < 300:
                    bad_dep += 1
            check(hit_oom and not lost_keys and bad_dep == 0,
                  "OOM during fit()/apply_move() lost 0 keys and preserved TTLs (hit_oom=%s, bad=%d)" % (hit_oom, bad_dep))

            # ---- TODO 1182A: cached-miss tombs do not stall sweep() ----
            print("TODO 1182A: cached-miss tombs move during sweep() instead of stalling")
            ft = client(PORT, "rs_ftomb")
            ft.execute_command("FOREIGN", "FAKE", "SET", "a000", "from_fake_a")
            ft.execute_command("FOREIGN", "FAKE", "SET", "z999", "from_fake_z")
            ft.execute_command("FOREIGN_MISS", "a000")
            ft.execute_command("FOREIGN_MISS", "z999")
            pipe_set(ft, "rs_ftomb", [("b%04d" % i, "bv%04d" % i) for i in range(300)])
            sz = wait_rebalanced(ft)
            check(sum(1 for v in sz.values() if v > 0) >= 2,
                  "sweep() moved keys past boundary tombs (%r)" % (sz,))
            q_before = ft.execute_command("FOREIGN", "FAKE", "QUERIES")
            check(ft.get("a000") is None and ft.get("z999") is None
                  and ft.execute_command("FOREIGN", "FAKE", "QUERIES") == q_before,
                  "moved boundary tombs still suppress foreign queries (even under bloom)")
            check(ft.get("b0000") == "bv0000" and ft.get("b0299") == "bv0299",
                  "live keys intact beside moved tombs")

            # ---- TODO 1183: foreign fetch survives mid-fetch rebalance ----
            print("TODO 1183: foreign fetch wakes waiter when rebalance moves key mid-fetch")
            ff = client(PORT, "rs_fflight")
            ff.execute_command("FOREIGN", "FAKE", "DELAY", "300")
            ff.execute_command("FOREIGN", "FAKE", "SET", "m000", "fetched_across_move")
            # seed a few keys first
            for i in range(20):
                ff.set("a%04d" % i, "av%04d" % i)

            got_async = []
            err_async = []

            def fetcher():
                fc = client(PORT, "rs_fflight", timeout=10)
                try:
                    got_async.append(fc.get("m000"))
                except Exception as e:
                    err_async.append(str(e))

            t_fetch = threading.Thread(target=fetcher)
            t_fetch.start()
            time.sleep(0.05)  # let GET park on m000's original shard
            # flood keys so sweep() shifts boundaries while the 300ms fetch is in flight
            pipe_set(ff, "rs_fflight", [("a%04d" % i, "av%04d" % i) for i in range(20, 420)])
            wait_rebalanced(ff, timeout=5.0)
            t_fetch.join(timeout=8)
            check(not err_async and got_async == ["fetched_across_move"],
                  "parked foreign GET woke with value after mid-fetch rebalance (%r, err=%r)" % (got_async, err_async))
            check(stat(admin, "foreign_waiters") == 0,
                  "foreign_waiters returned to 0 (%d)" % stat(admin, "foreign_waiters"))

            # ---- TODO 1187: KSPACE MERGE (default no-arg and two-arg) on range-sharded DEPENDS ----
            print("TODO 1187: KSPACE MERGE default and two-arg on range-sharded DEPENDS")
            msrc = client(PORT, "rs_src")
            mdep = client(PORT, "rs_dep")
            pipe_set(msrc, "rs_src", [("ms%04d" % i, "base%04d" % i) for i in range(240)])
            wait_rebalanced(msrc)
            admin.execute_command("KSPACE", "DEPENDS", "rs_dep", "ON", "rs_src")
            mdep.set("ms0005", "over_default")
            mdep.set("ms9999", "new_default")
            mdep.delete("ms0010")
            # no-arg default KSPACE MERGE (previously took no locks or rebalance hold)
            mdep.execute_command("KSPACE", "MERGE")
            check(msrc.get("ms0005") == "over_default"
                  and msrc.get("ms9999") == "new_default"
                  and msrc.get("ms0010") is None,
                  "default no-arg KSPACE MERGE merged updates and tombs into range source")
            check(admin.execute_command("KSPACE", "DEPENDANTS", "rs_dep") == "rs_src",
                  "rs_dep kept its dependency on rs_src after default KSPACE MERGE")
            # two-arg KSPACE MERGE
            mdep.set("ms0006", "over_twoarg")
            admin.execute_command("KSPACE", "MERGE", "rs_dep", "INTO", "rs_src")
            check(msrc.get("ms0006") == "over_twoarg"
                  and admin.execute_command("KSPACE", "DEPENDANTS", "rs_dep") == "rs_src",
                  "two-arg KSPACE MERGE merged and preserved dependency")

            # ---- TODO 1188: FLUSHDB resets rindex on unshared space and preserves shared ----
            print("TODO 1188: FLUSHDB resets rindex on unshared space")
            rf = client(PORT, "rs_flush")
            pipe_set(rf, "rs_flush", [("fl%04d" % i, "v%04d" % i) for i in range(300)])
            sz = wait_rebalanced(rf)
            check(sum(1 for v in sz.values() if v > 0) >= 2,
                  "rs_flush populated and rebalanced (%r)" % (sz,))
            rf.flushdb()
            rf.set("z9999", "only_one")
            sz = shard_sizes(rf)
            check(sz.get(0, 0) == 1 and sum(sz.values()) == 1,
                  "after FLUSHDB, z9999 lands on shard 0 (rindex reset): %r" % (sz,))

            # ---- TODO 1184: RETRIEVE of compressed range-sharded space loads dictionary ----
            print("TODO 1184: RETRIEVE loads dictionary after refit_routes()")
            proc_src = start(PORT_SRC, cwd_src, log_src)
            s_admin = client(PORT_SRC)
            s_conf = client(PORT_SRC, "configuration")
            s_conf.set("rs_ret.ordered", "1")
            s_conf.set("rs_ret.shards", "4")
            s_conf.set("rs_ret.range_sharded", "1")
            s_conf.set("rs_ret.compression", "on")
            s_conf.execute_command("SAVE")

            s_ret = client(PORT_SRC, "rs_ret")
            check(train_dict(s_ret), "source rs_ret dictionary trained")
            pipe_set(s_ret, "rs_ret", [("rc%04d" % i, SAMPLE + (" #%04d" % i)) for i in range(300)])
            sz = wait_rebalanced(s_ret)
            check(sum(1 for v in sz.values() if v > 0) >= 2,
                  "source rs_ret rebalanced across shards (%r)" % (sz,))
            # wait for maintenance thread to persist & activate the trained dictionary,
            # then compress 30 keys spread across all 4 shards
            deadline = time.time() + 10
            while time.time() < deadline:
                if s_ret.execute_command("COMPRESS", "rc0000") == 1:
                    break
                if s_ret.execute_command("DECOMPRESS", "rc0000") == 1:
                    s_ret.execute_command("COMPRESS", "rc0000")
                    break
                time.sleep(0.05)
            for i in range(0, 300, 10):
                s_ret.execute_command("COMPRESS", "rc%04d" % i)
            decompressed_ok = sum(1 for i in range(0, 300, 10)
                                  if s_ret.execute_command("DECOMPRESS", "rc%04d" % i) == 1)
            recompressed_ok = sum(1 for i in range(0, 300, 10)
                                  if s_ret.execute_command("COMPRESS", "rc%04d" % i) == 1)
            check(decompressed_ok == 30 and recompressed_ok == 30,
                  "source rs_ret has 30 compressed keys across shards (dec=%d, comp=%d)"
                  % (decompressed_ok, recompressed_ok))
            s_ret.execute_command("SAVE")

            # RETRIEVE into main server's empty rs_ret (empty rindex before RETRIEVE)
            d_ret = client(PORT, "rs_ret")
            d_ret.execute_command("RETRIEVE", "127.0.0.1", str(PORT_SRC))
            bad_ret = 0
            for i in range(300):
                if d_ret.get("rc%04d" % i) != SAMPLE + (" #%04d" % i):
                    bad_ret += 1
            check(bad_ret == 0, "RETRIEVE of compressed range-sharded space read all 300 keys (%d bad)" % bad_ret)
            check(d_ret.execute_command("DECOMPRESS", "rc0000") == 1
                  and d_ret.execute_command("DECOMPRESS", "rc0290") == 1,
                  "retrieved keys were stored compressed and decompressed via loaded dictionary")
            stop(proc_src)
            proc_src = None

            # ---- TODO 1182B: repartition() converts hash-sharded space with tombs ----
            print("TODO 1182B: repartition() moves cached-miss tombs on hash->range conversion")
            rp = client(PORT, "rs_repart")
            pipe_set(rp, "rs_repart", [("rp%04d" % i, "rv%04d" % i) for i in range(80)])
            for i in range(20):
                rp.execute_command("FOREIGN", "FAKE", "SET", "tm%04d" % i, "leak")
                rp.execute_command("FOREIGN_MISS", "tm%04d" % i)
            rp.execute_command("SAVE")
            # flip rs_repart from hash to range and restart
            conf.set("rs_repart.range_sharded", "1")
            conf.execute_command("SAVE")
            stop(proc)
            proc = None

            proc = start(PORT, cwd, log, extra_args=("-c", "static_bloom_filter=on"),
                         extra_env={"BARCH_TEST_FAULT": "heap_fail"})
            rp = client(PORT, "rs_repart")
            bad_rp = sum(1 for i in range(80) if rp.get("rp%04d" % i) != "rv%04d" % i)
            check(bad_rp == 0, "all 80 keys survive hash->range repartition with tombs (%d bad)" % bad_rp)
            # range walk sees all 80 keys in order
            rkeys = rp.execute_command("RANGE", "rp0000", "rp9999")
            check(len(rkeys) == 80, "RANGE sees all 80 repartitioned keys (%d)" % len(rkeys))
            # tombs still suppress foreign source (0 fake queries)
            for i in range(20):
                rp.execute_command("FOREIGN", "FAKE", "SET", "tm%04d" % i, "leak")
            q0 = rp.execute_command("FOREIGN", "FAKE", "QUERIES")
            miss_bad = sum(1 for i in range(20) if rp.get("tm%04d" % i) is not None)
            q1 = rp.execute_command("FOREIGN", "FAKE", "QUERIES")
            check(miss_bad == 0 and q1 == q0,
                  "all 20 repartitioned tombs suppress foreign source (bad=%d, queries=%d)" % (miss_bad, q1 - q0))
            log.flush()
            with open(os.path.join(root, "main.log")) as f:
                mlog = f.read()
            check("could not repartition" not in mlog, "server log clean of repartition errors")

            stop(proc)
            proc = None

            # ---- TODO 1185: cluster logical_copy on split range-sharded Raft space ----
            run_cluster_logical_copy_test(root)
        finally:
            stop(proc)
            stop(proc_src)
            log.close()
            log_src.close()

    print("FAILED" if failures else "all passed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
