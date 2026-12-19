#!/usr/bin/env python3
"""
Differential fuzzer comparing barchd against valkey-server - TODO 1078.

Sends identical randomized command streams across strings, hashes, lists, and
sorted sets to both barchd and valkey-server and reports any reply divergence,
unexpected error mismatch, or crash.

Example:
    python3 test/valkey_diff_fuzz.py \
        --barchd cmake-build-ubsan/barchd \
        --valkey test/RelWithDebInfo/_deps/valkey-src/src/valkey-server \
        --ops 2000
"""
import argparse
import math
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time

import redis


def pick_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_ready(port, proc, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        try:
            r = redis.Redis(host="127.0.0.1", port=port, socket_connect_timeout=0.3, socket_timeout=0.5)
            if r.ping():
                r.close()
                return True
        except Exception:
            time.sleep(0.05)
    return False


def norm_val(v):
    if isinstance(v, list):
        return [norm_val(x) for x in v]
    if isinstance(v, (bytes, bytearray)):
        # Normalize float strings returned by ZSCORE / ZINCRBY if numeric.
        try:
            s = v.decode()
            if "." in s or "e" in s or "E" in s:
                f = float(s)
                if math.isfinite(f):
                    return ("float", round(f, 9))
        except Exception:
            pass
        return bytes(v)
    if isinstance(v, float) and math.isfinite(v):
        return ("float", round(v, 9))
    return v


def run_cmd(client, cmd):
    try:
        return ("ok", norm_val(client.execute_command(*cmd)))
    except redis.exceptions.ResponseError as e:
        return ("err", str(e))


def gen_cmd(rng, str_keys, hash_keys, list_keys, zset_keys):
    group = rng.randrange(4)
    if group == 0:
        # Strings
        k = rng.choice(str_keys)
        op = rng.choice([
            "SET", "GET", "DEL", "EXISTS", "APPEND", "STRLEN",
            "INCR", "DECR", "INCRBY", "SETNX", "MGET", "MSET",
        ])
        if op == "SET":
            val = str(rng.randint(-50, 50)) if rng.randrange(2) == 0 else ("v%d" % rng.randrange(100))
            return ["SET", k, val]
        if op in ("GET", "DEL", "EXISTS", "STRLEN", "INCR", "DECR"):
            return [op, k]
        if op == "APPEND":
            return ["APPEND", k, "a%d" % rng.randrange(10)]
        if op == "INCRBY":
            return ["INCRBY", k, str(rng.randint(-10, 10))]
        if op == "SETNX":
            return ["SETNX", k, "nx%d" % rng.randrange(20)]
        if op == "MGET":
            return ["MGET", rng.choice(str_keys), rng.choice(str_keys)]
        return ["MSET", rng.choice(str_keys), "m1", rng.choice(str_keys), "m2"]

    if group == 1:
        # Hashes
        k = rng.choice(hash_keys)
        f = "f%d" % rng.randrange(6)
        op = rng.choice(["HSET", "HGET", "HDEL", "HEXISTS", "HLEN", "HINCRBY"])
        if op == "HSET":
            val = str(rng.randint(-20, 20)) if rng.randrange(2) == 0 else ("hv%d" % rng.randrange(50))
            return ["HSET", k, f, val]
        if op in ("HGET", "HDEL", "HEXISTS"):
            return [op, k, f]
        if op == "HLEN":
            return ["HLEN", k]
        return ["HINCRBY", k, f, str(rng.randint(-5, 5))]

    if group == 2:
        # Lists
        k = rng.choice(list_keys)
        op = rng.choice(["LPUSH", "RPUSH", "LPOP", "RPOP", "LLEN", "LRANGE"])
        if op in ("LPUSH", "RPUSH"):
            return [op, k, "el%d" % rng.randrange(50)]
        if op in ("LPOP", "RPOP", "LLEN"):
            return [op, k]
        lo = rng.randint(-4, 4)
        hi = rng.randint(-4, 4)
        return ["LRANGE", k, str(lo), str(hi)]

    # Sorted sets
    k = rng.choice(zset_keys)
    m = "m%d" % rng.randrange(6)
    op = rng.choice(["ZADD", "ZREM", "ZSCORE", "ZCARD", "ZRANGE", "ZINCRBY"])
    if op == "ZADD":
        return ["ZADD", k, str(rng.randint(-10, 10)), m]
    if op in ("ZREM", "ZSCORE"):
        return [op, k, m]
    if op == "ZCARD":
        return ["ZCARD", k]
    if op == "ZINCRBY":
        return ["ZINCRBY", k, str(rng.randint(-5, 5)), m]
    lo = rng.randint(-4, 4)
    hi = rng.randint(-4, 4)
    return ["ZRANGE", k, str(lo), str(hi)]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--barchd", required=True)
    ap.add_argument("--valkey", required=True)
    ap.add_argument("--ops", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=1078)
    ap.add_argument("--max-diffs", type=int, default=20)
    args = ap.parse_args()

    if not os.path.exists(args.barchd):
        print("SKIP: no barchd at %s" % args.barchd)
        return 77     # skipped: SKIP_RETURN_CODE, as test/scale.py SKIPPED
    if not os.path.exists(args.valkey):
        print("SKIP: no valkey-server at %s" % args.valkey)
        return 77     # skipped: SKIP_RETURN_CODE, as test/scale.py SKIPPED

    root = tempfile.mkdtemp(prefix="barch-valkey-diff-")
    bdir = os.path.join(root, "barch")
    vdir = os.path.join(root, "valkey")
    os.makedirs(bdir)
    os.makedirs(vdir)

    bport = pick_port()
    vport = pick_port()
    blog = open(os.path.join(root, "barchd.log"), "w")
    vlog = open(os.path.join(root, "valkey.log"), "w")

    bproc = subprocess.Popen(
        [args.barchd, "--port", str(bport), "--bind", "127.0.0.1", "--dir", bdir,
         "-c", "save_interval=86400000"],
        stdout=blog, stderr=subprocess.STDOUT,
    )
    # valkey-server is not sanitizer-instrumented; strip LD_PRELOAD if ctest set it.
    venv_clean = {k: v for k, v in os.environ.items() if k != "LD_PRELOAD"}
    vproc = subprocess.Popen(
        [args.valkey, "--port", str(vport), "--bind", "127.0.0.1", "--dir", vdir,
         "--save", "", "--appendonly", "no"],
        stdout=vlog, stderr=subprocess.STDOUT, env=venv_clean,
    )

    try:
        if not wait_ready(bport, bproc):
            print("FAIL: barchd did not start (see %s)" % os.path.join(root, "barchd.log"))
            return 1
        if not wait_ready(vport, vproc):
            print("FAIL: valkey-server did not start (see %s)" % os.path.join(root, "valkey.log"))
            return 1

        bc = redis.Redis(host="127.0.0.1", port=bport, socket_timeout=5.0)
        vc = redis.Redis(host="127.0.0.1", port=vport, socket_timeout=5.0)

        rng = random.Random(args.seed)
        str_keys = ["s:%d" % i for i in range(6)]
        hash_keys = ["h:%d" % i for i in range(4)]
        list_keys = ["l:%d" % i for i in range(4)]
        zset_keys = ["z:%d" % i for i in range(4)]

        diffs = 0
        for i in range(1, args.ops + 1):
            cmd = gen_cmd(rng, str_keys, hash_keys, list_keys, zset_keys)
            vr = run_cmd(vc, cmd)
            br = run_cmd(bc, cmd)
            # Treat error vs error as matching error category; value mismatch or
            # ok-vs-error is a real divergence.
            same = (vr[0] == "err" and br[0] == "err") or (vr == br)
            if not same:
                diffs += 1
                if diffs <= args.max_diffs:
                    print("  DIFF #%d at op %d %r: valkey=%r barch=%r" % (diffs, i, cmd, vr, br))

        bc.close()
        vc.close()
        if diffs:
            print("valkey_diff_fuzz: %d divergences in %d ops (seed=%d)" % (diffs, args.ops, args.seed))
            return 1
        print("valkey_diff_fuzz: %d ops matched 100%% (seed=%d)" % (args.ops, args.seed))
        return 0
    finally:
        for p, f in ((bproc, blog), (vproc, vlog)):
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
            f.close()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
