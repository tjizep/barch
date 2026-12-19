#!/usr/bin/env python3
"""
Torn-write and crash-consistency fuzzer for barchd persistence - TODO 1078.

Writes a tracked sequence of updates to barchd with AOF enabled, kills it with
SIGKILL, then repeatedly copies the data/AOF directories, injects random
truncations, bit flips, or zeroed tails into AOF and shard files, restarts
barchd, and checks that:
  1. barchd never crashes with a signal or sanitizer finding (exit 66);
  2. when barchd comes up, no key holds corrupted bytes and AOF recovery lands
     on a valid prefix of the written history;
  3. new writes succeed after recovery.

Example:
    python3 test/torn_write_fuzz.py --barchd cmake-build-ubsan/barchd --trials 20
"""
import argparse
import os
import random
import shutil
import signal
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


def start_barchd(binary, port, data_dir, log_dir, out_log):
    f = open(out_log, "w")
    proc = subprocess.Popen(
        [
            binary,
            "--port", str(port),
            "--bind", "127.0.0.1",
            "--dir", data_dir,
            "-c", "node_aof=on",
            "-c", "aof_dir=" + log_dir,
            "-c", "aof_durability=each",
            "-c", "save_interval=86400000",
            "-c", "max_modifications_before_save=1000000000",
        ],
        stdout=f,
        stderr=subprocess.STDOUT,
    )
    return proc, f


def stop_barchd(proc, f, kill=False):
    if proc.poll() is None:
        if kill:
            proc.kill()
        else:
            proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    f.close()
    return proc.returncode


def corrupt_file(path, mode, rng):
    sz = os.path.getsize(path)
    if sz == 0:
        return "empty"
    if mode == "truncate":
        cut = rng.randrange(0, sz)
        with open(path, "r+b") as f:
            f.truncate(cut)
        return "truncate@%d/%d" % (cut, sz)
    if mode == "bitflip":
        off = rng.randrange(0, sz)
        bit = 1 << rng.randrange(0, 8)
        with open(path, "r+b") as f:
            f.seek(off)
            b = f.read(1)[0]
            f.seek(off)
            f.write(bytes([b ^ bit]))
        return "bitflip@%d/%d" % (off, sz)
    # zero_tail
    off = rng.randrange(0, sz)
    with open(path, "r+b") as f:
        f.seek(off)
        f.write(b"\x00" * (sz - off))
    return "zero_tail@%d/%d" % (off, sz)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--barchd", required=True, help="path to barchd binary")
    ap.add_argument("--trials", type=int, default=20)
    ap.add_argument("--writes", type=int, default=150)
    ap.add_argument("--keys", type=int, default=20)
    ap.add_argument("--seed", type=int, default=1078)
    args = ap.parse_args()

    if not os.path.exists(args.barchd):
        print("SKIP: no barchd at %s" % args.barchd)
        return 77     # skipped: SKIP_RETURN_CODE, as test/scale.py SKIPPED

    rng = random.Random(args.seed)
    root = tempfile.mkdtemp(prefix="barch-torn-fuzz-")
    base_data = os.path.join(root, "base_data")
    base_aof = os.path.join(root, "base_aof")
    os.makedirs(base_data)
    os.makedirs(base_aof)

    # Track every valid value ever written to each key, plus snapshots of the
    # exact map after every write so we can verify prefix recovery.
    valid_vals = {"k:%d" % i: set() for i in range(args.keys)}
    snapshots = []
    cur = {}

    try:
        port = pick_port()
        proc, lf = start_barchd(args.barchd, port, base_data, base_aof, os.path.join(root, "seed.log"))
        if not wait_ready(port, proc):
            print("FAIL: seed barchd did not start")
            return 1

        r = redis.Redis(host="127.0.0.1", port=port, socket_timeout=5.0)
        snapshots.append(dict(cur))

        for seq in range(1, args.writes + 1):
            k = "k:%d" % rng.randrange(args.keys)
            v = "seq:%06d:%s" % (seq, "x" * rng.randrange(1, 80))
            r.set(k, v)
            valid_vals[k].add(v.encode())
            cur[k] = v.encode()
            snapshots.append(dict(cur))
            if seq == args.writes // 3:
                r.execute_command("SAVE")

        r.close()
        stop_barchd(proc, lf, kill=True)

        aof_files = []
        for dirpath, _, filenames in os.walk(base_aof):
            for fn in filenames:
                aof_files.append(os.path.relpath(os.path.join(dirpath, fn), base_aof))
        dat_files = [f for f in os.listdir(base_data) if f.endswith(".dat")]
        if not aof_files:
            print("FAIL: no AOF files created in %s" % base_aof)
            return 1

        print("torn_write_fuzz: base ready (%d writes, %d aof files, %d dat files)" % (
            args.writes, len(aof_files), len(dat_files)
        ))

        failures = 0
        for trial in range(1, args.trials + 1):
            tdata = os.path.join(root, "t%d_data" % trial)
            taof = os.path.join(root, "t%d_aof" % trial)
            tlog = os.path.join(root, "t%d.log" % trial)
            shutil.copytree(base_data, tdata)
            shutil.copytree(base_aof, taof)

            # 80% AOF corruption (where prefix recovery is guaranteed), 20% shard .dat
            is_aof = (not dat_files) or (rng.randrange(5) != 0)
            mode = rng.choice(["truncate", "bitflip", "zero_tail"])
            if is_aof:
                target = os.path.join(taof, rng.choice(aof_files))
                kind = "aof:" + os.path.basename(target)
            else:
                target = os.path.join(tdata, rng.choice(dat_files))
                kind = "dat:" + os.path.basename(target)
            desc = corrupt_file(target, mode, rng)

            tport = pick_port()
            p, f = start_barchd(args.barchd, tport, tdata, taof, tlog)
            up = wait_ready(tport, p, timeout=10.0)
            if not up:
                rc = stop_barchd(p, f, kill=True)
                # Crashing with a signal (rc < 0) or sanitizer finding (66) is always a bug.
                if rc < 0 or rc == 66:
                    print("  trial %2d [%s %s]: FAIL (crash/sanitizer rc=%d, log=%s)" % (
                        trial, kind, desc, rc, tlog
                    ))
                    failures += 1
                else:
                    print("  trial %2d [%s %s]: refused cleanly (rc=%d)" % (trial, kind, desc, rc))
                continue

            trial_err = None
            try:
                c = redis.Redis(host="127.0.0.1", port=tport, socket_timeout=5.0)
                recovered = {}
                for i in range(args.keys):
                    k = "k:%d" % i
                    got = c.get(k)
                    if got is not None:
                        if got not in valid_vals[k]:
                            trial_err = "corrupted value for %s: %r" % (k, got[:40])
                            break
                        recovered[k] = got
                if trial_err is None and is_aof:
                    # Must match one of the exact historical prefix snapshots
                    if recovered not in snapshots:
                        trial_err = "recovered state is not a valid prefix (%d keys)" % len(recovered)
                if trial_err is None:
                    c.set("post:recovery", "ok")
                    if c.get("post:recovery") != b"ok":
                        trial_err = "post-recovery write failed"
                c.close()
            except Exception as e:
                trial_err = "client error: %s" % e

            rc = stop_barchd(p, f, kill=False)
            if rc < 0 or rc == 66:
                trial_err = "bad exit rc=%d" % rc

            if trial_err:
                print("  trial %2d [%s %s]: FAIL (%s, log=%s)" % (trial, kind, desc, trial_err, tlog))
                failures += 1
            else:
                print("  trial %2d [%s %s]: pass (%d keys recovered)" % (trial, kind, desc, len(recovered)))

        if failures:
            print("torn_write_fuzz: FAILED (%d/%d trials failed; logs kept in %s)" % (
                failures, args.trials, root
            ))
            return 1
        print("torn_write_fuzz: %d/%d trials passed" % (args.trials, args.trials))
        shutil.rmtree(root, ignore_errors=True)
        return 0
    except Exception as e:
        print("torn_write_fuzz: ERROR %s (dir=%s)" % (e, root))
        return 1


if __name__ == "__main__":
    sys.exit(main())
