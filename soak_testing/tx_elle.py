#!/usr/bin/env python3
"""
Multi-key transaction isolation checker using Elle's list-append model - TODO 1077.

Runs concurrent multi-key BEGINTX / COMMITTX transactions (both optimistic
serializable and BEGINTX PESSIMISTIC) doing RPUSH and LRANGE over a small set
of shared keys, records the full history in Elle's EDN format, checks built-in
durability/atomicity/read-your-writes invariants, and runs elle-cli
(strict-serializable) when --elle / ELLE is set.

Examples:
    python3 soak_testing/tx_elle.py --barchd cmake-build-ubsan/barchd --mode both
    ELLE=/path/to/elle-cli.jar python3 soak_testing/tx_elle.py --barchd ./barchd
"""
import argparse
import itertools
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

import redis


def pick_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_ready(host, port, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            r = redis.Redis(host=host, port=port, socket_connect_timeout=0.5, socket_timeout=1.0)
            if r.ping():
                r.close()
                return True
        except Exception:
            time.sleep(0.05)
    return False


def parse_list(raw):
    if not raw:
        return []
    text = raw.decode() if isinstance(raw, (bytes, bytearray)) else str(raw)
    return [int(x) for x in text.split(",") if x]


def format_edn_op(op):
    kind = op[0]
    if kind == "r":
        _, k, val = op
        if val is None:
            return "[:r %d nil]" % k
        return "[:r %d [%s]]" % (k, " ".join(str(x) for x in val))
    _, k, v = op
    return "[:append %d %d]" % (k, v)


def format_edn_event(ev):
    ops = " ".join(format_edn_op(o) for o in ev["value"])
    return "{:type :%s, :f :txn, :value [%s], :process %d, :index %d}" % (
        ev["type"], ops, ev["process"], ev["index"]
    )


def run_mode(host, port, mode, workers, txns_per_worker, num_keys, seed, out_dir, elle_jar):
    key_prefix = "txelle:%s:%d:" % (mode, seed)
    events = []
    ev_lock = threading.Lock()
    next_val = itertools.count(1)
    committed_appends = {k: set() for k in range(num_keys)}
    aborted_appends = {k: set() for k in range(num_keys)}
    stats = {"ok": 0, "fail": 0, "info": 0, "ryw_errors": 0}
    err_counts = {}
    stats_lock = threading.Lock()

    def record(ev_type, process, ops):
        with ev_lock:
            idx = len(events)
            events.append({
                "type": ev_type,
                "process": process,
                "value": ops,
                "index": idx,
            })

    def worker(wid):
        rng = random.Random(seed * 1009 + wid * 37)
        conn = redis.Redis(host=host, port=port, single_connection_client=True,
                           socket_timeout=10.0)
        try:
            for _ in range(txns_per_worker):
                n_ops = rng.randint(2, 4)
                plan = []
                for _ in range(n_ops):
                    k = rng.randrange(num_keys)
                    if rng.randrange(2) == 0:
                        plan.append(("r", k, None))
                    else:
                        plan.append(("append", k, next(next_val)))

                record("invoke", wid, list(plan))
                done_ops = []
                local_appends = {}
                ryw_bad = False
                committed = False
                indeterminate = False
                began = False

                try:
                    if mode == "pessimistic":
                        conn.execute_command("BEGINTX", "PESSIMISTIC")
                    else:
                        conn.execute_command("BEGINTX")
                    began = True

                    for op in plan:
                        kind, k, val = op
                        rkey = key_prefix + str(k)
                        if kind == "r":
                            raw = conn.execute_command("GET", rkey)
                            got = parse_list(raw)
                            # Read-your-writes check inside the transaction
                            for expected_v in local_appends.get(k, []):
                                if expected_v not in got:
                                    ryw_bad = True
                            done_ops.append(("r", k, got))
                        else:
                            conn.execute_command("APPEND", rkey, ",%d" % val)
                            local_appends.setdefault(k, []).append(val)
                            done_ops.append(("append", k, val))

                    conn.execute_command("COMMITTX")
                    committed = True
                except redis.exceptions.ResponseError as e:
                    msg = str(e).splitlines()[0][:80]
                    with stats_lock:
                        err_counts[msg] = err_counts.get(msg, 0) + 1
                    if began:
                        try:
                            conn.execute_command("ABORTTX")
                        except Exception:
                            pass
                except Exception:
                    indeterminate = True
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = redis.Redis(host=host, port=port, single_connection_client=True,
                                       socket_timeout=10.0)

                if committed:
                    record("ok", wid, done_ops)
                    with stats_lock:
                        stats["ok"] += 1
                        if ryw_bad:
                            stats["ryw_errors"] += 1
                        for op in done_ops:
                            if op[0] == "append":
                                committed_appends[op[1]].add(op[2])
                elif indeterminate:
                    record("info", wid, list(plan))
                    with stats_lock:
                        stats["info"] += 1
                else:
                    record("fail", wid, list(plan))
                    with stats_lock:
                        stats["fail"] += 1
                        for op in plan:
                            if op[0] == "append":
                                aborted_appends[op[1]].add(op[2])
        finally:
            conn.close()

    # Pre-seed each key with an empty string so APPEND succeeds from the first tx.
    seed_conn = redis.Redis(host=host, port=port, socket_timeout=10.0)
    for k in range(num_keys):
        seed_conn.execute_command("SET", key_prefix + str(k), "")
    seed_conn.close()

    threads = [threading.Thread(target=worker, args=(w,)) for w in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Built-in final state check
    r = redis.Redis(host=host, port=port, socket_timeout=10.0)
    errors = []
    if stats["ok"] == 0:
        errors.append("no transactions committed")
    if stats["ryw_errors"] > 0:
        errors.append("read-your-writes violations: %d" % stats["ryw_errors"])

    for k in range(num_keys):
        raw = r.execute_command("GET", key_prefix + str(k))
        final_vals = parse_list(raw)
        if len(final_vals) != len(set(final_vals)):
            errors.append("key %d has duplicate values" % k)
        final_set = set(final_vals)
        missing = committed_appends[k] - final_set
        if missing:
            errors.append("key %d missing %d committed appends" % (k, len(missing)))
        leaked = aborted_appends[k] & final_set
        if leaked:
            errors.append("key %d leaked %d aborted appends" % (k, len(leaked)))
    r.close()

    edn_path = os.path.join(out_dir, "tx-%s.edn" % mode)
    with open(edn_path, "w") as f:
        for ev in events:
            f.write(format_edn_event(ev) + "\n")

    print("tx_elle [%s]: ok=%d fail=%d info=%d events=%d" % (
        mode, stats["ok"], stats["fail"], stats["info"], len(events)
    ))
    if err_counts:
        top = sorted(err_counts.items(), key=lambda kv: -kv[1])[:5]
        print("  errors: %s" % ", ".join("%s (%d)" % (m, c) for m, c in top))

    if errors:
        for e in errors:
            print("  FAIL: %s" % e)
        return False

    if elle_jar:
        elle_dir = os.path.join(out_dir, "elle-%s" % mode)
        os.makedirs(elle_dir, exist_ok=True)
        out_json = os.path.join(elle_dir, "elle.json")
        out_log = os.path.join(elle_dir, "elle.log")
        java_env = {k: v for k, v in os.environ.items() if k != "LD_PRELOAD"}
        proc = subprocess.run(
            ["java", "-Xmx4g", "-jar", elle_jar,
             "-m", "list-append", "-f", "edn", "-v", "json",
             "-d", elle_dir, edn_path],
            capture_output=True, text=True, env=java_env
        )
        with open(out_json, "w") as f:
            f.write(proc.stdout)
        with open(out_log, "w") as f:
            f.write(proc.stderr)
        try:
            text = proc.stdout
            res = json.loads(text[text.index("{"):])
        except Exception as e:
            print("  FAIL: elle-cli produced no JSON (rc=%d): %s" % (proc.returncode, e))
            return False
        if res.get("valid?") is not True:
            print("  FAIL: elle valid?=%s anomalies=%s" % (
                res.get("valid?"), res.get("anomaly-types")
            ))
            return False
        print("  elle [%s]: valid (strict-serializable)" % mode)
    return True


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--barchd", help="path to barchd binary to spawn locally")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--mode", choices=["serializable", "pessimistic", "both"], default="both")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--txns", type=int, default=80, help="transactions per worker")
    ap.add_argument("--keys", type=int, default=5)
    ap.add_argument("--seed", type=int, default=1077)
    ap.add_argument("--out", help="directory for EDN and Elle output")
    ap.add_argument("--elle", default=os.environ.get("ELLE", ""), help="path to elle-cli standalone jar")
    args = ap.parse_args()

    if args.barchd and not os.path.exists(args.barchd):
        print("SKIP: no barchd at %s" % args.barchd)
        return 77     # skipped: SKIP_RETURN_CODE, as test/scale.py SKIPPED

    out_dir = args.out or tempfile.mkdtemp(prefix="barch-tx-elle-")
    os.makedirs(out_dir, exist_ok=True)
    srv = None
    data_dir = None

    try:
        host = args.host
        port = args.port
        if args.barchd:
            if not port:
                port = pick_port()
            data_dir = tempfile.mkdtemp(prefix="barch-tx-elle-data-")
            log_path = os.path.join(out_dir, "barchd.log")
            log_f = open(log_path, "w")
            srv = subprocess.Popen(
                [args.barchd, "--port", str(port), "--dir", data_dir],
                stdout=log_f, stderr=subprocess.STDOUT
            )
            if not wait_ready(host, port):
                print("FAIL: barchd did not become ready on %s:%d (see %s)" % (host, port, log_path))
                return 1
        elif not port:
            port = 14000

        modes = ["serializable", "pessimistic"] if args.mode == "both" else [args.mode]
        ok = True
        for m in modes:
            if not run_mode(host, port, m, args.workers, args.txns, args.keys,
                            args.seed, out_dir, args.elle):
                ok = False
        return 0 if ok else 1
    finally:
        if srv is not None:
            srv.terminate()
            try:
                srv.wait(timeout=10)
            except subprocess.TimeoutExpired:
                srv.kill()
                srv.wait()
        if data_dir:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
