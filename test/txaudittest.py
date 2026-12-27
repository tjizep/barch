#!/usr/bin/env python3
"""
Client transaction & MVCC overlay audit regression tests - TODO 1201-1203, 1205, 1209-1210.

Checks:
  - COMMITTX with wrong arity does not drop locks, unlist status, or underflow tx_live (TODO 1201);
  - SET k val PX <short> expiring before COMMITTX erases pre-existing base value (TODO 1202);
  - unmodified read-through leaf expiring before COMMITTX keeps its read-time hash (TODO 1202);
  - rollback of a failed commit on a DEPENDS space evicts newly written keys instead of
    leaving a tombstone hiding the source (TODO 1203);
  - two parked pessimistic readers behind a writer both wake promptly on commit, and
    dropping a space while parked clears wait status (TODO 1205);
  - plain non-string writes (EXPIRE, PERSIST, SETRANGE, INCRBYFLOAT, RENAME, MSETNX)
    wait cleanly for a pessimistic lock instead of failing immediately with TXLOCKED (TODO 1209);
  - unordered scratch spaces (barch.art() with ordered_keys off) are emptied before
    pooling so the next call gets a clean map (TODO 1210).
"""
import os
import shutil
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402

scale.workdir()
PORT = scale.port(default=14980)
PORT_FAIL = scale.port(1, default=14981)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0


def check(ok, what):
    global failures
    print("  %-68s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def start_server(port, name, extra_args=None, env=None):
    data = os.path.join(os.getcwd(), name + "_data")
    shutil.rmtree(data, ignore_errors=True)
    os.makedirs(data, exist_ok=True)
    log = open(os.path.join(os.getcwd(), name + ".log"), "w")
    e = os.environ.copy()
    if env:
        e.update(env)
    cmd = [
        BINARY,
        "--port", str(port),
        "--bind", "127.0.0.1",
        "--dir", data,
        "--no-save-on-exit",
        "-c", "save_interval=86400000",
        "-c", "max_modifications_before_save=1000000000",
        "-c", "tx_lock_wait_ms=2500",
    ]
    if extra_args:
        cmd.extend(extra_args)
    p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, env=e)
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            c = redis.Redis(host="127.0.0.1", port=port, socket_timeout=5, decode_responses=True)
            if c.ping():
                c.close()
                return p, log
        except Exception:
            time.sleep(0.05)
    p.kill()
    log.close()
    raise RuntimeError("barchd on port %d did not start" % port)


def stop_server(p, log):
    try:
        p.terminate()
        p.wait(timeout=10)
    except Exception:
        p.kill()
        p.wait(timeout=5)
    log.close()


def conn(port, space=None):
    c = redis.Redis(host="127.0.0.1", port=port, socket_timeout=10, decode_responses=True,
                    single_connection_client=True)
    c.response_callbacks.pop("INFO", None)
    if space:
        c.execute_command("USE", space)
    return c


def is_ok(r):
    return r in (True, "OK")


def run(c, *cmd):
    try:
        return c.execute_command(*cmd)
    except redis.ResponseError as e:
        return "ERR " + str(e)


def tx_info(c):
    raw = c.execute_command("INFO", "transactions")
    if isinstance(raw, bytes):
        raw = raw.decode()
    out = {}
    rows = []
    for line in str(raw).splitlines():
        if line.startswith("tx_"):
            k, _, v = line.partition(":")
            out[k] = v.strip()
        elif line.startswith("tx"):
            row = {}
            for part in line.split(":", 1)[1].split(","):
                k, _, v = part.partition("=")
                row[k.strip()] = v.strip()
            rows.append(row)
    return out, rows


proc, logf = start_server(PORT, "txaudit")
proc_fail, logf_fail = start_server(PORT_FAIL, "txaudit_fail", env={"BARCH_TEST_TX_FAIL_AT": "1"})

try:
    w = conn(PORT)

    print("1. COMMITTX wrong arity preserves locks, status, and tx_live (TODO 1201)")
    a = conn(PORT)
    b = conn(PORT)
    a.execute_command("SET", "arity_k", "init")
    check(run(a, "BEGINTX", "PESSIMISTIC") == "OK", "pessimistic tx begins")
    check(is_ok(run(a, "SET", "arity_k", "updated")), "tx locks and writes arity_k")
    info1, rows1 = tx_info(w)
    check(info1.get("tx_live") == "1" and len(rows1) == 1, "tx_live is 1 before bad COMMITTX")
    bad = run(a, "COMMITTX", "extra_arg")
    check(bad.startswith("ERR") and "wrong number" in bad.lower(),
          "COMMITTX extra_arg returns wrong arity (%s)" % bad)
    info2, rows2 = tx_info(w)
    check(info2.get("tx_live") == "1" and len(rows2) == 1,
          "tx_live and listing stay intact after wrong-arity COMMITTX (%s, %d)" % (info2.get("tx_live"), len(rows2)))
    # Verify pessimistic lock is still held: plain write in another thread must wait until COMMITTX.
    plain_out = {}
    t0 = time.time()
    def plain_set():
        plain_out["r"] = run(b, "SET", "arity_k", "after")
        plain_out["t"] = time.time() - t0
    th = threading.Thread(target=plain_set)
    th.start()
    time.sleep(0.25)
    check("r" not in plain_out, "pessimistic lock still blocks plain writer after bad COMMITTX")
    check(run(a, "COMMITTX") == "OK", "subsequent valid COMMITTX succeeds")
    th.join(timeout=5)
    check(is_ok(plain_out.get("r")) and plain_out.get("t", 0) >= 0.2,
          "plain writer completes only after real COMMITTX (%.2fs)" % plain_out.get("t", 0))
    info3, rows3 = tx_info(w)
    check(info3.get("tx_live") == "0" and len(rows3) == 0,
          "tx_live returns to 0 with no underflow (%s)" % info3.get("tx_live"))
    a.close()
    b.close()

    print("2. Expired overlay writes and unmodified expiring reads (TODO 1202)")
    a = conn(PORT)
    w.execute_command("SET", "exp_w", "old_value")
    check(run(a, "BEGINTX") == "OK", "tx begins for short-TTL write")
    check(is_ok(run(a, "SET", "exp_w", "short_value", "PX", "80")), "SET exp_w with 80ms PX")
    time.sleep(0.16)
    check(run(a, "COMMITTX") == "OK", "COMMITTX succeeds after overlay leaf expired")
    check(w.get("exp_w") is None, "base key is erased instead of keeping old_value (%r)" % (w.get("exp_w"),))

    w.execute_command("SET", "exp_r", "live_val", "PX", "100")
    check(run(a, "BEGINTX", "PESSIMISTIC") == "OK", "pessimistic tx begins for expiring read")
    check(run(a, "GET", "exp_r") == "live_val", "read sees live value before expiry")
    time.sleep(0.18)
    cr = run(a, "COMMITTX")
    check("TXCONFLICT" in cr, "read key expiring before COMMITTX conflicts instead of hashing 0 (%s)" % cr)
    a.close()

    print("3. DEPENDS rollback evicts newly written key instead of shadowing source (TODO 1203)")
    wf = conn(PORT_FAIL)
    wf.execute_command("USE", "dep_src")
    wf.execute_command("SET", "k_inh", "from_source")
    wf.execute_command("USE", "dep_child")
    wf.execute_command("KSPACE", "DEPENDS", "dep_child", "ON", "dep_src")
    check(wf.get("k_inh") == "from_source", "child sees inherited key before tx")
    check(run(wf, "BEGINTX") == "OK", "tx begins in child space")
    check(is_ok(run(wf, "SET", "k_inh", "override")), "tx writes inherited key")
    check(is_ok(run(wf, "SET", "k_second", "boom")), "tx writes second key (triggers FAIL_AT=1)")
    fr = run(wf, "COMMITTX")
    check(fr.startswith("ERR"), "COMMITTX fails at write 1 (%s)" % fr)
    check(wf.get("k_inh") == "from_source",
          "rollback leaves inherited key visible from source (%r)" % (wf.get("k_inh"),))
    check(wf.get("k_second") is None, "second key not present after rollback")
    wf.close()

    print("4. Parked shared readers wake together, and drop-while-parked clears wait state (TODO 1205)")
    wr = conn(PORT)
    r1 = conn(PORT)
    r2 = conn(PORT)
    wr.execute_command("SET", "park_k", "v0")
    check(run(wr, "BEGINTX", "PESSIMISTIC") == "OK", "writer begins")
    check(is_ok(run(wr, "SET", "park_k", "v1")), "writer locks park_k exclusively")
    check(run(r1, "BEGINTX", "PESSIMISTIC") == "OK", "reader 1 begins")
    check(run(r2, "BEGINTX", "PESSIMISTIC") == "OK", "reader 2 begins")

    out1, out2 = {}, {}
    def do_read(c, out):
        t_start = time.time()
        out["v"] = run(c, "GET", "park_k")
        out["dt"] = time.time() - t_start

    t1 = threading.Thread(target=do_read, args=(r1, out1))
    t2 = threading.Thread(target=do_read, args=(r2, out2))
    t1.start()
    time.sleep(0.08)
    t2.start()
    time.sleep(0.15)
    check("v" not in out1 and "v" not in out2, "both readers parked behind writer")
    t_commit = time.time()
    check(run(wr, "COMMITTX") == "OK", "writer commits")
    t1.join(timeout=2.0)
    t2.join(timeout=2.0)
    elapsed = time.time() - t_commit
    check(out1.get("v") == "v1" and out2.get("v") == "v1" and elapsed < 1.0,
          "both readers wake promptly while both stay open (r1=%r, r2=%r, %.2fs)" %
          (out1.get("v"), out2.get("v"), elapsed))
    check(run(r1, "COMMITTX") == "OK", "reader 1 commits")
    check(run(r2, "COMMITTX") == "OK", "reader 2 commits")
    wr.close()
    r1.close()
    r2.close()

    # Drop space while a pessimistic tx is parked on a lock.
    d1 = conn(PORT, "drop_park")
    d2 = conn(PORT, "drop_park")
    d1.execute_command("SET", "dk", "1")
    check(run(d1, "BEGINTX", "PESSIMISTIC") == "OK", "holder begins in drop_park")
    check(is_ok(run(d1, "SET", "dk", "2")), "holder locks dk")
    check(run(d2, "BEGINTX", "PESSIMISTIC") == "OK", "waiter begins in drop_park")
    drop_out = {}
    td = threading.Thread(target=lambda: drop_out.__setitem__("r", run(d2, "GET", "dk")))
    td.start()
    time.sleep(0.2)
    check(is_ok(run(w, "KSPACE", "DROP", "drop_park")), "KSPACE DROP drop_park")
    td.join(timeout=3.0)
    check(drop_out.get("r", "").startswith("ERR"), "parked waiter refused on drop (%s)" % drop_out.get("r"))
    _, rows_after_drop = tx_info(w)
    still_waiting = [r for r in rows_after_drop if r.get("space") == "drop_park" and r.get("waiting")]
    check(len(still_waiting) == 0, "dropped space cleared parked waiter's INFO wait state (%r)" % (still_waiting,))
    run(d1, "ABORTTX")
    run(d2, "ABORTTX")
    d1.close()
    d2.close()

    print("5. Non-string plain writes wait for pessimistic locks instead of immediate TXLOCKED (TODO 1209)")
    for label, setup_cmds, plain_cmd, expect_ok in [
        ("EXPIRE", [("SET", "pw_exp", "val")], ("EXPIRE", "pw_exp", "60"), True),
        ("SETRANGE", [("SET", "pw_sr", "hello")], ("SETRANGE", "pw_sr", "0", "J"), 5),
        ("INCRBYFLOAT", [("SET", "pw_f", "10")], ("INCRBYFLOAT", "pw_f", "2.5"), 12.5),
        ("RENAME", [("SET", "pw_rn1", "v1")], ("RENAME", "pw_rn1", "pw_rn2"), True),
        ("MSETNX", [], ("MSETNX", "pw_mnx", "v1"), True),
    ]:
        h = conn(PORT)
        p = conn(PORT)
        for sc in setup_cmds:
            w.execute_command(*sc)
        key = plain_cmd[1]
        check(run(h, "BEGINTX", "PESSIMISTIC") == "OK", "%s: holder begins" % label)
        run(h, "GET", key)
        pout = {}
        t_s = time.time()
        def run_plain(pc=plain_cmd, po=pout, conn_p=p, ts=t_s):
            po["r"] = run(conn_p, *pc)
            po["dt"] = time.time() - ts
        tp = threading.Thread(target=run_plain)
        tp.start()
        time.sleep(0.2)
        check("r" not in pout, "%s: plain write waits while tx holds lock" % label)
        check(run(h, "COMMITTX") == "OK", "%s: holder commits" % label)
        tp.join(timeout=3.0)
        got = pout.get("r")
        if expect_ok is True:
            ok_val = got in (True, 1, "OK")
        elif isinstance(expect_ok, float):
            ok_val = not isinstance(got, str) or not got.startswith("ERR")
            if ok_val:
                ok_val = abs(float(got) - expect_ok) < 1e-6
        else:
            ok_val = got == expect_ok
        check(ok_val, "%s: plain write succeeds after commit (%r, %.2fs)" % (label, got, pout.get("dt", 0)))
        h.close()
        p.close()

    print("6. Unordered scratch space is emptied before pooling (TODO 1210)")
    w.execute_command("FLUSHDB")
    w.execute_command("CONFIG", "SET", "ordered_keys", "off")
    fn_src = """
function call()
    local a = barch.art()
    local before = a:size()
    a:set("k1", "v1")
    a:set("k2", "v2")
    return before
end
"""
    r_setf = run(w, "SETF", "scratch_check", fn_src)
    check(is_ok(r_setf), "install scratch_check function (%r)" % (r_setf,))
    first = run(w, "CALLF", "scratch_check")
    second = run(w, "CALLF", "scratch_check")
    third = run(w, "CALLF", "scratch_check")
    check(first == 0 and second == 0 and third == 0,
          "reused unordered barch.art() starts empty (%r, %r, %r)" % (first, second, third))

    w.close()
finally:
    stop_server(proc, logf)
    stop_server(proc_fail, logf_fail)

if failures:
    print("\n%d failure(s)" % failures)
    sys.exit(1)
print("\nall passed")
