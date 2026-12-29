#!/usr/bin/env python3
"""
Transactions, tx_locks, block_core, and lock_api audit tests - TODO 1243-1251.
"""
import os
import shutil
import socket
import subprocess
import sys
import threading
import time

import scale
import redis

scale.workdir()
PORT = scale.port(default=14998)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "txlocksaudit_data")
shutil.rmtree(DATA, ignore_errors=True)
os.makedirs(DATA, exist_ok=True)

LOG = open(os.path.join(os.getcwd(), "txlocksaudittest.log"), "w")
proc = subprocess.Popen(
    [BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", DATA,
     "--no-save-on-exit",
     "-c", "save_interval=86400000",
     "-c", "maintenance_poll_delay=50",
     "-c", "tx_lock_wait_ms=15000"],
    stdout=LOG, stderr=LOG,
)

end = time.time() + 60
while time.time() < end:
    if proc.poll() is not None:
        LOG.close()
        raise RuntimeError("barchd exited early with %s:\n%s"
                           % (proc.returncode, open(LOG.name).read()))
    try:
        socket.create_connection(("127.0.0.1", PORT), timeout=0.5).close()
        break
    except OSError:
        time.sleep(0.1)
else:
    proc.kill()
    raise RuntimeError("barchd did not listen on %d" % PORT)

failures = 0


def check(ok, what):
    global failures
    print("  %-72s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def conn(space=None, timeout=20):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=timeout,
                    decode_responses=True, single_connection_client=True)
    if space:
        c.execute_command("USE", space)
    return c


try:
    print("1. parked pessimistic tx lock refused immediately on KSPACE DROP (TODO 1243)", flush=True)
    c1 = conn("txdrop")
    c1.set("k", "v0")
    c1.execute_command("BEGINTX", "PESSIMISTIC")
    c1.set("k", "v1")

    res2 = []
    t0 = [0.0]

    def parker():
        c2 = conn("txdrop", timeout=10)
        try:
            c2.execute_command("BEGINTX", "PESSIMISTIC")
            t0[0] = time.time()
            c2.set("k", "v2")
            res2.append(("ok", None))
        except redis.ResponseError as e:
            res2.append(("err", str(e)))
        except Exception as e:
            res2.append(("exc", str(e)))
        finally:
            try:
                c2.execute_command("ABORTTX")
            except Exception:
                pass
            c2.close()

    th = threading.Thread(target=parker)
    th.start()
    time.sleep(0.25)
    check(th.is_alive(), "c2 is parked on k in txdrop")

    dropper = conn()
    t_drop = time.time()
    dropper.execute_command("KSPACE", "DROP", "txdrop")
    dropper.close()
    th.join(timeout=5)
    elapsed = time.time() - t_drop
    check(not th.is_alive() and elapsed < 3.0,
          "c2 woke promptly on KSPACE DROP instead of waiting 15s (%.2fs)" % elapsed)
    check(len(res2) == 1 and res2[0][0] == "err" and "dropped or unloaded" in res2[0][1],
          "c2 got dropped/unloaded error (got %r)" % (res2,))
    c1.execute_command("ABORTTX")
    c1.close()

    print("2. expired parked pessimistic exclusive waiter does not block readers (TODO 1245)", flush=True)
    adm = conn("txexp")
    adm.execute_command("CONFIG", "SET", "tx_max_age_ms", "400")
    adm.set("ek", "init")

    # c1 holds shared lock on ek; c2 parks to upgrade/write ek and expires past tx_max_age_ms
    a = conn("txexp")
    a.execute_command("BEGINTX", "PESSIMISTIC")
    a.get("ek")

    b_out = []

    def waiter_exp():
        b = conn("txexp", timeout=10)
        try:
            b.execute_command("BEGINTX", "PESSIMISTIC")
            b.set("ek", "should_abort")
            b_out.append(("ok", None))
        except redis.ResponseError as e:
            b_out.append(("err", str(e)))
            # Deliberately keep b open without ABORTTX yet to verify waits was cleaned up
            time.sleep(1.0)
        finally:
            try:
                b.execute_command("ABORTTX")
            except Exception:
                pass
            b.close()

    tb = threading.Thread(target=waiter_exp)
    tb.start()
    time.sleep(0.6)  # past 400ms tx_max_age_ms
    # Release a so b wakes and hits TXABORTED in tx_before()
    a.execute_command("ABORTTX")
    a.close()
    time.sleep(0.15)
    # Now a new pessimistic reader must read ek immediately (not block behind dead b)
    adm.execute_command("CONFIG", "SET", "tx_max_age_ms", "60000")
    r_chk = conn("txexp", timeout=5)
    t_r = time.time()
    r_chk.execute_command("BEGINTX", "PESSIMISTIC")
    got_ek = r_chk.get("ek")
    dt_r = time.time() - t_r
    r_chk.execute_command("ABORTTX")
    r_chk.close()
    tb.join(timeout=5)
    check(len(b_out) == 1 and b_out[0][0] == "err" and "TXABORTED" in b_out[0][1],
          "expired parked writer hit TXABORTED (got %r)" % (b_out,))
    check(got_ek == "init" and dt_r < 0.5,
          "new reader was not blocked by expired writer's stale wait (%.2fs, got %r)" % (dt_r, got_ek))
    adm.close()

    print("3. two parked GRAPH readers both wake when GRAPH writer commits (TODO 1246)", flush=True)
    g0 = conn("txgraph")
    g0.execute_command("GRAPH", "MKDIR", "/root")
    g0.execute_command("BEGINTX", "PESSIMISTIC")
    g0.execute_command("GRAPH", "MKDIR", "/root/a")

    g_res = []
    g_lock = threading.Lock()

    def graph_reader(idx):
        gr = conn("txgraph", timeout=10)
        try:
            gr.execute_command("BEGINTX", "PESSIMISTIC")
            val = gr.execute_command("GRAPH", "LS", "/root")
            gr.execute_command("COMMITTX")
            with g_lock:
                g_res.append((idx, "ok", val))
        except Exception as e:
            with g_lock:
                g_res.append((idx, "err", str(e)))
        finally:
            gr.close()

    tr1 = threading.Thread(target=graph_reader, args=(1,))
    tr2 = threading.Thread(target=graph_reader, args=(2,))
    tr1.start()
    tr2.start()
    time.sleep(0.25)
    check(tr1.is_alive() and tr2.is_alive(), "both GRAPH readers parked behind GRAPH writer")
    t_c = time.time()
    g0.execute_command("COMMITTX")
    g0.close()
    tr1.join(timeout=5)
    tr2.join(timeout=5)
    dt_g = time.time() - t_c
    check(not tr1.is_alive() and not tr2.is_alive() and dt_g < 2.0,
          "both GRAPH readers woke promptly after writer commit (%.2fs)" % dt_g)
    check(len(g_res) == 2 and all(x[1] == "ok" for x in g_res),
          "both GRAPH readers succeeded (got %r)" % (g_res,))

finally:
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    LOG.close()

if failures:
    print("tx locks audit test FAILED: %d" % failures, flush=True)
    sys.exit(1)
print("tx locks audit test ok", flush=True)
