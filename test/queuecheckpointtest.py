# A queue with durability = checkpoint - TODO 1008.
#
# Such a queue never syncs on its own and holds its removals back. A write to
# the key named by checkpoint_key makes the removals so far final, after the
# handlers' writes are synced. Debezium keeps its offsets in that key, so it
# never acknowledges WAL whose messages could still be lost.
#
# A kill -9 keeps the page cache, but held removals live only in memory. So:
#   - handled messages with no checkpoint come back after a kill
#   - handled messages before a checkpoint do not
# Order is first in, first out, so a message pushed after the restart is
# handled after anything that came back. Its handler running is what says the
# others had their turn: no waiting on the clock for a count to settle.
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

import scale
import redis

scale.workdir()
PORT = scale.port(default=14972)

BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

ROOT = os.path.join(os.getcwd(), "queuecheckpoint")
shutil.rmtree(ROOT, ignore_errors=True)
DATA, QDIR = os.path.join(ROOT, "data"), os.path.join(ROOT, "queues")
os.makedirs(DATA)
os.makedirs(QDIR)
LOG = open(os.path.join(ROOT, "barchd.log"), "w")
KEY = "metadata:debezium:offsets"


def start():
    p = subprocess.Popen([BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", DATA,
                          "--config", "queue_dir=" + QDIR, "--config", "checkpoint_key=" + KEY],
                         stdout=LOG, stderr=subprocess.STDOUT)
    end = time.time() + 60
    while time.time() < end:
        assert p.poll() is None, "barchd exited with %s" % p.returncode
        try:
            socket.create_connection(("127.0.0.1", PORT), 0.5).close()
            return p, redis.Redis(host="127.0.0.1", port=PORT, protocol=2, socket_timeout=60)
        except OSError:
            time.sleep(0.1)
    p.kill()
    raise AssertionError("barchd did not listen on %d" % PORT)


def wait_until(pred, timeout=30.0):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.05)
    return pred()


def runs(r, m):
    got = r.get("runs:" + m)
    return int(got) if got else 0


def handled(r, m):
    # a marker message pushed now is handled after everything ahead of it
    r.execute_command("QUEUE", "PUSH", "cp", m)
    assert wait_until(lambda: runs(r, m) == 1), "%s was never handled" % m


def kill_and_start(p):
    p.kill()
    p.wait()
    return start()


print("start queue checkpoint test with %s" % BINARY, flush=True)
p, r = start()
try:
    r.execute_command("SETF", "TALLY", '''
        function call(message, sequence, attempts)
            local k = "runs:" .. message
            local n = tonumber(barch.store.get(k) or "0")
            barch.store.set(k, tostring(n + 1))
            return "ok"
        end''')
    r.execute_command("configuration:SETF", "queues/cp", '''
        function transport()
            return { kind = "queue", name = "cp", space = "default", call = "TALLY",
                     user = "default", durability = "checkpoint", poll = "1h" }
        end''')

    # --- 1. no checkpoint: handled messages come back after a kill ------------------
    print("handled messages with no checkpoint come back after a kill", flush=True)
    for m in ("a", "b", "c"):
        r.execute_command("QUEUE", "PUSH", "cp", m)
    handled(r, "x1")
    assert [runs(r, m) for m in "abc"] == [1, 1, 1], [runs(r, m) for m in "abc"]
    # the counts must outlive the kill too, or a second run looks like a first
    r.execute_command("SAVEALL")
    p, r = kill_and_start(p)
    handled(r, "x2")
    got = [runs(r, m) for m in ("a", "b", "c", "x1")]
    assert got == [2, 2, 2, 2], "a, b, c and x1 should each have run twice: %s" % got

    # --- 2. a checkpoint makes them final ------------------------------------------
    print("a write to the checkpoint key makes the removals final", flush=True)
    assert r.execute_command("HSET", KEY, "pg", "lsn=1") == 1
    r.execute_command("SAVEALL")
    p, r = kill_and_start(p)
    handled(r, "x3")
    got = [runs(r, m) for m in ("a", "b", "c", "x1", "x2")]
    assert got == [2, 2, 2, 2, 1], "nothing before the checkpoint should run again: %s" % got
    assert r.execute_command("HGET", KEY, "pg") == b"lsn=1"

    # --- 3. a write to another key is not a checkpoint ------------------------------
    print("a write to any other key is not a checkpoint", flush=True)
    r.execute_command("HSET", "other", "pg", "lsn=2")
    r.execute_command("SAVEALL")
    p, r = kill_and_start(p)
    handled(r, "x4")
    assert runs(r, "x3") == 2, "x3 had no checkpoint after it, so it runs again: %s" % runs(r, "x3")
    assert runs(r, "x2") == 1, runs(r, "x2")
finally:
    p.send_signal(signal.SIGTERM)
    p.wait(timeout=60)

LOG.close()
with open(os.path.join(ROOT, "barchd.log"), errors="replace") as f:
    out = f.read()
assert "WARNING: ThreadSanitizer" not in out and "ERROR: AddressSanitizer" not in out, \
    out[out.find("Sanitizer") - 200:][:4000]
print("queue checkpoint test passed")
