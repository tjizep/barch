# A queue that hands its handler a batch - TODO 1011.
#
# With batch = N the handler gets up to N messages in one call, as message,
# sequence, attempts for each, eldest first. A batch that fails is tried again
# one message at a time, so a bad message is counted and dead lettered on its
# own and the rest are not blamed.
#
# The queue is declared disabled while messages are pushed, then enabled. Every
# message is then in the file before the first delivery, so the batches have a
# known shape without waiting on the clock. A marker message pushed last is
# handled after everything ahead of it, which is what says the others had their
# turn.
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
PORT = scale.port(default=14973)

BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

ROOT = os.path.join(os.getcwd(), "queuebatch")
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


def calls(r, q):
    # one entry per call that succeeded: its messages, comma separated
    got = r.get("calls:" + q)
    return got.decode().split(";")[:-1] if got else []


def status(r, q):
    for line in r.execute_command("QUEUE", "STATUS").decode().splitlines():
        fields = dict(f.split("=", 1) for f in line.split() if "=" in f)
        if fields.get("name") == q:
            return fields
    raise AssertionError("no status for queue %s" % q)


def declare(r, q, enabled, extra=""):
    r.execute_command("configuration:SETF", "queues/" + q, '''
        function transport()
            return { kind = "queue", name = "%s", space = "default", call = "BTALLY",
                     user = "default", poll = "1h", enabled = %s %s }
        end''' % (q, "true" if enabled else "false", extra))


def push_then_enable(r, q, messages, extra):
    declare(r, q, False, extra)
    for m in messages:
        r.execute_command("QUEUE", "PUSH", q, m)
    declare(r, q, True, extra)
    last = messages[-1]
    assert wait_until(lambda: runs(r, last) >= 1), "%s was never handled" % last


def kill_and_start(p):
    p.kill()
    p.wait()
    return start()


print("start queue batch test with %s" % BINARY, flush=True)
p, r = start()
try:
    # Fails the whole call, before it writes anything, when the batch holds
    # "bad". Otherwise counts each message and logs the call.
    r.execute_command("SETF", "BTALLY", '''
        function call(...)
            local args = { ... }
            assert(#args % 3 == 0, "arguments come in threes")
            for i = 1, #args, 3 do
                if args[i] == "bad" then
                    error("bad message")
                end
            end
            local names = {}
            for i = 1, #args, 3 do
                local m = args[i]
                local k = "runs:" .. m
                barch.store.set(k, tostring(tonumber(barch.store.get(k) or "0") + 1))
                table.insert(names, m)
            end
            local q = args[1]:sub(1, 1)
            local k = "calls:" .. q
            barch.store.set(k, (barch.store.get(k) or "") .. table.concat(names, ",") .. ";")
            return "ok"
        end''')

    # --- 1. batches of four, in order ------------------------------------------------
    print("eleven messages go out as batches of four, in order", flush=True)
    msgs = ["o%02d" % i for i in range(1, 12)]
    push_then_enable(r, "o", msgs, ", batch = 4")
    got = calls(r, "o")
    want = [",".join(msgs[0:4]), ",".join(msgs[4:8]), ",".join(msgs[8:11])]
    assert got == want, "batches: %s, wanted %s" % (got, want)
    s = status(r, "o")
    assert s["batch"] == "4" and s["delivered"] == "11" and s["waiting"] == "0", s

    # --- 2. no batch is one at a time ------------------------------------------------
    print("a queue with no batch hands over one at a time", flush=True)
    push_then_enable(r, "n", ["n1", "n2", "n3"], "")
    assert calls(r, "n") == ["n1", "n2", "n3"], calls(r, "n")
    assert status(r, "n")["batch"] == "1"

    # --- 3. a failed batch goes one at a time ----------------------------------------
    print("a failed batch is tried one at a time, and only the bad one is dead", flush=True)
    push_then_enable(r, "f", ["f1", "f2", "bad", "f3", "f4", "f5"], ", batch = 4, max_attempts = 2")
    got = calls(r, "f")
    # f1..f3 were in the batch that failed; f4 and f5 were not
    assert got == ["f1", "f2", "f3", "f4,f5"], got
    assert [runs(r, m) for m in ("f1", "f2", "f3", "f4", "f5")] == [1] * 5
    s = status(r, "f")
    # the batch, then the bad message alone twice
    assert s["dead"] == "1" and s["failed"] == "3" and s["delivered"] == "5", s

    # --- 4. checkpoint durability over kill -9 ---------------------------------------
    print("a batch with no checkpoint comes back after a kill, and not after one", flush=True)
    push_then_enable(r, "k", ["k1", "k2", "k3", "k4", "k5"], ', batch = 4, durability = "checkpoint"')
    assert calls(r, "k") == ["k1,k2,k3,k4", "k5"], calls(r, "k")
    r.execute_command("SAVEALL")
    p, r = kill_and_start(p)
    r.execute_command("QUEUE", "PUSH", "k", "k6")
    assert wait_until(lambda: runs(r, "k6") == 1), "k6 was never handled"
    got = [runs(r, m) for m in ("k1", "k2", "k3", "k4", "k5")]
    assert got == [2] * 5, "every handled message should run again: %s" % got
    # the head of the batch cut short goes alone: its delivery was started
    assert calls(r, "k")[2] == "k1", calls(r, "k")

    assert r.execute_command("HSET", KEY, "pg", "lsn=1") == 1
    r.execute_command("SAVEALL")
    p, r = kill_and_start(p)
    r.execute_command("QUEUE", "PUSH", "k", "k7")
    assert wait_until(lambda: runs(r, "k7") == 1), "k7 was never handled"
    got = [runs(r, m) for m in ("k1", "k2", "k3", "k4", "k5", "k6")]
    assert got == [2, 2, 2, 2, 2, 1], "nothing before the checkpoint should run again: %s" % got

    # --- 5. a batch out of range is refused ------------------------------------------
    print("batch must be from 1 to 1000", flush=True)
    for bad in ("0", "1001", "1.5", '"four"'):
        try:
            declare(r, "x", True, ", batch = " + bad)
        except redis.ResponseError as e:
            assert "batch" in str(e), str(e)
            continue
        raise AssertionError("batch = %s was taken" % bad)
finally:
    p.send_signal(signal.SIGTERM)
    p.wait(timeout=60)

LOG.close()
with open(os.path.join(ROOT, "barchd.log"), errors="replace") as f:
    out = f.read()
assert "WARNING: ThreadSanitizer" not in out and "ERROR: AddressSanitizer" not in out, \
    out[out.find("Sanitizer") - 200:][:4000]
print("queue batch test passed")
