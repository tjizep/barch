# barch.store.mutex(name, fn) - TODO 1018.
#
# A lock on a name that holds no shard. Bodies with the same name run one at a
# time, and each may read and write any shard. A keyed locked region refuses a
# second shard, and the whole space region stops every other writer, so a record
# spread over shards had only the slow choice.
#
# What has to hold:
#   1. many clients doing a read-modify-write of two keys on different shards
#      under one name lose no update;
#   2. a whole space locked region running beside them finishes too: a mutex
#      holder waits only on shard locks, and a shard holder never waits on a mutex;
#   3. a body that raises gives the name back;
#   4. a mutex inside a mutex, a mutex inside a locked region, barch.call and
#      barch.queue inside one, and a mutex in a transaction are all refused,
#      saying why. A locked region inside a mutex runs.
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time

import scale
import redis

scale.workdir()
PORT = scale.port(default=14984)

BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

ROOT = os.path.join(os.getcwd(), "storemutex")
shutil.rmtree(ROOT, ignore_errors=True)
DATA = os.path.join(ROOT, "data")
os.makedirs(DATA)
LOG = open(os.path.join(ROOT, "barchd.log"), "w")

THREADS = 12
CALLS = scale.scaled(300)


def start():
    p = subprocess.Popen([BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", DATA],
                         stdout=LOG, stderr=subprocess.STDOUT)
    end = time.time() + 60
    while time.time() < end:
        assert p.poll() is None, "barchd exited with %s" % p.returncode
        try:
            socket.create_connection(("127.0.0.1", PORT), 0.5).close()
            return p
        except OSError:
            time.sleep(0.1)
    p.kill()
    raise AssertionError("barchd did not listen on %d" % PORT)


def client():
    return redis.Redis(host="127.0.0.1", port=PORT, protocol=2, socket_timeout=None)


def refused(r, cmd, words):
    try:
        got = r.execute_command(*cmd)
    except redis.ResponseError as e:
        assert words in str(e), "%s: %s" % (cmd, e)
        return
    raise AssertionError("%s was not refused: %r" % (cmd, got))


print("start store mutex test with %s" % BINARY, flush=True)
p = start()
try:
    r = client()
    # two keys on different shards, so a keyed region could not cover both
    r.execute_command("SETF", "SHARDOF", "function call(k) return barch.store.shardNumber(k) end")
    names = ["m%d" % i for i in range(64)]
    first = names[0]
    other = next(k for k in names
                 if r.execute_command("SHARDOF", k) != r.execute_command("SHARDOF", first))
    print("keys %s and %s are on shards %d and %d" % (
        first, other, r.execute_command("SHARDOF", first), r.execute_command("SHARDOF", other)),
        flush=True)

    r.execute_command("SETF", "MINCR", '''
        function call(a, b)
            return barch.store.mutex("pair", function()
                local x = tonumber(barch.store.get(a) or "0") + 1
                local y = tonumber(barch.store.get(b) or "0") + 1
                barch.store.set(a, tostring(x))
                barch.store.set(b, tostring(y))
                return x
            end)
        end''')
    r.execute_command("SETF", "LINCR", '''
        function call(k)
            return barch.store.locked(function()
                local x = tonumber(barch.store.get(k) or "0") + 1
                barch.store.set(k, tostring(x))
                return x
            end)
        end''')

    # --- 1 and 2. no lost update, no deadlock with a whole space region -----------
    print("%d clients x %d read-modify-writes across two shards" % (THREADS, CALLS), flush=True)
    errors = []

    def work(cmd, *args):
        c = client()
        try:
            for _ in range(CALLS):
                c.execute_command(cmd, *args)
        except Exception as e:  # noqa: BLE001 - reported below
            errors.append(repr(e))

    ts = [threading.Thread(target=work, args=("MINCR", first, other)) for _ in range(THREADS)]
    ts += [threading.Thread(target=work, args=("LINCR", "whole")) for _ in range(2)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert not errors, errors[:3]
    want = THREADS * CALLS
    got = (int(r.get(first)), int(r.get(other)), int(r.get("whole")))
    assert got == (want, want, 2 * CALLS), "counts %r, wanted %d, %d, %d" % (got, want, want, 2 * CALLS)

    # --- 3. a raise gives the name back -------------------------------------------
    print("a body that raises gives the name back", flush=True)
    r.execute_command("SETF", "MRAISE", '''
        function call() return barch.store.mutex("pair", function() error("inside") end) end''')
    refused(r, ("MRAISE",), "inside")
    assert r.execute_command("MINCR", first, other) == want + 1

    # --- 4. what may not run inside --------------------------------------------------
    print("refusals", flush=True)
    bodies = {
        "MNEST": ('barch.store.mutex("a", function() '
                  'return barch.store.mutex("b", function() return 1 end) end)', "inside a mutex"),
        "MINLOCKED": ('barch.store.locked(function() '
                      'return barch.store.mutex("a", function() return 1 end) end)',
                      "inside a locked region"),
        "MCALL": ('barch.store.mutex("a", function() return barch.call("SHARDOF", "x") end)',
                  "locked region"),
        "MQUEUE": ('barch.store.mutex("a", function() return barch.queue("q", "x") end)',
                   "locked region"),
    }
    for name, (body, words) in bodies.items():
        r.execute_command("SETF", name, "function call() return %s end" % body)
        refused(r, (name,), words)
    # a locked region inside a mutex is fine: it waits on shards, like any store call
    r.execute_command("SETF", "LOCKEDINM", 'function call() return barch.store.mutex("a", '
                      'function() return barch.store.locked(function() return 7 end) end) end')
    assert r.execute_command("LOCKEDINM") == 7
    # still free afterwards: none of them left the thread marked as inside
    assert r.execute_command("MINCR", first, other) == want + 2

    c = client()
    c.execute_command("BEGINTX")
    refused(c, ("MINCR", first, other), "transaction")
    c.execute_command("ABORTTX")
    assert r.execute_command("MINCR", first, other) == want + 3
finally:
    p.send_signal(signal.SIGTERM)
    p.wait(timeout=60)

LOG.close()
with open(os.path.join(ROOT, "barchd.log"), errors="replace") as f:
    out = f.read()
assert "WARNING: ThreadSanitizer" not in out and "ERROR: AddressSanitizer" not in out, \
    out[out.find("Sanitizer") - 200:][:4000]
print("store mutex test passed", flush=True)
