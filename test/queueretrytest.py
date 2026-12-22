# A queue waits before it tries a head again - TODO 1015.
#
# A handler that fails is tried again after a delay that starts small and
# doubles up to the queue's poll. Before, it went straight back round, and every
# push woke it again, so a handler that could not succeed used up max_attempts
# in milliseconds and the message was dead lettered.
#
# A handler user the server refuses is not the message's fault. The queue waits
# a poll with no attempt counted, and delivers once the user may call.
#
# No test here waits on the clock for its answer. The failing handler has
# max_attempts = 50 and a poll of an hour: with the delay that takes over a day
# to reach, without it a few milliseconds.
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
PORT = scale.port(default=14979)

BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

ROOT = os.path.join(os.getcwd(), "queueretry")
shutil.rmtree(ROOT, ignore_errors=True)
DATA, QDIR = os.path.join(ROOT, "data"), os.path.join(ROOT, "queues")
os.makedirs(DATA)
os.makedirs(QDIR)
LOG = open(os.path.join(ROOT, "barchd.log"), "w")


def start():
    p = subprocess.Popen([BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", DATA,
                          "--config", "queue_dir=" + QDIR],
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


def status(r, q):
    # last_error has spaces, so it is everything after its name
    for line in r.execute_command("QUEUE", "STATUS").decode().splitlines():
        head, _, err = line.partition(" last_error=")
        fields = dict(f.split("=", 1) for f in head.split() if "=" in f)
        if fields.get("name") == q:
            fields["last_error"] = err
            return fields
    raise AssertionError("no status for queue %s" % q)


def declare(r, q, call, user, poll, extra=""):
    r.execute_command("configuration:SETF", "queues/" + q, '''
        function transport()
            return { kind = "queue", name = "%s", space = "default", call = "%s",
                     user = "%s", poll = "%s" %s }
        end''' % (q, call, user, poll, extra))


print("start queue retry test with %s" % BINARY, flush=True)
p, r = start()
try:
    r.execute_command("SETF", "QOK", '''
        function call(m, seq, attempts)
            barch.store.set("done:" .. m, "1")
            return "ok"
        end''')
    r.execute_command("SETF", "QFAIL", '''
        function call(m, seq, attempts)
            error("always fails")
        end''')

    # --- 1. a refused user is blocked, not a failed attempt --------------------------
    print("a handler user without function rights leaves the message waiting", flush=True)
    r.execute_command("ACL", "SETUSER", "qnofn", "on", ">pw", "+read", "+write", "+keys", "+data")
    declare(r, "u", "QOK", "qnofn", "1s", ", max_attempts = 3")
    r.execute_command("QUEUE", "PUSH", "u", "u1")
    assert wait_until(lambda: "not authorized" in status(r, "u")["last_error"]), status(r, "u")
    # pushes wake the queue; none of them may count against the message
    for i in range(20):
        r.execute_command("QUEUE", "PUSH", "u", "u%d" % (i + 2))
    # the queue's thread publishes the counts, some time after a push - TODO 1155
    assert wait_until(lambda: status(r, "u")["waiting"] == "21"), status(r, "u")
    s = status(r, "u")
    assert s["failed"] == "0" and s["dead"] == "0" and s["waiting"] == "21", s
    print("granting the right delivers them", flush=True)
    r.execute_command("ACL", "SETUSER", "qnofn", "on", ">pw", "+read", "+write", "+keys", "+data", "+function")
    assert wait_until(lambda: status(r, "u")["delivered"] == "21"), status(r, "u")
    s = status(r, "u")
    assert s["failed"] == "0" and s["dead"] == "0" and r.get("done:u1") == b"1", s

    # --- 2. a failing handler waits between attempts ---------------------------------
    print("a handler that fails is not tried again at once", flush=True)
    declare(r, "f", "QFAIL", "default", "1h", ", max_attempts = 50")
    r.execute_command("QUEUE", "PUSH", "f", "f1")
    assert wait_until(lambda: int(status(r, "f")["failed"]) >= 1), status(r, "f")
    # each push wakes the queue, which used to try the head again
    for i in range(200):
        r.execute_command("QUEUE", "PUSH", "f", "g%d" % i)
    assert wait_until(lambda: status(r, "f")["waiting"] == "201"), status(r, "f")
    s = status(r, "f")
    # the delay doubles from 10 ms; 20 attempts would take hours
    assert s["dead"] == "0" and int(s["failed"]) < 20 and s["waiting"] == "201", s
finally:
    p.send_signal(signal.SIGTERM)
    p.wait(timeout=60)

LOG.close()
with open(os.path.join(ROOT, "barchd.log"), errors="replace") as f:
    out = f.read()
assert "WARNING: ThreadSanitizer" not in out and "ERROR: AddressSanitizer" not in out, \
    out[out.find("Sanitizer") - 200:][:4000]
print("queue retry test passed", flush=True)
