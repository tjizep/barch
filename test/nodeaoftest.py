# The default space keeps a change log when node_aof is on - TODO 1004.
#
# The default space, `node`, takes no per space settings, so `node.aof` can't be
# set and it never kept a log. Writes made without USE - the CDC sink's keys
# among them - lived only until the next save. A SIGKILL lost them.
#
# Checked, against barchd:
#   - with node_aof on, writes to the default space come back after a SIGKILL
#   - a delete and an overwrite come back the same way
#   - so does a write a function in another space makes, the CDC sink's path
#   - without node_aof, aof_dir alone still gives the default space no log
import glob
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
PORT = scale.port(default=14530)

BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "nodeaof_data")
LOGS = os.path.join(os.getcwd(), "nodeaof_logs")
QUIET = ["-c", "save_interval=86400000", "-c", "max_modifications_before_save=1000000000"]
WITH_LOG = ["-c", "aof_dir=" + LOGS, "-c", "aof_durability=each"]
NODE_LOG = WITH_LOG + ["-c", "node_aof=on"]
KEYS = 500


def start(args):
    p = subprocess.Popen([BINARY, "--port", str(PORT), "--bind", "127.0.0.1",
                          "--dir", DATA, "--no-save-on-exit"] + args,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    end = time.time() + 60
    while time.time() < end:
        if p.poll() is not None:
            raise AssertionError("barchd exited with %s" % p.returncode)
        try:
            socket.create_connection(("127.0.0.1", PORT), timeout=0.5).close()
            return p
        except OSError:
            time.sleep(0.1)
    p.kill()
    raise AssertionError("barchd did not listen on %d" % PORT)


def kill(p):
    p.send_signal(signal.SIGKILL)
    p.wait(timeout=30)


def client():
    return redis.Redis(host="127.0.0.1", port=PORT, protocol=2, socket_timeout=60)


def fresh():
    for d in (DATA, LOGS):
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)


def node_logs():
    return glob.glob(os.path.join(LOGS, "node*.aof"))


failures = 0


def check(ok, what):
    global failures
    print("  %-66s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


print("node_aof on: default space writes survive a SIGKILL", flush=True)
fresh()
p = start(QUIET + NODE_LOG)
try:
    r = client()
    r.set("kept", "saved")
    r.set("gone", "saved")
    r.execute_command("SAVE")
    for i in range(KEYS):
        r.set("k%d" % i, "v%d" % i)             # in the log only
    r.set("kept", "newer")
    r.delete("gone")
    # the CDC sink's path: a function in another space writes the default one
    fn = redis.Redis(host="127.0.0.1", port=PORT, protocol=2, single_connection_client=True,
                     socket_timeout=None, retry=None)
    fn.execute_command("USE", "sink")
    fn.execute_command("SETF", "w", "function call(k) barch.space['0']:set(k, 'f') end")
    fn.execute_command("w", "byfn")
    check(r.get("byfn") == b"f", "a function wrote the default space (%r)" % r.get("byfn"))
    check(len(node_logs()) == 1, "the default space has a log (%s)" % os.listdir(LOGS))
finally:
    kill(p)
p = start(QUIET + NODE_LOG)
try:
    r = client()
    got = r.mget(["k%d" % i for i in range(KEYS)])
    lost = sum(1 for i, v in enumerate(got) if v != ("v%d" % i).encode())
    check(lost == 0, "every write since the save is back (%d of %d lost)" % (lost, KEYS))
    check(r.get("kept") == b"newer", "an overwrite is back (%r)" % r.get("kept"))
    check(r.get("gone") is None, "a delete is back (%r)" % r.get("gone"))
    check(r.get("byfn") == b"f", "a function's write is back (%r)" % r.get("byfn"))
finally:
    kill(p)

print("node_aof off: aof_dir alone gives the default space no log", flush=True)
fresh()
p = start(QUIET + WITH_LOG)
try:
    client().set("k", "v")
    check(not node_logs(), "no log for the default space (%s)" % os.listdir(LOGS))
finally:
    kill(p)

if failures:
    print("default space change log test: %d FAILED" % failures)
    sys.exit(1)
print("default space change log test passed")
