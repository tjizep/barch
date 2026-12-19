"""
DBSIZE counts container entries in an unordered space - TODO 1133.
An unordered space keeps plain keys in its hash and container entries in its
tree. DBSIZE counted the hash only, so HSET, RPUSH and ZADD left it alone.
An ordered space counts each stored key, entries included.
Checks:
  - after each write, DBSIZE is the same in an ordered and an unordered space
  - B.SIZE agrees with it
  - a removed entry and a deleted container lower it
  - a save and a restart give the same count
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14133)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def space(name, ordered=None):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True)
    c.execute_command("USE", name)
    if ordered is not None:
        c.execute_command("KSOPTIONS", "SET", "ORDERED" if ordered else "UNORDERED")
    return c


STEPS = [
    ("SET", lambda r: r.set("k", b"v")),
    ("HSET three fields", lambda r: r.hset("h", mapping={"a": 1, "b": 2, "c": 3})),
    ("RPUSH two", lambda r: r.rpush("l", "x", "y")),
    ("ZADD one", lambda r: r.zadd("z", {"m": 1})),
    ("HDEL one field", lambda r: r.hdel("h", "a")),
    ("DEL the hash", lambda r: r.delete("h")),
]


def start(cwd, log):
    proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd],
                            cwd=cwd, stdout=log, stderr=log, env=scale.barch_child_env())
    scale.wait_for_port(PORT, proc=proc)
    return proc


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = start(cwd, log)
        try:
            o = space("dso", True)
            u = space("dsu", False)
            for what, step in STEPS:
                step(o)
                step(u)
                so, su = o.dbsize(), u.dbsize()
                check(so == su, "%s: DBSIZE ordered %d, unordered %d" % (what, so, su))
                bs = u.execute_command("SIZE")
                check(bs == su, "%s: SIZE agrees in unordered (%s)" % (what, bs))
            want = o.dbsize()
            check(u.save(), "SAVE")
        finally:
            proc.terminate()
            proc.wait()
        proc = start(cwd, log)
        try:
            u = space("dsu")
            got = u.dbsize()
            check(got == want, "after a restart, unordered DBSIZE %d (want %d)" % (got, want))
        finally:
            proc.terminate()
            proc.wait()
    if failures:
        print("FAILED: %d" % failures)
        sys.exit(1)
    print("all passed")


main()
