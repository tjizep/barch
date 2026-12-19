"""
An old save's container fields in an unordered hash - TODO 1134.
Before TODO 1130 a script field write set the hashed flag, so a save could
hold a container key in an unordered space's hash. Reads now look for
container keys in the tree, so they missed it. A load moves them there.
The first server runs with BARCH_TEST_OLD_HASH_LAYOUT, which files container
keys the old way, and saves. The second runs without it and loads.
Checks, after the load and again after a second save and restart:
  - HGET, HGETALL and HLEN find the fields
  - LRANGE finds the list
  - a plain key is still there
  - DBSIZE matches a space written the new way
  - a field written after the load joins the old ones
When the tree and the hash both hold a key, the tree's copy is kept - TODO
1135. A first server writes fields the new way. The knob server loads them,
overwrites one and adds one; its writes go to the hash and don't see the
tree. A plain load then answers the tree's value for the overwritten field,
and finds the other two.
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14135)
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


def write(r):
    r.set("k", b"v")
    r.hset("h", mapping={"a": "1", "b": "2", "c": "3"})
    r.rpush("l", "x", "y")


def start(cwd, log, old):
    env = scale.barch_child_env()
    if old:
        env["BARCH_TEST_OLD_HASH_LAYOUT"] = "1"
    else:
        env.pop("BARCH_TEST_OLD_HASH_LAYOUT", None)
    proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd],
                            cwd=cwd, stdout=log, stderr=log, env=env)
    scale.wait_for_port(PORT, proc=proc)
    return proc


def stop(proc):
    proc.terminate()
    proc.wait()


def look(when, u, want_fields, want_size):
    got = u.hgetall("h")
    check(got == want_fields, "%s: HGETALL (%s)" % (when, got))
    check(u.hget("h", "a") == b"1", "%s: HGET h a" % when)
    check(u.hlen("h") == len(want_fields), "%s: HLEN %s" % (when, u.hlen("h")))
    check(u.lrange("l", 0, -1) == [b"x", b"y"], "%s: LRANGE" % when)
    check(u.get("k") == b"v", "%s: GET k" % when)
    size = u.dbsize()
    check(size == want_size, "%s: DBSIZE %d (want %d)" % (when, size, want_size))


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = start(cwd, log, False)
        try:
            b = space("both", False)
            b.set("k", b"v")
            b.hset("h", mapping={"a": "tree", "c": "tree only"})
            check(b.save(), "SAVE fields in the tree")
        finally:
            stop(proc)

        proc = start(cwd, log, True)
        try:
            write(space("old", False))
            b = space("both")
            b.hset("h", mapping={"a": "hash", "b": "hash only"})
            check(space("old").save(), "SAVE in the old layout")
        finally:
            stop(proc)

        three = {b"a": b"1", b"b": b"2", b"c": b"3"}
        four = dict(three)
        four[b"d"] = b"4"
        proc = start(cwd, log, False)
        try:
            fresh = space("fresh", False)
            write(fresh)
            want = fresh.dbsize()
            u = space("old")
            look("after the load", u, three, want)

            b = space("both")
            got = b.hgetall("h")
            want_both = {b"a": b"tree", b"b": b"hash only", b"c": b"tree only"}
            check(got == want_both, "both copies: HGETALL (%s)" % got)
            check(b.hget("h", "a") == b"tree", "both copies: HGET h a keeps the tree's")
            check(b.hlen("h") == 3, "both copies: HLEN %s" % b.hlen("h"))
            f = space("fresh_both", False)
            f.set("k", b"v")
            f.hset("h", mapping={"a": "tree", "b": "hash only", "c": "tree only"})
            check(b.dbsize() == f.dbsize(),
                  "both copies: DBSIZE %d (want %d)" % (b.dbsize(), f.dbsize()))
            u.hset("h", "d", "4")
            fresh.hset("h", "d", "4")
            want = fresh.dbsize()
            look("after a new field", u, four, want)
            check(u.save(), "SAVE in the new layout")
        finally:
            stop(proc)

        proc = start(cwd, log, False)
        try:
            look("after a second restart", space("old"), four, want)
        finally:
            stop(proc)
    if failures:
        print("FAILED: %d" % failures)
        sys.exit(1)
    print("all passed")


main()
