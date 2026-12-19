"""
The shard files a key in the hash or the tree by its own ordered flag - TODO 1130.
An unordered space reads plain keys only from its hash. Every writer used to
pass that choice in, and one that passed the wrong flag left a key no read
finds. SPACES MERGE did: it copied each leaf with the source space's flag.
Checks:
  - MERGE from an ordered space into an unordered one leaves keys that GET,
    EXISTS, DBSIZE and DEL see
  - MERGE from an unordered space into an ordered one does the same
  - a hash merged into an unordered space reads back
  - HGET, HEXISTS and HMGET read a field in an unordered space; they
    looked only in the hash, and a field lives in the tree
  - a field a script writes in an unordered space goes to the tree, where
    HGETALL walks
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14127)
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


def answer(f):
    # the reply, or the error as text, so a failure shows what came back
    try:
        return f()
    except redis.ResponseError as e:
        return "error: %s" % e


def space(name, ordered):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True)
    c.execute_command("USE", name)
    c.execute_command("KSOPTIONS", "SET", "ORDERED" if ordered else "UNORDERED")
    return c


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)

            # ordered into unordered
            osrc = space("osrc", True)
            udst = space("udst", False)
            osrc.set("k1", b"v1")
            osrc.set("k2", b"v2")
            osrc.hset("h", "f", b"hv")
            check(osrc.execute_command("SPACES", "MERGE", "osrc", "INTO", "udst") == b"OK",
                  "MERGE ordered into unordered")
            check(udst.get("k1") == b"v1", "GET finds a merged key in unordered")
            check(udst.exists("k1", "k2") == 2, "EXISTS finds both in unordered")
            check(udst.dbsize() >= 2, "DBSIZE counts them in unordered (%s)" % udst.dbsize())
            check(udst.hget("h", "f") == b"hv", "HGET reads a merged hash in unordered")
            check(udst.hgetall("h") == {b"f": b"hv"}, "HGETALL reads the merged hash")
            check(udst.delete("k1") == 1, "DEL removes a merged key in unordered")
            check(udst.get("k1") is None, "and it stays gone")

            # unordered into ordered
            usrc = space("usrc", False)
            odst = space("odst", True)
            usrc.set("k3", b"v3")
            check(usrc.execute_command("SPACES", "MERGE", "usrc", "INTO", "odst") == b"OK",
                  "MERGE unordered into ordered")
            check(odst.get("k3") == b"v3", "GET finds a merged key in ordered")
            check(odst.keys("*") == [b"k3"], "KEYS lists it in ordered")
            check(odst.dbsize() == 1, "DBSIZE counts it in ordered")

            # a hash in an unordered space, read field by field
            uh = space("uh", False)
            uh.hset("h", "f1", b"v1")
            check(uh.hget("h", "f1") == b"v1", "HGET reads a field in unordered")
            check(uh.hexists("h", "f1"), "HEXISTS finds a field in unordered")
            check(uh.hmget("h", ["f1", "nope"]) == [b"v1", None], "HMGET reads a field in unordered")
            # a script writing a field: the caller asked for the hash index
            check(uh.execute_command("SETF", "fset",
                                     "function call(h, f, v) barch.space['uh']:container(h)[f] = v return 1 end")
                  == b"OK", "SETF a field writer")
            check(answer(lambda: uh.execute_command("CALLF", "fset", "h", "f2", "v2")) == 1,
                  "CALLF writes a field")
            got = answer(lambda: uh.hgetall("h"))
            check(got == {b"f1": b"v1", b"f2": b"v2"},
                  "HGETALL sees a field a script wrote (%s)" % got)
            check(answer(lambda: uh.hget("h", "f2")) == b"v2", "HGET reads a field a script wrote")
        finally:
            proc.terminate()
            proc.wait()
    if failures:
        print("FAILED: %d" % failures)
        sys.exit(1)
    print("all passed")


main()
