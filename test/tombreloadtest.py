"""
A load counts the tombstones it reads - TODO 1139.

A foreign source's miss leaves an empty tomb. In an unordered space the tomb
lives in the hash. A save keeps it, and a load reads it back. The load must
count it, or the shard's tomb count starts at zero while tombs exist:
  - DBSIZE counts the tombs as keys
  - a SET over a tomb throws "invalid tombstone count"
Mutation testing found that deleting the count in load_hash passed every test.

Checks, in an unordered space reading through the fake source:
  - three misses and one SET give DBSIZE 1
  - after a save and a restart, DBSIZE is still 1
  - a SET over a reloaded tomb works, and DBSIZE becomes 2
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14139)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SPACE = "tombreload"
MISSES = ["miss1", "miss2", "miss3"]
failures = 0


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def client(name):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True, decode_responses=True)
    c.execute_command("USE", name)
    return c


def answer(c, *args):
    try:
        return c.execute_command(*args)
    except redis.ResponseError as e:
        return "ERR " + str(e)


def start(cwd, log):
    proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd],
                            cwd=cwd, stdout=log, stderr=log, env=scale.barch_child_env())
    scale.wait_for_port(PORT, proc=proc)
    return proc


def stop(proc):
    proc.terminate()
    proc.wait()


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = start(cwd, log)
        try:
            conf = client("configuration")
            conf.execute_command("SET", SPACE + ".foreign", "fake")
            c = client(SPACE)
            c.execute_command("KSOPTIONS", "SET", "UNORDERED")
            check(c.set("k", "v"), "SET a plain key")
            for m in MISSES:
                check(c.get(m) is None, "GET %s misses in the source" % m)
            q = c.execute_command("FOREIGN", "FAKE", "QUERIES")
            check(q == len(MISSES), "the source was asked once per miss (%s)" % q)
            n = c.dbsize()
            check(n == 1, "DBSIZE leaves the cached misses out (%d)" % n)
            check(c.save(), "SAVE")
        finally:
            stop(proc)

        proc = start(cwd, log)
        try:
            c = client(SPACE)
            n = c.dbsize()
            check(n == 1, "after a restart, DBSIZE still leaves them out (%d)" % n)
            got = answer(c, "SET", MISSES[0], "back")
            check(got is True or got == "OK", "SET over a reloaded tomb (%r)" % (got,))
            check(c.get(MISSES[0]) == "back", "GET reads the new value")
            n = c.dbsize()
            check(n == 2, "DBSIZE counts the revived key (%d)" % n)
            got = answer(c, "DEL", MISSES[0])
            check(got == 1, "DEL the revived key (%r)" % (got,))
            n = c.dbsize()
            check(n == 1, "DBSIZE drops back to 1 (%d)" % n)
        finally:
            stop(proc)

    if failures:
        print("FAILED: %d check(s)" % failures)
        sys.exit(1)
    print("tombreloadtest: all checks passed")


if __name__ == "__main__":
    main()
