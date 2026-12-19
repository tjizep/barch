"""
A load notes that it read an expiring key - TODO 1140.

COUNT takes a shortcut when a shard holds no tomb, no source and no expiring
key: it reads the tree's node counts instead of walking the keys. Node counts
include keys past their expiry that the sweep has not reached yet. A shard
learns that it may hold an expiring key when the key is written, or when a load
reads one. If the load does not note it, a restart turns the shortcut back on,
and COUNT counts overdue keys.
Mutation testing found that deleting the note in load_hash passed every test.

`SET ... PXAT 1` stores a key that is overdue at once, and a long
maintenance_poll_delay keeps the sweep away, so no step waits on the clock.

Checks, in an ordered space:
  - two live keys and three overdue ones give COUNT 2
  - after a save and a restart, COUNT is still 2
  - KEYS shows the two live keys, before and after
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14141)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SPACE = "expiryreload"
LIVE = ["a1", "a4"]
OVERDUE = ["a0", "a3", "a9"]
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
    # the sweep must not take the overdue keys, from the first moment after a load
    proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                             "-c", "maintenance_poll_delay=3600000"],
                            cwd=cwd, stdout=log, stderr=log, env=scale.barch_child_env())
    scale.wait_for_port(PORT, proc=proc)
    return proc


def stop(proc):
    proc.terminate()
    proc.wait()


def counts(c, what):
    got = answer(c, "COUNT", "a", "z")
    check(got == len(LIVE), "%s: COUNT leaves the overdue keys out (%r)" % (what, got))
    got = answer(c, "KEYS", "*")
    check(isinstance(got, list) and sorted(got) == LIVE, "%s: KEYS shows the live keys (%r)" % (what, got))


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = start(cwd, log)
        try:
            c = client(SPACE)
            c.execute_command("KSOPTIONS", "SET", "ORDERED")
            for k in LIVE:
                c.set(k, "live")
            for k in OVERDUE:
                c.set(k, "gone", pxat=1)
            counts(c, "before the save")
            check(c.save(), "SAVE")
        finally:
            stop(proc)

        proc = start(cwd, log)
        try:
            c = client(SPACE)
            counts(c, "after a restart")
        finally:
            stop(proc)

    if failures:
        print("FAILED: %d check(s)" % failures)
        sys.exit(1)
    print("expiryreloadtest: all checks passed")


if __name__ == "__main__":
    main()
