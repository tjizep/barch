"""
A DEL in an unordered space that depends on another writes a tomb - TODO 1141.

A key the base space still has can't just be erased in the top space. The DEL
writes a tomb, which hides the base's copy. The ordered path did this. The
unordered path had three bugs:
  - a DEL of a key only the base has put the tomb in the tree, where an
    unordered read of a plain key doesn't look. DBSIZE missed the DEL and a
    second DEL answered 1.
  - a DEL of a local key whose new empty value fit in place never marked the
    tomb. GET then answered an empty string.
  - a DEL of a local key that needed a new leaf marked whatever leaf was
    written last, and barchd aborted.
The ordered space is the reference. Each step runs in both, and they must
agree. The same holds after a save and a restart.

A space that held only tombs came back from a restart in the configuration's
layout, not its own. DBSIZE then failed with "invalid tombstone count".

DBSIZE and EXISTS must agree too - TODO 1142. An unordered space added its
source's count to its own, so a key both spaces held counted twice, and a
tomb took one off a count that never had the key. EXISTS didn't look in the
source for a plain key.
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14142)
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


def client(name):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True, decode_responses=True)
    c.execute_command("USE", name)
    return c


def answer(space, *args):
    """A server that died answers with its error, so later checks fail, not the script."""
    try:
        return client(space).execute_command(*args)
    except (redis.ResponseError, redis.ConnectionError) as e:
        return "ERR " + str(e)


def start(cwd, log):
    proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd],
                            cwd=cwd, stdout=log, stderr=log, env=scale.barch_child_env())
    scale.wait_for_port(PORT, proc=proc)
    return proc


def stop(proc):
    proc.terminate()
    proc.wait()


KINDS = ["ORDERED", "UNORDERED"]


def both(what, *args, want=None):
    """Runs one command in each top space. They must agree, and match want."""
    got = {k: answer("top_" + k, *args) for k in KINDS}
    o, u = got["ORDERED"], got["UNORDERED"]
    if isinstance(o, list):
        o, u = sorted(o), sorted(u) if isinstance(u, list) else u
    failed = any(isinstance(v, str) and v.startswith("ERR ") for v in (o, u))
    ok = not failed and o == u and (want is None or o == want)
    check(ok, "%s: ordered %r, unordered %r" % (what, o, u))


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = start(cwd, log)
        try:
            for k in KINDS:
                base = client("base_" + k)
                base.set("a", "1")
                base.set("b", "2")
                base.set("c", "3")
                base.set("d", "4")
                top = client("top_" + k)
                top.execute_command("KSOPTIONS", "SET", k)
                top.execute_command("SPACES", "DEPENDS", "top_" + k, "ON", "base_" + k)

            both("DEL a key only the base has", "DEL", "a", want=1)
            both("GET it", "GET", "a", want=None)
            both("DEL it again", "DEL", "a", want=0)
            both("DBSIZE after one DEL", "DBSIZE", want=3)
            both("EXISTS a key only the base has", "EXISTS", "b", want=1)
            both("SET d over the base's d", "SET", "d", "5", want=True)
            both("DBSIZE with d in both", "DBSIZE", want=3)
            both("SET e, which only the top has", "SET", "e", "6", want=True)
            both("DBSIZE with e", "DBSIZE", want=4)
            both("DEL e", "DEL", "e", want=1)

            both("SET b with a same-length value", "SET", "b", "x", want=True)
            both("DEL b", "DEL", "b", want=1)
            both("GET b", "GET", "b", want=None)

            both("SET c with a longer value", "SET", "c", "longer", want=True)
            both("DEL c", "DEL", "c", want=1)
            both("GET c", "GET", "c", want=None)

            both("SET a over its tomb", "SET", "a", "z", want=True)
            both("GET a", "GET", "a", want="z")
            both("DEL a once more", "DEL", "a", want=1)

            both("EXISTS a b c d", "EXISTS", "a", "b", "c", "d", want=1)
            both("DBSIZE", "DBSIZE", want=1)
            both("KEYS", "KEYS", "*", want=["d"])
            for k in KINDS:
                for s in ("base_", "top_"):
                    check(answer(s + k, "SAVE") is True, "SAVE " + s + k)
        finally:
            stop(proc)

        proc = start(cwd, log)
        try:
            # DEPENDS isn't kept across a restart, so it's set up again. The
            # reloaded tombs must still hide the base's copies.
            for k in KINDS:
                answer("top_" + k, "SPACES", "DEPENDS", "top_" + k, "ON", "base_" + k)
            both("after a restart: GET a", "GET", "a", want=None)
            both("after a restart: GET b", "GET", "b", want=None)
            both("after a restart: GET c", "GET", "c", want=None)
            both("after a restart: DBSIZE", "DBSIZE", want=1)
            both("after a restart: EXISTS a b c d", "EXISTS", "a", "b", "c", "d", want=1)
            both("after a restart: KEYS", "KEYS", "*", want=["d"])
            both("after a restart: SET b over its tomb", "SET", "b", "y", want=True)
            both("after a restart: DBSIZE with b back", "DBSIZE", want=2)
            both("after a restart: DEL b", "DEL", "b", want=1)
            both("after a restart: GET b once more", "GET", "b", want=None)
            both("after a restart: DBSIZE at the end", "DBSIZE", want=1)
        finally:
            stop(proc)

    if failures:
        print("FAILED: %d check(s)" % failures)
        sys.exit(1)
    print("dependstombtest: all checks passed")


if __name__ == "__main__":
    main()
