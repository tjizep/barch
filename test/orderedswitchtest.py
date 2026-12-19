"""
A space that holds keys may not switch between ordered and unordered - TODO 1121.
The switch changes only the flag. The keys stay in the index they were written
to. A SET too large for the old leaf then freed a tree leaf the tree still
pointed at, or left a hashed leaf no index held. Reads answered "use after
free", KEYS listed a key twice, and defrag aborted.
Checks, for CONFIG SET ordered_keys, KSOPTIONS SET and KSPACE OPTION SET ORDERED:
  - the switch is refused while the space holds a key, and the key reads back
  - asking for what the space already is succeeds, keys or not
  - an empty space switches, and a SET too large for the old leaf then works
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14121)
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


def client():
    return redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                       decode_responses=True)


def refused(f):
    """refused, and the error says the space holds keys"""
    try:
        f()
    except redis.ResponseError as e:
        return "holds keys" in str(e)
    return False


def short(v):
    return None if v is None else (v[:1], len(v))


def whole(r, what):
    """the key reads back, is listed once, and a larger value replaces it"""
    check(r.get("p") == "a", "%s: the key still reads" % what)
    r.set("p", "b" * 5000)
    check(short(r.get("p")) == ("b", 5000), "%s: a larger value replaces it" % what)
    check(r.keys("*") == ["p"], "%s: KEYS lists it once" % what)
    r.delete("p")
    check(r.get("p") is None and r.dbsize() == 0, "%s: it deletes" % what)


def switch(r, name, to_unordered, to_ordered):
    """name: what the switch is; the two functions do it"""
    r.set("p", "a")
    check(refused(to_unordered), "%s: refused to unordered with a key" % name)
    whole(r, "%s, ordered" % name)

    to_unordered()
    r.set("p", "a")
    check(refused(to_ordered), "%s: refused to ordered with a key" % name)
    check(not refused(to_unordered), "%s: unordered again with a key is fine" % name)
    whole(r, "%s, unordered" % name)

    to_ordered()
    r.set("p", "a")
    check(not refused(to_ordered), "%s: ordered again with a key is fine" % name)
    whole(r, "%s, back to ordered" % name)


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            with client() as r:
                switch(r, "CONFIG SET",
                       lambda: r.execute_command("CONFIG", "SET", "ordered_keys", "no"),
                       lambda: r.execute_command("CONFIG", "SET", "ordered_keys", "yes"))
                switch(r, "KSOPTIONS",
                       lambda: r.execute_command("KSOPTIONS", "SET", "UNORDERED"),
                       lambda: r.execute_command("KSOPTIONS", "SET", "ORDERED"))
                switch(r, "KSPACE OPTION",
                       lambda: r.execute_command("KSPACE", "OPTION", "SET", "ORDERED", "OFF"),
                       lambda: r.execute_command("KSPACE", "OPTION", "SET", "ORDERED", "ON"))
            check(proc.poll() is None, "the server is still running")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    print("%d failures" % failures)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
