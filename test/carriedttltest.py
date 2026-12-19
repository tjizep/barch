"""
A copy onto a key that exists takes the source's TTL - TODO 1132.
MOVE, COPY, RENAME and SPACES MERGE built the target's options with keep_ttl
set. Onto an existing key, keep_ttl keeps the target's old expiry. So a key
copied without a TTL could still expire, and one with a TTL could lose it.
Checks, for COPY DB REPLACE, COPY REPLACE, RENAME and SPACES MERGE:
  - a source with a TTL onto a target without one: the target gets the TTL
  - a source without a TTL onto a target with one: the target has none
  - the value is the source's
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14131)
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


def client(name=None):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True)
    if name:
        c.execute_command("USE", name)
    return c


def both_ways(what, src, dst, copy):
    """copy is called once per case, after src holds 'a' and dst holds 'b'"""
    for src_ttl, dst_ttl in ((1000, None), (None, 1000)):
        src.delete("a")
        dst.delete("b")
        src.set("a", b"from-source", ex=src_ttl)
        dst.set("b", b"from-target", ex=dst_ttl)
        copy()
        got = dst.get("b")
        ttl = dst.ttl("b")
        if src_ttl:
            ok = 0 < ttl <= src_ttl
        else:
            ok = ttl == -1
        label = "TTL" if src_ttl else "no TTL"
        check(got == b"from-source", "%s, source with %s: value (%s)" % (what, label, got))
        check(ok, "%s, source with %s: target TTL (%s)" % (what, label, ttl))


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            r0 = client()
            r1 = client("db1")
            both_ways("COPY DB REPLACE", r0, r1,
                      lambda: r0.execute_command("COPY", "a", "b", "DB", "1", "REPLACE"))
            both_ways("COPY REPLACE", r0, r0,
                      lambda: r0.execute_command("COPY", "a", "b", "REPLACE"))
            both_ways("RENAME", r0, r0, lambda: r0.rename("a", "b"))

            ma = client("ma")
            mb = client("mb")
            # MERGE keeps the name: write the source's key as "b"
            for src_ttl, dst_ttl in ((1000, None), (None, 1000)):
                ma.delete("b")
                mb.delete("b")
                ma.set("b", b"from-source", ex=src_ttl)
                mb.set("b", b"from-target", ex=dst_ttl)
                check(ma.execute_command("SPACES", "MERGE", "ma", "INTO", "mb") == b"OK", "MERGE")
                got = mb.get("b")
                ttl = mb.ttl("b")
                ok = (0 < ttl <= src_ttl) if src_ttl else ttl == -1
                label = "TTL" if src_ttl else "no TTL"
                check(got == b"from-source", "MERGE, source with %s: value (%s)" % (label, got))
                check(ok, "MERGE, source with %s: target TTL (%s)" % (label, ttl))
        finally:
            proc.terminate()
            proc.wait()
    if failures:
        print("FAILED: %d" % failures)
        sys.exit(1)
    print("all passed")


main()
