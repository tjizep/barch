"""
MGET skips a tombstone the way GET does - TODO 1123.
A space that DEPENDS on another keeps a tomb leaf for a key it deleted from the
base. GET reads the tomb as a miss. MGET pushed its value, an empty string.
Checks, in a space over a base that holds k0..k9, with k3 and k5 deleted above:
  - GET of a deleted key is nil
  - MGET gives nil for each deleted key and the base's value for the rest
  - the base still holds every key
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14123)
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


def space(name):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    decode_responses=True, single_connection_client=True)
    c.execute_command("USE", name)
    return c


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            base, top = space("tbase"), space("ttop")
            keys = ["k%d" % i for i in range(10)]
            for k in keys:
                base.set(k, "v" + k)
            base.execute_command("SPACES", "DEPENDS", "ttop", "ON", "tbase")
            top.delete("k3", "k5")
            want = [None if k in ("k3", "k5") else "v" + k for k in keys]

            check(top.get("k3") is None and top.get("k5") is None, "GET of a deleted key is nil")
            got = top.mget(keys)
            check(got == want, "MGET gives nil for the deleted keys (%s)" % got)
            got = top.mget(["k5", "missing", "k4", "k3"])
            check(got == [None, None, "vk4", None], "MGET in another order (%s)" % got)
            check(base.mget(keys) == ["v" + k for k in keys], "the base still holds every key")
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
