"""
INCRBYFLOAT and HINCRBYFLOAT on a sum that is not finite - TODO 1131.
The wrap check cast the double step to long long. Past 2^63 that cast is
undefined; on x86 it came out negative. A positive overflow was taken for an
integer wrap and answered "value is not a valid float". A negative one passed
the check and stored "-inf".
Checks, for each command and each sign:
  - the error is redis's "increment would produce NaN or Infinity"
  - the stored value does not change
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14129)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0
NAN_INF = "increment would produce NaN or Infinity"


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


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            r = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                            single_connection_client=True)
            for step in (1.7e308, -1.7e308):
                key = "k%+d" % (1 if step > 0 else -1)
                r.delete(key, "h")
                check(answer(lambda: r.incrbyfloat(key, step)) == step,
                      "INCRBYFLOAT %g starts the key" % step)
                was = r.get(key)
                got = answer(lambda: r.incrbyfloat(key, step))
                check(got == "error: " + NAN_INF, "INCRBYFLOAT %g again is refused (%s)" % (step, got))
                check(r.get(key) == was, "and the key keeps %s (%s)" % (was, r.get(key)))

                check(answer(lambda: r.hincrbyfloat("h", "f", step)) == step,
                      "HINCRBYFLOAT %g starts the field" % step)
                was = r.hget("h", "f")
                got = answer(lambda: r.hincrbyfloat("h", "f", step))
                check(got == "error: " + NAN_INF, "HINCRBYFLOAT %g again is refused (%s)" % (step, got))
                check(r.hget("h", "f") == was, "and the field keeps %s (%s)" % (was, r.hget("h", "f")))
            # a small step still adds
            r.set("s", "1.5")
            check(answer(lambda: r.incrbyfloat("s", 0.25)) == 1.75, "INCRBYFLOAT 0.25 still adds")
        finally:
            proc.terminate()
            proc.wait()
    if failures:
        print("FAILED: %d" % failures)
        sys.exit(1)
    print("all passed")


main()
