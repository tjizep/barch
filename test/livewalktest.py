"""
The key walks show what GET shows - TODO 1127.
A shard holds leaves a read must not see: tombs over a DEPENDS source, tombs
for keys a foreign store does not have, and keys past their expiry that the
sweep has not reached yet. GET skipped them. LB, UB, MIN, MAX, COUNT, RANDOMKEY
and RANGE each checked some of them, or none.
Checks, in a hash sharded and a range sharded space, for each kind:
  - KEYS, SCAN, RANGE, RANGE LIMIT, COUNT, MIN, MAX, LB, UB and RANDOMKEY
    answer with the live keys only
  - barch.store.range in a function does the same
  - an overdue key in a DEPENDS top hides the base's key of the same name, also
    for a walk that starts at it - TODO 1128
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14125)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0
HIDDEN = ["a0", "a3", "a9"]


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def space(name):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True, decode_responses=True)
    c.execute_command("USE", name)
    return c


def answer(c, *a):
    # the reply, or the error as text, so a failure shows what came back
    try:
        return c.execute_command(*a)
    except redis.ResponseError as e:
        return "error: %s" % e


def walks(c, live, what):
    live = sorted(live)
    got = answer(c, "KEYS", "*")
    check(sorted(got) == live, "%s: KEYS (%s)" % (what, got))
    got = answer(c, "KEYS", "*", "COUNT")
    check(got == len(live), "%s: KEYS COUNT (%s)" % (what, got))
    got = answer(c, "SCAN", "0", "MATCH", "*", "COUNT", "1000")
    check(sorted(got[1]) == live, "%s: SCAN (%s)" % (what, got))
    got = answer(c, "RANGE", "a", "z", "100")
    check(got == live, "%s: RANGE (%s)" % (what, got))
    got = answer(c, "RANGE", "a", "z", "LIMIT", "1", "100")
    check(got == live[1:], "%s: RANGE LIMIT 1 (%s)" % (what, got))
    got = answer(c, "COUNT", "a", "z")
    check(got == len(live), "%s: COUNT (%s)" % (what, got))
    got = answer(c, "MIN")
    check(got == live[0], "%s: MIN (%s)" % (what, got))
    got = answer(c, "MAX")
    check(got == live[-1], "%s: MAX (%s)" % (what, got))
    got = answer(c, "LB", "a0")
    check(got == live[0], "%s: LB a0 (%s)" % (what, got))
    got = answer(c, "UB", "a")
    check(got == live[0], "%s: UB a (%s)" % (what, got))
    got = answer(c, "LB", "a35")
    check(got == "a4", "%s: LB a35 (%s)" % (what, got))
    got = answer(c, "LB", "a5")
    check(got is None, "%s: LB a5 (%s)" % (what, got))
    got = answer(c, "UB", "a4")
    check(got is None, "%s: UB a4 (%s)" % (what, got))
    seen = {answer(c, "RANDOMKEY") for _ in range(200)}
    check(seen <= set(live), "%s: RANDOMKEY (%s)" % (what, sorted(map(str, seen))))
    # last: the function is a key of its own in the space
    c.execute_command("SETF", "walkrange",
                      "function call(lo, hi) return table.concat(barch.store.range(lo, hi, 100), ',') end")
    got = answer(c, "CALLF", "walkrange", "a", "z")
    check(got == ",".join(live), "%s: barch.store.range (%s)" % (what, got))


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            r = space("")
            # the overdue keys stay in the tree until the test is done
            r.config_set("maintenance_poll_delay", "3600000")
            conf = space("configuration")
            for kind in ("hash", "range"):
                names = ["%s_%s" % (n, kind) for n in ("base", "top", "fx", "exp")]
                for n in names:
                    conf.set(n + ".shards", "4")
                    if kind == "range":
                        conf.set(n + ".ordered", "1")
                        conf.set(n + ".range_sharded", "1")
                base, top, fx, ex = names
                conf.set(fx + ".foreign", "fake")

                # tombs over a DEPENDS source
                b = space(base)
                for k in ["a0", "a1", "a2", "a3", "a4", "a9"]:
                    b.set(k, "v" + k)
                b.execute_command("SPACES", "DEPENDS", top, "ON", base)
                t = space(top)
                check(t.delete(*HIDDEN) == 3, "%s: DEL through DEPENDS" % top)
                walks(t, ["a1", "a2", "a4"], top)

                # tombs for keys the foreign store does not have
                f = space(fx)
                f.execute_command("FOREIGN", "FAKE", "RESET")
                f.execute_command("FOREIGN", "FAKE", "SET", "a1", "w")
                f.execute_command("FOREIGN", "FAKE", "SET", "a4", "w")
                for k in ["a0", "a1", "a3", "a4", "a9"]:
                    f.get(k)
                walks(f, ["a1", "a4"], fx)

                # keys past their expiry the sweep has not reached
                e = space(ex)
                e.set("a1", "x")
                e.set("a4", "y")
                for k in HIDDEN:
                    e.set(k, "gone", pxat=1)
                walks(e, ["a1", "a4"], ex)

                # overdue keys in a DEPENDS top over live ones in the base - TODO 1128.
                # art's lower bound steps over an expired leaf, so a walk that starts
                # at one used to hand out the base's key instead
                ob, ot = "obase_" + kind, "otop_" + kind
                for n in (ob, ot):
                    conf.set(n + ".shards", "4")
                    if kind == "range":
                        conf.set(n + ".ordered", "1")
                        conf.set(n + ".range_sharded", "1")
                b = space(ob)
                for k in ["a1", "a2", "a3", "a4"]:
                    b.set(k, "v" + k)
                b.execute_command("SPACES", "DEPENDS", ot, "ON", ob)
                o = space(ot)
                for k in ["a2", "a3"]:
                    o.set(k, "gone", pxat=1)
                for k, want in (("a1", "va1"), ("a2", None), ("a3", None), ("a4", "va4")):
                    got = answer(o, "GET", k)
                    check(got == want, "%s: GET %s (%s)" % (ot, k, got))
                for a, want in ((("LB", "a2"), "a4"), (("LB", "a3"), "a4"), (("UB", "a1"), "a4"),
                                (("UB", "a2"), "a4"), (("RANGE", "a2", "z", "100"), ["a4"]),
                                (("RANGE", "a3", "z", "100"), ["a4"]), (("COUNT", "a2", "z"), 1),
                                (("COUNT", "a3", "a4"), 0)):
                    got = answer(o, *a)
                    check(got == want, "%s: %s (%s)" % (ot, " ".join(a), got))
                walks(o, ["a1", "a4"], ot)

            check(proc.poll() is None, "the server is still running")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                scale.stop_hung(proc, 15, 30, log=log.name)
    print("%d failures" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
