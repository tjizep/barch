import os
import time

import scale

import redis
import barch

# TODO 1005: a fast publisher starved the queue consumer. Every push woke it,
# every wake queued a tick, and every tick compiled all the queue declarations
# twice. The CDC path pushes once a change, so under load the consumer spent its
# time compiling and fell minutes behind.
#
# Checked: draining N pushes reads the declarations a fixed number of times, not
# a number that grows with N. QUEUE STATUS shows the count as reads=. Its own
# reads are not counted, so polling it does not move the number.

scale.workdir()

PORT = scale.port(default=14570)
QDIR = os.path.join(os.getcwd(), "queuereads")
N = 200

# a queue file left by an earlier run would be delivered too
if os.path.isdir(QDIR):
    for f in os.listdir(QDIR):
        os.remove(os.path.join(QDIR, f))

print("start queue declaration reads test")
barch.start("0.0.0.0", PORT)
barch.ping("127.0.0.1", PORT)
r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2)
r.execute_command("FLUSHDB")
r.execute_command("configuration:FLUSHDB")
assert r.execute_command("CONFIG", "SET", "queue_dir", QDIR) == b"OK"

failures = []


def check(ok, what):
    print("  %-66s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures.append(what)


def wait_until(pred, timeout=60.0, step=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return True
        time.sleep(step)
    return pred()


def status_of(name):
    for line in r.execute_command("QUEUE", "STATUS").decode().splitlines():
        if (" name=%s " % name) in line + " ":
            return dict(kv.split("=", 1) for kv in line.split(" ") if "=" in kv)
    return {}


try:
    # not COUNT: that name is taken, and the queue would call the wrong thing
    assert r.execute_command("SETF", "TALLY", '''
        function call(message, sequence, attempts)
            local n = tonumber(barch.store.get("taken") or "0") or 0
            barch.store.set("taken", tostring(n + 1))
            return "ok"
        end
    ''') == b"OK"
    assert r.execute_command("configuration:SETF", "queues/fast", '''
        function transport()
            return {
                kind = "queue", name = "fast", space = "default",
                call = "TALLY", user = "default", durability = "timer",
                max_attempts = 3, poll = "1h"
            }
        end
    ''') == b"OK"
    # a disabled queue whose file is never opened must not make publish_views()
    # recompile declarations on every delivery - TODO 1291
    assert r.execute_command("configuration:SETF", "queues/idle_off", '''
        function transport()
            return {
                kind = "queue", name = "idle_off", space = "default",
                call = "TALLY", user = "default", durability = "timer",
                max_attempts = 3, poll = "1h", enabled = false
            }
        end
    ''') == b"OK"
    # one push and its delivery, so the queue file is open before counting
    r.execute_command("QUEUE", "PUSH", "fast", "first")
    check(wait_until(lambda: r.get("taken") == b"1"), "the first push was handled")
    check(wait_until(lambda: status_of("fast").get("waiting") == "0"), "and removed")
    before = int(status_of("fast").get("reads", "-1"))
    check(before >= 0, "QUEUE STATUS shows reads= (%d)" % before)

    print("draining %d pushes" % N)
    for i in range(N):
        r.execute_command("QUEUE", "PUSH", "fast", "m%d" % i)
    check(wait_until(lambda: r.get("taken") == str(N + 1).encode()),
          "every push was handled (%s)" % r.get("taken"))
    check(wait_until(lambda: status_of("fast").get("waiting") == "0"), "nothing left waiting")
    after = int(status_of("fast").get("reads", "-1"))
    made = after - before
    # the poll is an hour and nothing was declared, so nothing should read them
    check(made <= 2, "the declarations were read %d times for %d pushes" % (made, N))
finally:
    barch.stop()

print()
if failures:
    print("FAILURES: %d" % len(failures))
    for f in failures:
        print("  " + f)
    raise SystemExit(1)
print("all queue declaration reads checks pass")
