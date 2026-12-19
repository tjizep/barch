"""
ZPOPMAX and ZMPOP MAX walk a sorted set from the top down - TODO 1117.

The walk steps back with the tree iterator's previous(). On a node with 48
children previous() answered the element it stood on, and the first step down
from a node's last child used a wrong key byte. ZPOPMAX of 600 members gave
w599 five times. A step back from the smallest key wrapped to the smallest key
again instead of answering false.

Each size puts a different node type under the score keys. Each pop takes
part of the set, or more than it holds, and must give the largest members in
order and leave the rest.
"""
import os
import subprocess
import sys
import tempfile

import redis

import scale

scale.workdir()
PORT = scale.port(default=14118)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SIZES = [1, 2, 3, 5, 15, 17, 40, 47, 49, 200, 255, 257, 600, 5000]

failures = 0


def check(ok, what):
    global failures
    if not ok:
        failures += 1
        print("  FAIL %s" % what, flush=True)


def pop(r, how, count):
    if how == "ZPOPMAX":
        return [(m, s) for m, s in r.zpopmax("z", count)]
    reply = r.execute_command("ZMPOP", 1, "z", "MAX", "COUNT", count)
    if not reply:
        return []
    return [(m, float(s)) for m, s in reply[1]]


def body():
    r = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    decode_responses=True)
    for size in SIZES:
        members = [("w%d" % i, float(i)) for i in range(size)]
        for how in ("ZPOPMAX", "ZMPOP"):
            for count in (1, size // 2 + 1, size + 3):
                r.delete("z")
                r.zadd("z", dict(members))
                got = pop(r, how, count)
                want = members[::-1][:count]
                left = r.zrange("z", 0, -1, withscores=True)
                check(got == want, "%s %d of %d: popped %r..." % (how, count, size, got[:4]))
                check(left == members[:size - len(want)],
                      "%s %d of %d: %d left, wanted %d" % (how, count, size, len(left),
                                                          size - len(want)))
    print("  %d sizes, %d failures" % (len(SIZES), failures))


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            body()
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
