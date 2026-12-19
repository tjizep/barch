"""
Phase 5 of MEMORY-STABILITY-PLAN.md: storage growth is not request work -
TODO 1116.

A write that grows the key index, a hash or a sorted set keeps that memory
after the request ends. maxmemory governs it. The request account counts
only what the command needs while it runs.

Each case sends many small writes in short pipelines, so each request needs
only a few KB of its own. Over the run the storage grows by megabytes. The
test reads barch_request_work_peak_bytes after each case and checks it stays
under PEAK_LIMIT. Before the fix the index resizes were charged to the
request that caused them. With these settings SET reached 266 KB, HSET
473 KB and ZADD 5.7 MB.

The peak never goes down, so each case is checked against the same limit.
"""
import os
import subprocess
import sys
import tempfile

import redis

import scale

scale.workdir()
PORT = scale.port(default=14116)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

ENTRIES = 60000         # enough for several index resizes in every shard
PIPELINE = 100          # commands per request batch
PEAK_LIMIT = 64 << 10   # well above one batch's own work, well below an index resize

failures = 0


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def client():
    return redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                       decode_responses=True)


def work(r):
    info = r.execute_command("INFO", "memory")
    return info["barch_request_work_peak_bytes"], info["barch_work_bytes"]


def batches(r, write):
    for start in range(0, ENTRIES, PIPELINE):
        p = r.pipeline(transaction=False)
        for i in range(start, min(ENTRIES, start + PIPELINE)):
            write(p, i)
        p.execute()


def case(r, name, write):
    batches(r, write)
    peak, live = work(r)
    check(peak <= PEAK_LIMIT, "%s: request peak %d bytes is at most %d" % (name, peak, PEAK_LIMIT))
    check(live == 0, "%s: no work bytes left after the requests (%d)" % (name, live))


def body():
    r = client()
    peak, _ = work(r)
    check(peak <= PEAK_LIMIT, "start: request peak %d bytes is at most %d" % (peak, PEAK_LIMIT))
    case(r, "SET", lambda p, i: p.set("k%d" % i, "v"))
    check(r.exists("k0", "k%d" % (ENTRIES - 1)) == 2, "SET: the keys are there")
    case(r, "HSET", lambda p, i: p.hset("h", "f%d" % i, "v"))
    check(r.hlen("h") == ENTRIES, "HSET: every field is there")
    case(r, "ZADD", lambda p, i: p.zadd("z", {"m%d" % i: i}))
    check(r.zcard("z") == ENTRIES, "ZADD: every member is there")
    case(r, "DEL", lambda p, i: p.delete("k%d" % i))
    check(r.exists("k0", "k%d" % (ENTRIES - 1)) == 0, "DEL: the keys are gone")
    check(r.hlen("h") == ENTRIES and r.zcard("z") == ENTRIES, "DEL: the hash and the sorted set are whole")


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
