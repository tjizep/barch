"""
A connection does not keep a large reply buffer after the reply is sent - TODO 1110.

Each RESP session has three reply buffers. They are swapped, not copied, so a
small reply reuses a block. Before the cap, each buffer kept the size of the
largest reply it had held until the connection closed: one 8 MiB MGET left
8.4 MB in used_memory. Now a buffer over 64 KiB is freed when it is cleared.

Checks:
  - an 8 MiB MGET on an open connection leaves used_memory where it was,
    once a small reply has followed it
  - the same after six of them, and after a pipeline of them
  - small replies still leave nothing behind
  - every reply is complete
"""
import os
import subprocess
import sys
import tempfile

import redis

import scale

scale.workdir()
PORT = scale.port(default=14110)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

# what one connection may still hold after the large replies: the three
# buffers at the cap, plus the INFO replies and counters around them
SLACK = 3 * 64 * 1024 + 64 * 1024

failures = 0


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def client():
    return redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None)


def main():
    keys = ["big%d" % i for i in range(128)]
    value = b"x" * (64 << 10)
    small = ["s%d" % i for i in range(32)]
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            with client() as r, client() as c:
                # The TSan job exports BARCH_COMPRESSION=zstd. Reads then decompress,
                # and the compression pass runs on its own, so used_memory moves for
                # reasons that aren't reply buffers - TODO 1144.
                r.config_set("compression", "none")
                r.mset({k: value for k in keys})
                r.mset({k: b"v" for k in small})
                c.ping()

                def used():
                    return r.info("memory")["used_memory"]

                before = used()
                check(c.mget(keys) == [value] * len(keys), "one 8 MiB MGET is complete")
                c.ping()
                grew = used() - before
                check(grew < SLACK, "one 8 MiB MGET: used_memory comes back (%+d)" % grew)

                for _ in range(5):
                    check(c.mget(keys) == [value] * len(keys), "another 8 MiB MGET is complete")
                c.ping()
                grew = used() - before
                check(grew < SLACK, "six 8 MiB MGETs: used_memory comes back (%+d)" % grew)

                # several large replies queued behind a write that is still out
                pipe = c.pipeline(transaction=False)
                for _ in range(4):
                    pipe.mget(keys)
                check(pipe.execute() == [[value] * len(keys)] * 4, "a pipeline of four is complete")
                c.ping()
                grew = used() - before
                check(grew < SLACK, "a pipeline of four: used_memory comes back (%+d)" % grew)

                settled = used()
                for _ in range(200):
                    c.mget(small)
                grew = used() - settled
                check(grew < 16 * 1024, "200 small MGETs add nothing to keep (%+d)" % grew)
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
