"""
A SAVE does not grow an empty arena's mapping - TODO 1108.

A save freezes each shard's arenas with begin() and ends with commit(). begin()
maps a copy-on-write region at least one physical page long. commit() grew the
main mapping to that size even when nothing was written. A shard with one key
has a leaf root and an empty nodes arena, so its first SAVE mapped 512 KiB that
stayed counted in used_memory.

Checks:
  - SAVE of one key leaves barch_vmm_bytes_allocated where it was, twice
  - the same with one key in each of many shards
  - writes after the SAVE go into the same shards and read back
  - a restart loads what was saved
"""
import os
import subprocess
import sys
import tempfile

import redis

import scale

scale.workdir()
PORT = scale.port(default=14108)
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


def mapped(r):
    return r.info("memory")["barch_vmm_bytes_allocated"]


def save_keeps_mapping(r, what):
    before = mapped(r)
    check(r.execute_command("SAVE") in ("OK", True), what + ": SAVE answers OK")
    first = mapped(r)
    check(first == before, "%s: first SAVE maps nothing (%d -> %d)" % (what, before, first))
    r.execute_command("SAVE")
    second = mapped(r)
    check(second == first, "%s: second SAVE maps nothing (%d -> %d)" % (what, first, second))


def run(cwd, body):
    with open(os.path.join(cwd, "server.log"), "ab") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            with client() as r:
                body(r)
            check(proc.poll() is None, "the server is still running")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                scale.stop_hung(proc, 15, 30, log=log.name)


def main():
    keys = ["k%d" % i for i in range(32)]
    more = ["m%d" % i for i in range(2000)]
    with tempfile.TemporaryDirectory() as one, tempfile.TemporaryDirectory() as many:
        def one_key(r):
            r.set("only", "v")
            save_keeps_mapping(r, "one key")
            check(r.get("only") == "v", "one key: reads back after SAVE")

        def many_shards(r):
            r.mset({k: "v" + k for k in keys})
            save_keeps_mapping(r, "32 keys")
            # nodes arenas left at size 0 by the SAVE now have to grow
            r.mset({k: "w" + k for k in more})
            check(r.mget(keys) == ["v" + k for k in keys], "32 keys: read back after SAVE")
            check(r.mget(more) == ["w" + k for k in more], "2000 later keys read back")
            check(r.execute_command("SAVE") in ("OK", True), "SAVE after the later keys")

        def reload(r):
            check(r.mget(keys) == ["v" + k for k in keys], "restart: the 32 keys load")
            check(r.mget(more) == ["w" + k for k in more], "restart: the 2000 keys load")

        run(one, one_key)
        run(many, many_shards)
        run(many, reload)
    print("%d failures" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
