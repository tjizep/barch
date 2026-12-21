"""
MGET returns a compressed value as the bytes that were written - TODO 1122.
MGET read the leaf's stored bytes and never decompressed them, as GET does.
Once the background pass compressed a value, MGET answered with the zstd frame.
TestReplyKeep met it under the TSan job, which runs with compression on.
Checks:
  - COMPRESS changes the stored form of each key
  - MGET then returns every value as written, missing keys as nulls
  - GET agrees
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14122)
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


def main():
    keys = ["c%d" % i for i in range(40)]
    values = {k: b" ".join(b"order %d for customer %s: %d widgets, depot %d"
                           % (i, k.encode(), i % 13, i % 9) for i in range(200))
              for k in keys}
    asked = keys[:20] + ["missing"] + keys[20:]
    wanted = [values[k] for k in keys[:20]] + [None] + [values[k] for k in keys[20:]]
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            with redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None) as r:
                r.config_set("compression", "zstd")
                # With compression on and no eviction policy, each maintenance tick
                # compresses cold keys. A key it reached first makes COMPRESS answer
                # 0, which failed this under TSan - TODO 1151. volatile-ttl turns
                # that pass off and evicts nothing here: no key has a TTL.
                r.config_set("maxmemory-policy", "volatile-ttl")
                # COMPRESS answers 0 while the dictionary trains, so train it first.
                # Training takes about 512,000 bytes of samples
                for i in range(300):
                    r.execute_command("TRAIN", " ".join(
                        "order %d for customer %d: %d widgets, depot %d"
                        % (i * 40 + j, (i * 40 + j) * 7 % 101, j % 13, j % 9) for j in range(40)))
                check(r.execute_command("TRAIN") == 0, "the dictionary is trained")
                r.mset(values)
                check(r.mget(asked) == wanted, "MGET before COMPRESS")
                done = [r.execute_command("COMPRESS", k) for k in keys]
                check(done == [1] * len(keys), "COMPRESS stored every key compressed")
                got = r.mget(asked)
                bad = [k for k, g, w in zip(asked, got, wanted) if g != w]
                check(not bad, "MGET after COMPRESS returns the values (%d wrong)" % len(bad))
                check([r.get(k) for k in asked] == wanted, "GET after COMPRESS agrees")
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
