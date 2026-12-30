#!/usr/bin/env python3
"""
ART core, node growth/shrink, key_range, dictionary_compressor, and glob audit tests - TODO 1264-1270.
"""
import os
import shutil
import socket
import subprocess
import sys
import time

import scale
import redis

scale.workdir()
PORT = scale.port(default=14990)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "artaudit_data")
shutil.rmtree(DATA, ignore_errors=True)
os.makedirs(DATA, exist_ok=True)

LOG = open(os.path.join(os.getcwd(), "artaudittest.log"), "w")
proc = subprocess.Popen(
    [BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", DATA,
     "--no-save-on-exit",
     "-c", "save_interval=86400000"],
    stdout=LOG, stderr=LOG,
)

end = time.time() + 60
while time.time() < end:
    if proc.poll() is not None:
        LOG.close()
        raise RuntimeError("barchd exited early with %s:\n%s"
                           % (proc.returncode, open(LOG.name).read()))
    try:
        socket.create_connection(("127.0.0.1", PORT), timeout=0.5).close()
        break
    except OSError:
        time.sleep(0.1)
else:
    proc.kill()
    raise RuntimeError("barchd did not listen on %d" % PORT)

failures = 0


def check(ok, what):
    global failures
    print("  %-72s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def conn(space=None, decode=True):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=20,
                    decode_responses=decode, single_connection_client=True)
    if space:
        c.execute_command("USE", space)
    return c


try:
    print("1. deep ART tree (> 64 levels) SET / GET / RANGE / DEL (TODO 1264)", flush=True)
    c = conn("deepart")
    # 80 keys sharing prefix 'a' * i + 'b' force an ART chain of depth >= 79 (> 64)
    deep_keys = [("a" * i) + "b" for i in range(80)]
    for i, k in enumerate(deep_keys):
        c.set(k, "val_%d" % i)
    ok_get = all(c.get(k) == "val_%d" % i for i, k in enumerate(deep_keys))
    check(ok_get, "GET succeeds for all 80 keys up to depth 80 without crashing")
    # Miss at depth > 64 must also work cleanly
    check(c.get(("a" * 80) + "z") is None, "GET miss past depth 80 returns None cleanly")
    check(c.get(("a" * 70) + "c") is None, "GET mid-chain miss at depth 70 returns None cleanly")
    rng = c.execute_command("RANGE", "a", "c")
    check(len(rng) == 80, "RANGE returns all 80 deep keys (got %d)" % len(rng))
    for k in deep_keys[40:]:
        c.delete(k)
    check(all(c.get(k) == "val_%d" % i for i, k in enumerate(deep_keys[:40])),
          "remaining 40 deep keys intact after deleting bottom half")
    check(all(c.get(k) is None for k in deep_keys[40:]),
          "deleted 40 deep keys gone")
    c.close()

    print("2. node48 -> node256 -> node48 growth and shrink integrity (TODO 1265)", flush=True)
    c2 = conn("wideart")
    # Force all 64 keys into shard 0 using a single shard space? Use 200 distinct
    # second bytes under a shared prefix on a 1-shard space so one node hits node256.
    cfg = conn("configuration")
    cfg.set("wideart1.shards", "1")
    cfg.close()
    w = conn("wideart1", decode=False)
    # 70 distinct second bytes under prefix "p" -> node4 -> node16 -> node48 -> node256
    wide_keys = [b"p" + bytes([b]) for b in range(33, 103)]
    for k in wide_keys:
        w.set(k, b"v_" + k)
    check(all(w.get(k) == b"v_" + k for k in wide_keys),
          "all 70 keys readable after node256 growth")
    # Delete 35 keys so node256 shrinks below 38 -> node48
    for k in wide_keys[:35]:
        w.delete(k)
    check(all(w.get(k) is None for k in wide_keys[:35]),
          "deleted 35 keys gone after node256 -> node48 shrink")
    check(all(w.get(k) == b"v_" + k for k in wide_keys[35:]),
          "surviving 35 keys intact after node256 -> node48 shrink")
    w.close()
    c2.close()

    print("3. RANGE large LIMIT + OFFSET does not overflow int64 (TODO 1268)", flush=True)
    cr = conn("rangeaudit")
    for i in range(20):
        cr.set("rk_%03d" % i, "v%d" % i)
    got_ovf = cr.execute_command("RANGE", "rk_000", "rk_999", "LIMIT", "5", "9223372036854775807")
    check(len(got_ovf) == 15,
          "RANGE with LIMIT 5 INT64_MAX returns 15 keys without UB (got %d)" % len(got_ovf))
    cr.close()

    print("4. TRAIN empty/tiny samples & DICTIONARY SET empty refused cleanly (TODO 1269)", flush=True)
    cd = conn("dictaudit")
    res_empty = cd.execute_command("TRAIN")
    check(res_empty > 0, "TRAIN with zero samples returns remaining bytes without crashing (got %r)" % (res_empty,))
    res_tiny = cd.execute_command("TRAIN", "abc")
    check(res_tiny > 0, "TRAIN with tiny (<10B) sample returns remaining bytes without crashing (got %r)" % (res_tiny,))
    # Feed one 200-byte sample then force TRAIN with no args; zstd fails cleanly and clears samples
    cd.execute_command("TRAIN", "a" * 200)
    res_force = cd.execute_command("TRAIN")
    check(res_force == res_empty, "forced TRAIN on insufficient samples fails cleanly and resets buffer (got %r)" % (res_force,))
    check(cd.execute_command("DICTIONARY", "GET") is None,
          "DICTIONARY GET is None after failed TRAIN")
    try:
        cd.execute_command("DICTIONARY", "SET", "")
        set_empty_ok = False
    except redis.ResponseError:
        set_empty_ok = True
    check(set_empty_ok, "DICTIONARY SET '' refused cleanly")
    cd.close()

    print("5. High-bit UTF-8 key glob matching (TODO 1270)", flush=True)
    cg = conn("globaudit", decode=False)
    cg.set(b"u_\xc3\xa9_1", b"one")
    cg.set(b"u_\xff_2", b"two")
    keys_hi = cg.execute_command("KEYS", b"u_[\xc0-\xff]*")
    check(len(keys_hi) == 2, "KEYS bracket range over high-bit bytes matches both keys (%r)" % (keys_hi,))
    cg.close()

finally:
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    LOG.close()

if failures:
    print("art audit test FAILED: %d" % failures, flush=True)
    sys.exit(1)
print("art audit test ok", flush=True)
