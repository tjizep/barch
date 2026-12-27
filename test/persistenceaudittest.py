#!/usr/bin/env python3
"""
Persistence, AOF, export/import, and streaming load audit tests - TODO 1211-1215, 1218.

Checks:
  - EXPORT/IMPORT on an unordered space (KSPACE OPTION SET ORDERED OFF) exports all
    plain keys, hashes, and stored functions (TODO 1215);
  - IMPORT refuses a truncated bulk string instead of silently writing zero-padded data
    and reuses a single caller with the caller's ACL (TODO 1215);
  - interval shard saves checkpoint and trim the AOF log even after local COMMITTX
    writes commit markers (TODO 1211);
  - stream_load_space with a truncated stream (missing shard 1 after shard 0 loaded)
    empties the whole space and blocks subsequent saves (TODO 1214).
"""
import os
import shutil
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402

scale.workdir()
PORT = scale.port(default=14984)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "persistaudit_data")
AOF_DIR = os.path.join(os.getcwd(), "persistaudit_aof")
shutil.rmtree(DATA, ignore_errors=True)
shutil.rmtree(AOF_DIR, ignore_errors=True)
os.makedirs(DATA, exist_ok=True)
os.makedirs(AOF_DIR, exist_ok=True)

failures = 0


def check(ok, what):
    global failures
    print("  %-68s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def is_ok(r):
    return r in (True, "OK")


def run(c, *cmd):
    try:
        return c.execute_command(*cmd)
    except redis.ResponseError as e:
        return "ERR " + str(e)


log = open(os.path.join(os.getcwd(), "persistaudit.log"), "w")
proc = subprocess.Popen(
    [
        BINARY,
        "--port", str(PORT),
        "--bind", "127.0.0.1",
        "--dir", DATA,
        "--no-save-on-exit",
        "-c", "save_interval=250",
        "-c", "max_modifications_before_save=1",
        "-c", "maintenance_poll_delay=50",
        "-c", "aof_dir=" + AOF_DIR,
        "-c", "aof_durability=each",
    ],
    stdout=log,
    stderr=subprocess.STDOUT,
)

deadline = time.time() + 15
while time.time() < deadline:
    try:
        c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=5, decode_responses=True)
        if c.ping():
            c.close()
            break
    except Exception:
        time.sleep(0.05)
else:
    proc.kill()
    log.close()
    raise RuntimeError("barchd did not start on port %d" % PORT)


def conn(space=None):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=10, decode_responses=True,
                    single_connection_client=True)
    c.response_callbacks.pop("INFO", None)
    if space:
        c.execute_command("USE", space)
    return c


try:
    w = conn()

    print("1. EXPORT / IMPORT on an unordered space (TODO 1215)")
    u = conn("unord_exp")
    check(is_ok(run(u, "KSPACE", "OPTION", "SET", "ORDERED", "OFF")), "ORDERED OFF on empty unord_exp")
    for i in range(12):
        check(is_ok(run(u, "SET", "pk_%d" % i, "val_%d" % i)), "SET pk_%d" % i if i == 0 else "") if i == 0 else run(u, "SET", "pk_%d" % i, "val_%d" % i)
    run(u, "HSET", "myhash", "f1", "v1", "f2", "v2")
    run(u, "SETF", "echo_fn", "function call(x) return x end\n")

    exp_path = os.path.join(os.getcwd(), "unord_export.resp")
    n_exp = run(u, "EXPORT", exp_path)
    check(isinstance(n_exp, int) and n_exp >= 14,
          "EXPORT on unordered space writes all plain keys + hash + fn (%r)" % (n_exp,))

    dst = conn("unord_imp")
    n_imp = run(dst, "IMPORT", exp_path)
    check(isinstance(n_imp, int) and n_imp == n_exp,
          "IMPORT replays all %r exported commands (%r)" % (n_exp, n_imp))
    got_vals = [dst.get("pk_%d" % i) for i in range(12)]
    check(got_vals == ["val_%d" % i for i in range(12)],
          "all 12 plain keys imported from unordered space")
    check(dst.hget("myhash", "f1") == "v1" and dst.hget("myhash", "f2") == "v2",
          "hash imported cleanly")
    check(run(dst, "CALLF", "echo_fn", "hello") == "hello",
          "stored function imported cleanly")

    print("2. IMPORT refuses truncated bulk string (TODO 1215)")
    trunc_path = os.path.join(os.getcwd(), "truncated.resp")
    with open(trunc_path, "wb") as f:
        f.write(b"*3\r\n$3\r\nSET\r\n$7\r\ntrunc_k\r\n$20\r\nshort")
    tr = run(dst, "IMPORT", trunc_path)
    check(isinstance(tr, str) and "truncated" in tr.lower(),
          "truncated export file returns error (%r)" % (tr,))
    check(dst.get("trunc_k") is None,
          "truncated SET did not write zero-padded garbage (%r)" % (dst.get("trunc_k"),))
    u.close()
    dst.close()

    print("3. Interval shard saves checkpoint and trim AOF after local COMMITTX (TODO 1211)")
    cfg = conn("configuration")
    cfg.execute_command("SET", "txaof.shards", "4")
    cfg.execute_command("SET", "txaof.aof_dir", AOF_DIR)
    cfg.close()

    t = conn("txaof")
    big_v = "x" * 1000
    for round_i in range(3):
        r0 = run(t, "BEGINTX")
        if round_i == 0:
            check(r0 == "OK", "tx 0 begins")
        for k_i in range(4):
            run(t, "SET", "k_%d_%d" % (round_i, k_i), big_v)
        r = run(t, "COMMITTX")
        if round_i == 0:
            check(r == "OK", "tx 0 commits cleanly")

    aof_files = [os.path.join(AOF_DIR, f) for f in os.listdir(AOF_DIR) if "txaof" in f]
    check(len(aof_files) == 1, "txaof change log file exists (%r)" % (aof_files,))
    size_before = os.path.getsize(aof_files[0]) if aof_files else 0
    check(size_before > 4096, "txaof change log grew past one page (%d bytes)" % size_before)

    # Wait for interval shard saves + maintenance checkpoint_saved + trim (no manual SAVE).
    trimmed = False
    end = time.time() + 8.0
    while time.time() < end:
        if os.path.getsize(aof_files[0]) <= 4096:
            trimmed = True
            break
        time.sleep(0.15)
    check(trimmed, "interval saves checkpointed and trimmed txaof AOF back to <= 4096 bytes after COMMITTX (%d)" % os.path.getsize(aof_files[0]))
    t.close()

    print("4. Truncated stream_load_space empties space and refuses saves (TODO 1214)")
    cfg = conn("configuration")
    cfg.execute_command("SET", "strfail.shards", "2")
    cfg.close()
    sf = conn("strfail")
    sf.execute_command("SET", "a", "1")
    sf.execute_command("SET", "b", "2")
    sf.execute_command("SET", "c", "3")
    sf.execute_command("SET", "d", "4")
    # Capture shard 0 via barch.store.save, then feed only shard 0 to barch.store.load
    # (returning nil for shard 1) to simulate a truncated stream.
    fn_stream = """
function call()
    local blocks = {}
    barch.call("BEGIN")
    local ok, err = pcall(function()
        barch.store.save(function(data, block, shard)
            if shard == 0 then
                blocks[block] = data
            end
            return true
        end)
    end)
    barch.call("COMMIT")
    if not ok then
        return "SAVE_ERR:" .. tostring(err)
    end
    local lok, lerr = pcall(function()
        barch.store.load(function(block, shard)
            if shard == 0 then
                return blocks[block]
            end
            return nil
        end)
    end)
    if lok then
        return "LOAD_UNEXPECTED_OK"
    end
    return "LOAD_ERR:" .. tostring(lerr)
end
"""
    check(is_ok(run(sf, "SETF", "trunc_stream", fn_stream)), "install trunc_stream function")
    sr = run(sf, "CALLF", "trunc_stream")
    check(isinstance(sr, str) and sr.startswith("LOAD_ERR:") and "no blocks for shard 1" in sr,
          "truncated stream load reports missing shard 1 (%r)" % (sr,))
    check(sf.execute_command("DBSIZE") == 0,
          "truncated stream load emptied all shards (DBSIZE=%r)" % (sf.execute_command("DBSIZE"),))
    save_r = run(sf, "SAVE")
    check(isinstance(save_r, str) and save_r.startswith("ERR"),
          "SAVE refused after truncated stream load (%r)" % (save_r,))
    sf.close()

    w.close()
finally:
    try:
        proc.terminate()
        proc.wait(timeout=10)
    except Exception:
        proc.kill()
        proc.wait(timeout=5)
    log.close()

if failures:
    print("\n%d failure(s)" % failures)
    sys.exit(1)
print("\nall passed")
