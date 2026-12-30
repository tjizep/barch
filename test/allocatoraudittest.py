#!/usr/bin/env python3
"""
Allocator, hash_arena, CoW, file-backed mapping, and defrag audit tests - TODO 1221-1229.

Checks against barchd:
  1. KSPACE DROP and BEGIN/DEL/ROLLBACK keep logical_allocated and bytes_in_free_lists
     balanced so repeated drops do not trip max_memory_bytes (TODO 1221).
  2. Per-space arena_dir/arena_map survives FLUSHDB (TODO 1227), growing a mapped
     arena after CONFIG SET arena_map off does not SIGBUS (TODO 1222), and loading
     a truncated/corrupted shard file fails cleanly without SIGBUS, abort, or hang
     (TODO 1222, 1228, 1229).
  3. Active defrag on an unordered space while memory_for_limit > max_memory_bytes
     does not throw OOM and lose keys on the page (TODO 1223).
  4. Freelist reuse after whole-page erasure and pop_last() reuses free blocks and
     shrinks trailing pages cleanly (TODO 1224, 1225, 1227).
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
PORT = scale.port(default=14988)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "allocaudit_data")
ARENA_DIR = os.path.join(os.getcwd(), "allocaudit_arena")
for d in (DATA, ARENA_DIR):
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, exist_ok=True)

LOG = open(os.path.join(os.getcwd(), "allocatoraudittest.log"), "w")
proc = subprocess.Popen(
    [BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", DATA,
     "--no-save-on-exit",
     "-c", "save_interval=86400000",
     "-c", "maintenance_poll_delay=50",
     "-c", "active_defrag=on",
     "-c", "eviction_policy=none"],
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


def conn(space=None):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=30,
                    decode_responses=True, single_connection_client=True)
    c.response_callbacks.pop("INFO", None)
    if space:
        c.execute_command("USE", space)
    return c


def get_stats(c):
    raw = c.execute_command("STATS")
    out = {}
    for i in range(0, len(raw) - 1, 2):
        k = raw[i]
        v = raw[i + 1]
        try:
            out[k] = int(v)
        except (ValueError, TypeError):
            out[k] = v
    return out


try:
    ctl = conn()

    print("1. KSPACE DROP and BEGIN/DEL/ROLLBACK keep global stats balanced (TODO 1221)")
    base = get_stats(ctl)
    base_logical = base["logical_allocated"]
    base_fl = base["bytes_in_free_lists"]
    val2k = "A" * 2048

    for rnd in range(3):
        sp = "dropleak_%d" % rnd
        cfg = conn("configuration")
        cfg.execute_command("SET", sp + ".shards", "1")
        cfg.close()
        c = conn(sp)
        pipe = c.pipeline(transaction=False)
        for i in range(400):
            pipe.execute_command(sp + ":SET", "k%04d" % i, val2k)
        pipe.execute()
        # Delete half so bytes_in_free_lists is also populated before DROP.
        pipe = c.pipeline(transaction=False)
        for i in range(0, 400, 2):
            pipe.execute_command(sp + ":DEL", "k%04d" % i)
        pipe.execute()
        c.close()
        ctl.execute_command("KSPACE", "DROP", sp)

    # Wait briefly for async session disconnect to release the dropped space's last ref.
    deadline = time.time() + 3.0
    while time.time() < deadline:
        after = get_stats(ctl)
        if abs(after["logical_allocated"] - base_logical) < 128 * 1024 and abs(after["bytes_in_free_lists"] - base_fl) < 8 * 1024:
            break
        time.sleep(0.05)
    after = get_stats(ctl)
    logical_drift = after["logical_allocated"] - base_logical
    fl_drift = after["bytes_in_free_lists"] - base_fl
    check(abs(logical_drift) < 128 * 1024,
          "logical_allocated returned near baseline after 3 KSPACE DROPs (drift=%d)" % logical_drift)
    check(abs(fl_drift) < 8 * 1024,
          "bytes_in_free_lists returned near baseline after 3 KSPACE DROPs (drift=%d)" % fl_drift)

    # Check BEGIN / DEL / ROLLBACK keeps bytes_in_free_lists balanced.
    cfg = conn("configuration")
    cfg.execute_command("SET", "rbfl.shards", "1")
    cfg.close()
    rb = conn("rbfl")
    for i in range(80):
        rb.execute_command("SET", "r%03d" % i, "B" * 512)
    before_rb_fl = get_stats(ctl)["bytes_in_free_lists"]
    rb.execute_command("BEGIN")
    for i in range(40):
        rb.execute_command("DEL", "r%03d" % i)
    mid_rb_fl = get_stats(ctl)["bytes_in_free_lists"]
    rb.execute_command("ROLLBACK")
    after_rb_fl = get_stats(ctl)["bytes_in_free_lists"]
    check(mid_rb_fl > before_rb_fl, "DEL inside BEGIN adds to bytes_in_free_lists (%d -> %d)" % (before_rb_fl, mid_rb_fl))
    check(after_rb_fl == before_rb_fl, "ROLLBACK restores bytes_in_free_lists (%d == %d)" % (after_rb_fl, before_rb_fl))
    rb.close()
    ctl.execute_command("KSPACE", "DROP", "rbfl")

    print("2. File-backed arena survives FLUSHDB, arena_map off grow, and corrupt LOAD (TODO 1222, 1227-1229)")
    cfg = conn("configuration")
    cfg.execute_command("SET", "fb.shards", "1")
    cfg.execute_command("SET", "fb.arena_dir", ARENA_DIR)
    cfg.execute_command("SET", "fb.arena_map", "all")
    cfg.close()

    fb = conn("fb")
    val4k = "F" * 4096
    pipe = fb.pipeline(transaction=False)
    for i in range(200):
        pipe.execute_command("fb:SET", "init_%04d" % i, val4k)
    pipe.execute()
    arena_files = [f for f in os.listdir(ARENA_DIR) if "fb" in f and f.endswith(".arena")]
    named_before = get_stats(ctl)["named_vmm_bytes_allocated"]
    check(len(arena_files) >= 1 and named_before > 0,
          "fb mapped .arena files (%d files, named_vmm=%d)" % (len(arena_files), named_before))

    # FLUSHDB must keep backing_space so new allocations still map files (TODO 1227).
    fb.execute_command("FLUSHDB")
    pipe = fb.pipeline(transaction=False)
    for i in range(200):
        pipe.execute_command("fb:SET", "postflush_%04d" % i, val4k)
    pipe.execute()
    named_after_flush = get_stats(ctl)["named_vmm_bytes_allocated"]
    check(named_after_flush > 0,
          "fb still uses per-space arena_map after FLUSHDB (named_vmm=%d)" % named_after_flush)

    # Turn arena_map off at runtime and grow the already-mapped arena past multiple pages (TODO 1222).
    cfg = conn("configuration")
    cfg.execute_command("SET", "fb.arena_map", "off")
    cfg.close()
    ctl.execute_command("CONFIG", "SET", "arena_map", "off")
    pipe = fb.pipeline(transaction=False)
    for i in range(200, 550):
        pipe.execute_command("fb:SET", "postflush_%04d" % i, val4k)
    pipe.execute()
    check(fb.execute_command("GET", "postflush_0549") == val4k and fb.execute_command("DBSIZE") == 550,
          "growing file-backed arena after arena_map=off succeeds without SIGBUS (%d keys)" % fb.execute_command("DBSIZE"))

    # Save fb, then truncate the shard file mid-freelist/page and LOAD: must fail cleanly (TODO 1222, 1228, 1229).
    fb.execute_command("SAVE")
    leaf_files = [os.path.join(DATA, f) for f in os.listdir(DATA) if "leaves_fb" in f and f.endswith(".dat")]
    check(len(leaf_files) == 1, "saved fb leaf shard file exists (%r)" % (leaf_files,))
    if leaf_files:
        orig = open(leaf_files[0], "rb").read()
        # Truncate right after header+state (mid-file) so read_emancipated/arena_retrieve hit EOF.
        open(leaf_files[0], "wb").write(orig[:120])
        load_err = None
        try:
            fb.execute_command("LOAD")
        except redis.ResponseError as e:
            load_err = str(e)
        check(load_err is not None, "LOAD of truncated shard file fails cleanly (%r)" % (load_err,))
        check(ctl.ping() is True, "server still alive after truncated shard LOAD")
    fb.close()
    ctl.execute_command("KSPACE", "DROP", "fb")

    print("3. Unordered defrag under max_memory_bytes preserves all live keys (TODO 1223)")
    # Hold active_defrag off while populating and deleting so the background pass
    # cannot compact udefrag before max_memory_bytes is lowered and defrag_before is sampled.
    ctl.execute_command("CONFIG", "SET", "active_defrag", "off")
    cfg = conn("configuration")
    cfg.execute_command("SET", "udefrag.shards", "1")
    cfg.close()
    ud = conn("udefrag")
    ud.execute_command("KSPACE", "OPTION", "SET", "ORDERED", "OFF")
    val3k = "U" * 3072
    pipe = ud.pipeline(transaction=False)
    for i in range(450):
        pipe.execute_command("udefrag:SET", "u%04d" % i, val3k)
    pipe.execute()
    # Delete 65% of keys so fragmentation_ratio > 0.3 while 150 live keys remain.
    kept = []
    pipe = ud.pipeline(transaction=False)
    for i in range(450):
        if i % 3 == 0:
            kept.append("u%04d" % i)
        else:
            pipe.execute_command("udefrag:DEL", "u%04d" % i)
    pipe.execute()

    # Lower max_memory_bytes BELOW current logical usage so over_memory_limit() is true,
    # then re-enable active_defrag so defrag runs under OOM pressure.
    cur_logical = get_stats(ctl)["logical_allocated"]
    orig_max_res = ctl.execute_command("CONFIG", "GET", "max_memory_bytes")
    orig_max = orig_max_res["max_memory_bytes"] if isinstance(orig_max_res, dict) else orig_max_res[1]
    defrag_before = get_stats(ctl)["pages_defragged"]
    ctl.execute_command("CONFIG", "SET", "max_memory_bytes", str(max(1024, cur_logical // 4)))
    ctl.execute_command("CONFIG", "SET", "active_defrag", "on")
    deadline = time.time() + 10.0
    defragged = False
    while time.time() < deadline:
        if get_stats(ctl)["pages_defragged"] > defrag_before:
            defragged = True
            break
        time.sleep(0.05)
    ctl.execute_command("CONFIG", "SET", "max_memory_bytes", str(orig_max))
    check(defragged, "active defrag ran on unordered space under memory pressure (%d -> %d)"
          % (defrag_before, get_stats(ctl)["pages_defragged"]))
    missing = sum(1 for k in kept if ud.execute_command("GET", k) != val3k)
    check(missing == 0, "all %d surviving unordered keys intact after defrag under OOM (%d missing)"
          % (len(kept), missing))
    ud.close()
    ctl.execute_command("KSPACE", "DROP", "udefrag")

    print("4. Freelist reuse after whole-page erase and pop_last() (TODO 1224, 1225, 1227)")
    # Disable active_defrag while testing freelist reuse so defrag does not compact
    # page 1 before we verify free_bin::erase() + free_bin::pop() reuse.
    ctl.execute_command("CONFIG", "SET", "active_defrag", "off")
    cfg = conn("configuration")
    cfg.execute_command("SET", "flreuse.shards", "1")
    cfg.close()
    fl = conn("flreuse")
    val1k = "R" * 1000
    pipe = fl.pipeline(transaction=False)
    for i in range(1200):
        pipe.execute_command("flreuse:SET", "f%05d" % i, val1k)
    pipe.execute()
    # Delete 100 keys near the start (creating holes in page 1) and all keys from 400..1199
    # (emptying trailing pages so free_bin::erase removes their entries from the bin).
    pipe = fl.pipeline(transaction=False)
    for i in range(0, 100):
        pipe.execute_command("flreuse:DEL", "f%05d" % i)
    for i in range(400, 1200):
        pipe.execute_command("flreuse:DEL", "f%05d" % i)
    pipe.execute()

    # Re-insert 100 keys of the exact same size; they must reuse free blocks in page 1.
    fl_before_reuse = get_stats(ctl)["bytes_in_free_lists"]
    pipe = fl.pipeline(transaction=False)
    for i in range(100):
        pipe.execute_command("flreuse:SET", "n%05d" % i, val1k)
    pipe.execute()
    fl_after_reuse = get_stats(ctl)["bytes_in_free_lists"]
    check(fl.execute_command("DBSIZE") == 400, "all 400 expected keys present after page erase + reuse (%d)" % fl.execute_command("DBSIZE"))
    check(fl_after_reuse < fl_before_reuse,
          "freelist bytes dropped on same-size reuse (%d -> %d)" % (fl_before_reuse, fl_after_reuse))
    bad = sum(1 for i in range(100) if fl.execute_command("GET", "n%05d" % i) != val1k)
    check(bad == 0, "all 100 reused-slot keys read back intact (%d bad)" % bad)

    # Re-enable active_defrag and verify pop_last() shrinks trailing unallocated pages cleanly.
    popped_before = get_stats(ctl)["vmm_pages_popped"]
    ctl.execute_command("CONFIG", "SET", "active_defrag", "on")
    deadline = time.time() + 3.0
    while time.time() < deadline and get_stats(ctl)["vmm_pages_popped"] == popped_before:
        time.sleep(0.05)
    check(get_stats(ctl)["vmm_pages_popped"] > popped_before,
          "pop_last() popped trailing freed pages (%d -> %d)"
          % (popped_before, get_stats(ctl)["vmm_pages_popped"]))
    fl.close()
    ctl.execute_command("KSPACE", "DROP", "flreuse")

finally:
    proc.kill()
    proc.wait()
    LOG.close()

if failures:
    print("\n%d failure(s); server log tail:" % failures)
    lines = open(LOG.name).read().splitlines()
    for ln in lines[-40:]:
        print("  " + ln)
    sys.exit(1)
print("\nall passed")
