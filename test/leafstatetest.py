#!/usr/bin/env python3
"""
Regression tests for leaf state transitions - TODOs 1170-1178.

Checks:
  - TODO 1170: background cold-key compression (set_shorter_value) preserves TTL.
  - TODO 1171: SET k "" over a tomb in a hybrid DEPENDS space clears the tomb flag.
  - TODO 1172: SET k v KEEPTTL preserves TTL for same-length and different-length
    values in ordered, hybrid, and unordered spaces, and does not inherit a tomb's TTL.
  - TODO 1173: OOM (heap_fail) while overwriting a tomb leaves the tomb intact.
  - TODO 1174: OOM (heap_fail) on update_unlogged (INCR/EXPIRE) in an unordered
    space keeps the key intact.
  - TODO 1175: FOREIGN MGET returns decompressed bytes for a compressed cached key.
  - TODO 1176: COMPRESS and DECOMPRESS work on plain keys in unordered, hybrid,
    and ordered spaces while preserving value and TTL.
  - TODO 1177: defrag preserves a cached-miss tomb's TTL instead of making it permanent.
  - TODO 1178: FOREIGN_MISS with no TTL clears an earlier TTL on the same tomb.
"""
import os
import subprocess
import sys
import tempfile
import time

import redis

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402

scale.workdir()
PORT = scale.port(default=14144)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0


def check(ok, what):
    global failures
    print("  %-72s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def client(name=None, decode=True):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True, decode_responses=decode)
    if name:
        c.execute_command("USE", name)
    return c


def stat(r, name):
    s = r.execute_command("STATS")
    for i in range(0, len(s) - 1, 2):
        k = s[i].decode() if isinstance(s[i], bytes) else str(s[i])
        if k.lstrip("$") == name:
            return int(s[i + 1])
    return 0


def train_dict(r):
    for i in range(250):
        sample = " ".join(
            "order %d for customer c%d: %d widgets, depot %d"
            % (i * 40 + j, (i * 40 + j) * 7 % 101, j % 13, j % 9)
            for j in range(40)
        )
        if r.execute_command("TRAIN", sample) == 0:
            break
    return r.execute_command("TRAIN") == 0


def start(cwd, log, extra_env=None, extra_args=()):
    env = scale.barch_child_env()
    env["BARCH_TEST_CHECK_TOMBS"] = "1"
    if extra_env:
        env.update(extra_env)
    cmd = [BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
           "-c", "maintenance_poll_delay=40", "-c", "min_compressed_size=32"]
    cmd += list(extra_args)
    proc = subprocess.Popen(cmd, cwd=cwd, stdout=log, stderr=log, env=env)
    scale.wait_for_port(PORT, proc=proc)
    return proc


def stop(proc):
    if proc and proc.poll() is None:
        proc.terminate()
        proc.wait(timeout=30)


SAMPLE = " ".join(
    "order %d for customer c%d: %d widgets, depot %d"
    % (i, i * 7 % 101, i % 13, i % 9)
    for i in range(80)
)


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = start(cwd, log, extra_env={"BARCH_TEST_FAULT": "heap_fail"})
        try:
            admin = client()
            admin.config_set("compression", "zstd")

            # ---- TODO 1171: hybrid direct replacement SET k "" over a tomb ----
            print("TODO 1171: hybrid direct replacement over a tomb")
            base_h = client("base_hyb")
            base_h.set("tk", "from_base")
            top_h = client("top_hyb")
            top_h.execute_command("KSOPTIONS", "SET", "ORDERED")
            top_h.execute_command("KSOPTIONS", "SET", "HYBRID")
            top_h.execute_command("KSPACE", "DEPENDS", "top_hyb", "ON", "base_hyb")
            check(top_h.delete("tk") == 1, "DEL in hybrid DEPENDS space writes a tomb")
            check(top_h.get("tk") is None and top_h.exists("tk") == 0, "tomb hides base key")
            top_h.set("tk", "")
            check(top_h.exists("tk") == 1, "SET tk '' over tomb makes key exist in hybrid")
            check(top_h.get("tk") == "", "GET tk returns '' instead of nil (%r)" % (top_h.get("tk"),))
            check(top_h.dbsize() == 1, "DBSIZE is 1 after overwriting tomb with '' (%d)" % top_h.dbsize())

            # ---- TODO 1172: KEEPTTL in ordered, hybrid, and unordered spaces ----
            print("TODO 1172: KEEPTTL across ordered, hybrid, and unordered spaces")
            for sp, opts in (("s_ord", ("ORDERED",)),
                             ("s_hyb", ("ORDERED", "HYBRID")),
                             ("s_unord", ("UNORDERED",))):
                c = client(sp)
                for o in opts:
                    c.execute_command("KSOPTIONS", "SET", o)
                c.execute_command("SET", "k", "aaaa", "EX", 300)
                c.execute_command("SET", "k", "bbbb", "KEEPTTL")
                t1 = c.ttl("k")
                check(c.get("k") == "bbbb" and 200 <= t1 <= 300,
                      "%s: same-len KEEPTTL keeps TTL (%d)" % (sp, t1))
                c.execute_command("SET", "k", "much-longer-replacement-value", "KEEPTTL")
                t2 = c.ttl("k")
                check(c.get("k") == "much-longer-replacement-value" and 200 <= t2 <= 300,
                      "%s: longer KEEPTTL keeps TTL (%d)" % (sp, t2))
                c.execute_command("SET", "k", "x", "KEEPTTL")
                t3 = c.ttl("k")
                check(c.get("k") == "x" and 200 <= t3 <= 300,
                      "%s: shorter KEEPTTL keeps TTL (%d)" % (sp, t3))
                # SET over an expiring tomb with KEEPTTL must not inherit the tomb's TTL
                c.execute_command("FOREIGN_MISS", "mt", "EX", 60)
                c.execute_command("SET", "mt", "live", "KEEPTTL")
                check(c.get("mt") == "live" and c.ttl("mt") == -1,
                      "%s: SET KEEPTTL over expiring tomb does not inherit tomb TTL (%d)" % (sp, c.ttl("mt")))

            # ---- TODO 1176: COMPRESS and DECOMPRESS in unordered, hybrid, ordered ----
            print("TODO 1176: COMPRESS / DECOMPRESS in unordered, hybrid, and ordered spaces")
            for sp, opts in (("c_ord", ("ORDERED",)),
                             ("c_hyb", ("ORDERED", "HYBRID")),
                             ("c_unord", ("UNORDERED",))):
                c = client(sp)
                for o in opts:
                    c.execute_command("KSOPTIONS", "SET", o)
                check(train_dict(c), "%s: dictionary trained" % sp)
                c.execute_command("SET", "ck", SAMPLE, "EX", 300)
                # background cold-key pass may compress ck first; DECOMPRESS == 1 confirms it is compressed - TODO 1190
                rc_comp = c.execute_command("COMPRESS", "ck")
                check(rc_comp in (0, 1), "%s: COMPRESS accepted (%r)" % (sp, rc_comp))
                tc = c.ttl("ck")
                check(c.get("ck") == SAMPLE and 200 <= tc <= 300,
                      "%s: compressed key reads back with TTL (%d)" % (sp, tc))
                check(c.execute_command("DECOMPRESS", "ck") == 1, "%s: DECOMPRESS returns 1" % sp)
                td = c.ttl("ck")
                check(c.get("ck") == SAMPLE and 200 <= td <= 300,
                      "%s: decompressed key reads back with TTL (%d)" % (sp, td))
                # REM, EXPIRE, GETEX, PERSIST on a compressed key - TODO 1198
                c.execute_command("SET", "rk", SAMPLE, "EX", 300)
                c.execute_command("COMPRESS", "rk")
                check(c.execute_command("EXPIRE", "rk", 500) == 1 and 400 <= c.ttl("rk") <= 500,
                      "%s: EXPIRE preserves compressed key" % sp)
                check(c.execute_command("GETEX", "rk", "PERSIST") == SAMPLE and c.ttl("rk") == -1,
                      "%s: GETEX PERSIST returns decompressed value" % sp)
                check(c.execute_command("REM", "rk") == SAMPLE and c.get("rk") is None,
                      "%s: REM returns decompressed value and deletes key" % sp)

            # ---- TODO 1170: background cold-key compression preserves TTL ----
            print("TODO 1170: background cold-key compression preserves TTL")
            cold = client("cold_ttl")
            check(train_dict(cold), "cold_ttl: dictionary trained")
            before_bytes = stat(admin, "value_bytes_compressed")
            for i in range(64):
                cold.execute_command("SET", "ct%02d" % i, SAMPLE + (" #%02d" % i), "EX", 600)
            deadline = time.time() + 15
            while time.time() < deadline and stat(admin, "value_bytes_compressed") == before_bytes:
                time.sleep(0.1)
            gained = stat(admin, "value_bytes_compressed") - before_bytes
            check(gained > 0, "background pass compressed cold keys (%d bytes)" % gained)
            bad_val = 0
            bad_ttl = 0
            for i in range(64):
                k = "ct%02d" % i
                if cold.get(k) != SAMPLE + (" #%02d" % i):
                    bad_val += 1
                tl = cold.ttl(k)
                if not (450 <= tl <= 600):
                    bad_ttl += 1
            check(bad_val == 0, "all 64 cold-compressed keys read back intact (%d bad)" % bad_val)
            check(bad_ttl == 0, "all 64 cold-compressed keys kept valid TTL (%d bad)" % bad_ttl)

            # ---- TODO 1175: FOREIGN MGET on compressed cached key ----
            print("TODO 1175: FOREIGN MGET reads compressed cached key decompressed")
            conf = client("configuration")
            conf.set("for_c.foreign", "fake")
            fc = client("for_c")
            check(train_dict(fc), "for_c: dictionary trained")
            fc.execute_command("FOREIGN", "FAKE", "SET", "fk1", SAMPLE)
            check(fc.get("fk1") == SAMPLE, "initial GET fetched and cached fk1")
            rc_fk = fc.execute_command("COMPRESS", "fk1")
            check(rc_fk in (0, 1), "fk1 compressed in cache (%r)" % (rc_fk,))
            got_mget = fc.mget(["fk1"])
            check(got_mget == [SAMPLE], "FOREIGN MGET returned decompressed value")
            check(fc.execute_command("DECOMPRESS", "fk1") == 1, "fk1 was stored compressed before FOREIGN MGET")

            # ---- TODO 1178: FOREIGN_MISS without TTL clears earlier TTL ----
            print("TODO 1178: FOREIGN_MISS with no TTL clears earlier tomb TTL")
            conf.set("miss_sp.foreign", "fake")
            ms = client("miss_sp")
            ms.execute_command("FOREIGN", "FAKE", "SET", "mk", "from_fake")
            # first cache a 1s expiring miss
            ms.execute_command("FOREIGN_MISS", "mk", "EX", 1)
            # then upgrade it to a permanent miss (no TTL)
            ms.execute_command("FOREIGN_MISS", "mk")
            time.sleep(1.3)
            # if the old 1s TTL survived, mk would now be expired and GET would fetch "from_fake"
            check(ms.get("mk") is None, "permanent FOREIGN_MISS cleared earlier 1s tomb TTL")

            # ---- TODO 1177: defrag preserves cached-miss tomb TTL ----
            print("TODO 1177: defrag preserves expiring tomb TTL")
            conf.set("dfg.foreign", "fake")
            dfg = client("dfg")
            dfg.execute_command("FOREIGN", "FAKE", "SET", "dtomb", "after_expiry")
            # put an expiring miss tomb (3s TTL) on the first page
            dfg.execute_command("FOREIGN_MISS", "dtomb", "EX", 3)
            check(dfg.get("dtomb") is None, "tomb hides fake source before defrag")
            # fragment pages via pipeline so defrag runs before the 3s tomb TTL expires - TODO 1190
            p0 = stat(admin, "pages_defragged")
            pipe = dfg.pipeline(transaction=False)
            for i in range(2500):
                pipe.set("f%05d" % i, "x" * 120)
            pipe.execute()
            pipe = dfg.pipeline(transaction=False)
            for i in range(2450):
                pipe.delete("f%05d" % i)
            pipe.execute()
            deadline = time.time() + 10
            while time.time() < deadline and stat(admin, "pages_defragged") == p0:
                time.sleep(0.1)
            moved = stat(admin, "pages_defragged") - p0
            check(moved > 0, "defrag ran over fragmented pages (%d pages)" % moved)
            # wait past the 2.5s TTL: if defrag stripped the TTL, dtomb would stay None forever
            deadline = time.time() + 5
            got_after = None
            while time.time() < deadline:
                got_after = dfg.get("dtomb")
                if got_after == "after_expiry":
                    break
                time.sleep(0.1)
            check(got_after == "after_expiry", "expiring tomb still expired after defrag (%r)" % (got_after,))

            # ---- TODO 1173 & 1174: OOM on tomb overwrite and unordered update_unlogged ----
            print("TODO 1173/1174: OOM leaves tombs and unordered updated keys whole")
            conf.set("oom_ord.shards", "1")
            conf.set("oom_unord.shards", "1")
            for sp, layout in (("oom_ord", "ORDERED"), ("oom_unord", "UNORDERED")):
                c = client(sp)
                c.execute_command("KSOPTIONS", "SET", layout)
                # fill > half of the first 512 KiB arena page so overwriting tkey with a
                # 260 KiB value allocates a new arena page inside tree_make_leaf - TODO 1173
                c.set("pad1", "p" * 160000)
                c.set("pad2", "q" * 160000)
                c.execute_command("FOREIGN_MISS", "tkey")
                check(c.exists("tkey") == 0 and c.get("tkey") is None, "%s: tomb starts absent" % sp)
                new_val = "v" * 260000
                bad_oom = False
                saw_tomb_intact = False
                for n in range(1, 25):
                    admin.config_set("request_work_bytes", str(n))
                    try:
                        c.set("tkey", new_val)
                    except redis.ResponseError:
                        admin.config_set("request_work_bytes", "0")
                        ex = c.exists("tkey")
                        got = c.get("tkey")
                        # Pre-commit OOM keeps the tomb (None); post-commit OOM
                        # keeps the full new value. The TODO 1173 bug turned the tomb into "".
                        if ex == 0 and got is None:
                            saw_tomb_intact = True
                        elif ex == 1 and got == new_val:
                            c.delete("tkey")
                            c.execute_command("FOREIGN_MISS", "tkey")
                        else:
                            bad_oom = True
                            break
                    else:
                        # disarm before resetting tomb so DEL/FOREIGN_MISS cannot trip heap_fail - TODO 1190
                        admin.config_set("request_work_bytes", "0")
                        c.delete("tkey")
                        c.execute_command("FOREIGN_MISS", "tkey")
                admin.config_set("request_work_bytes", "0")
                check(not bad_oom and saw_tomb_intact,
                      "%s: OOM during SET over tomb leaves tomb intact (bad=%s, saw_oom=%s)"
                      % (sp, bad_oom, saw_tomb_intact))

            # unordered update_unlogged (INCR / EXPIRE) under heap_fail
            cu = client("oom_upd")
            cu.execute_command("KSOPTIONS", "SET", "UNORDERED")
            cu.set("cnt", "10")
            bad_upd = False
            for n in range(1, 25):
                admin.config_set("request_work_bytes", str(n))
                try:
                    cu.incr("cnt")
                except redis.ResponseError:
                    admin.config_set("request_work_bytes", "0")
                    v = cu.get("cnt")
                    if v is None:
                        bad_upd = True
                        break
                else:
                    admin.config_set("request_work_bytes", "0")
            admin.config_set("request_work_bytes", "0")
            check(not bad_upd and cu.get("cnt") is not None,
                  "unordered INCR under OOM never drops the key (%r)" % (cu.get("cnt"),))

            # save & restart with BARCH_TEST_CHECK_TOMBS=1 to verify tomb counts on disk
            top_h.execute_command("SAVE")
            stop(proc)
            proc = start(cwd, log)
            top_h = client("top_hyb")
            check(top_h.get("tk") == "", "hybrid tomb-overwritten '' survives SAVE and restart")
        finally:
            stop(proc)

    print("FAILED" if failures else "all passed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
