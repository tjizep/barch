"""
Phase 5 of MEMORY-STABILITY-PLAN.md: the engine under a real out of memory -
TODO 1117.

BARCH_TEST_FAULT=heap_fail makes CONFIG SET request_work_bytes N arm a fault.
The next command to start gets a null from its Nth heap block, as from a
failed malloc. The test sweeps N over each write until the write runs with
no fault left to hit.

After each failure:

- the server is still running and another client can read and write,
- the reply is an error or the new result, never "use after free",
- every key the write touches holds its old value or its new one, all of
  them together. LMOVE checks both lists - TODO 1119. A write is all or
  nothing. MSET is the exception: it takes one lock per key and was never
  atomic across keys, so each key is checked on its own.
"""
import os
import subprocess
import sys
import tempfile

import redis

import scale

scale.workdir()
PORT = scale.port(default=14117)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

WIDTH = 20       # keys, fields or members one write touches
QUIET = 25       # sweeps end after this many runs in a row with no fault hit
MOST = 3000      # a write with more heap blocks than this is a test bug

failures = 0


def check(ok, what):
    global failures
    if not ok:
        failures += 1
        print("  FAIL %s" % what, flush=True)
    return ok


def client():
    return redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                       decode_responses=True)


def heap_failures(r):
    return r.execute_command("INFO", "memory")["barch_test_heap_failures"]


def names(prefix):
    return ["%s%d" % (prefix, i) for i in range(WIDTH)]


# Each case: (name, setup(r), write(r), state(r)). old and new are the states
# before the write and after a full run without a fault.
def strings(r, keys):
    return tuple(r.mget(keys))


CASES = []


def case(name):
    def add(f):
        CASES.append((name,) + f())
        return f
    return add


@case("SET")
def _():
    def setup(r): r.set("s", "old")
    def write(r): return r.set("s", "new" * 40)
    def state(r): return r.get("s")
    return setup, write, state


@case("MSET")
def _():
    keys = names("m")
    def setup(r):
        r.delete(*keys)
        r.mset({k: "old" for k in keys[::2]})
    def write(r): return r.mset({k: "new" + k for k in keys})
    def state(r): return strings(r, keys)
    return setup, write, state


@case("MSETNX")
def _():
    keys = names("n")
    def setup(r): r.delete(*keys)
    def write(r): return r.msetnx({k: "new" + k for k in keys})
    def state(r): return strings(r, keys)
    return setup, write, state


@case("HSET")
def _():
    fields = names("f")
    def setup(r):
        r.delete("h")
        r.hset("h", mapping={f: "old" for f in fields[::2]})
    def write(r): return r.hset("h", mapping={f: "new" + f for f in fields})
    def state(r): return tuple(sorted(r.hgetall("h").items()))
    return setup, write, state


@case("HDEL")
def _():
    fields = names("f")
    def setup(r):
        r.delete("hd")
        r.hset("hd", mapping={f: "old" for f in fields})
    def write(r): return r.hdel("hd", *fields[::2])
    def state(r): return tuple(sorted(r.hgetall("hd").items()))
    return setup, write, state


@case("ZADD")
def _():
    members = names("z")
    def setup(r):
        r.delete("z")
        r.zadd("z", {m: 1 for m in members[::2]})
    def write(r): return r.zadd("z", {m: i + 10 for i, m in enumerate(members)})
    def state(r): return tuple(r.zrange("z", 0, -1, withscores=True))
    return setup, write, state


@case("ZREM")
def _():
    members = names("z")
    def setup(r):
        r.delete("zr")
        r.zadd("zr", {m: i for i, m in enumerate(members)})
    def write(r): return r.zrem("zr", *members[::2])
    def state(r): return tuple(r.zrange("zr", 0, -1, withscores=True))
    return setup, write, state


@case("ZINCRBY")
def _():
    def setup(r):
        r.delete("zi")
        r.zadd("zi", {"a": 1, "b": 2})
    def write(r): return r.zincrby("zi", 5, "a")
    def state(r): return tuple(r.zrange("zi", 0, -1, withscores=True))
    return setup, write, state


@case("ZPOPMIN")
def _():
    members = names("z")
    def setup(r):
        r.delete("zp")
        r.zadd("zp", {m: i for i, m in enumerate(members)})
    def write(r): return r.zpopmin("zp", 10)
    def state(r): return tuple(r.zrange("zp", 0, -1, withscores=True))
    return setup, write, state


@case("ZREMRANGEBYSCORE")
def _():
    members = names("z")
    def setup(r):
        r.delete("zs")
        r.zadd("zs", {m: i for i, m in enumerate(members)})
    def write(r): return r.zremrangebyscore("zs", 5, 14)
    def state(r): return tuple(r.zrange("zs", 0, -1, withscores=True))
    return setup, write, state


@case("LPUSH")
def _():
    def setup(r):
        r.delete("l")
        r.rpush("l", "old")
    def write(r): return r.lpush("l", *names("e"))
    def state(r): return tuple(r.lrange("l", 0, -1))
    return setup, write, state


@case("RPUSH")
def _():
    def setup(r):
        r.delete("rl")
        r.rpush("rl", "old")
    def write(r): return r.rpush("rl", *names("e"))
    def state(r): return tuple(r.lrange("rl", 0, -1))
    return setup, write, state


@case("LPOP")
def _():
    def setup(r):
        r.delete("lp")
        r.rpush("lp", *names("e"))
    def write(r): return r.lpop("lp", 10)
    def state(r): return tuple(r.lrange("lp", 0, -1))
    return setup, write, state


@case("RPOP")
def _():
    def setup(r):
        r.delete("rp")
        r.rpush("rp", *names("e"))
    def write(r): return r.rpop("rp", 10)
    def state(r): return tuple(r.lrange("rp", 0, -1))
    return setup, write, state


@case("LMPOP")
def _():
    def setup(r):
        r.delete("lm")
        r.rpush("lm", *names("e"))
    def write(r): return r.execute_command("LMPOP", 1, "lm", "LEFT", "COUNT", 10)
    def state(r): return tuple(r.lrange("lm", 0, -1))
    return setup, write, state


@case("ZMPOP")
def _():
    members = names("z")
    def setup(r):
        r.delete("zm")
        r.zadd("zm", {m: i for i, m in enumerate(members)})
    def write(r): return r.execute_command("ZMPOP", 1, "zm", "MAX", "COUNT", 10)
    def state(r): return tuple(r.zrange("zm", 0, -1, withscores=True))
    return setup, write, state


@case("LMOVE")
def _():
    # a move between two lists: a failed push used to lose the popped value - TODO 1119
    def setup(r):
        r.delete("mvs", "mvd")
        r.rpush("mvs", *names("e"))
        r.rpush("mvd", "old")
    def write(r): return r.lmove("mvs", "mvd", "RIGHT", "LEFT")
    def state(r): return (tuple(r.lrange("mvs", 0, -1)), tuple(r.lrange("mvd", 0, -1)))
    return setup, write, state


@case("LMOVE_NEW")
def _():
    # the destination does not exist yet
    def setup(r):
        r.delete("mns", "mnd")
        r.rpush("mns", *names("e"))
    def write(r): return r.lmove("mns", "mnd", "LEFT", "RIGHT")
    def state(r): return (tuple(r.lrange("mns", 0, -1)), tuple(r.lrange("mnd", 0, -1)))
    return setup, write, state


@case("LMOVE_SAME")
def _():
    # a rotation: one list, one header
    def setup(r):
        r.delete("mr")
        r.rpush("mr", *names("e"))
    def write(r): return r.lmove("mr", "mr", "RIGHT", "LEFT")
    def state(r): return tuple(r.lrange("mr", 0, -1))
    return setup, write, state


@case("HINCRBY")
def _():
    def setup(r):
        r.delete("hi")
        r.hset("hi", mapping={"n": 41, "o": "x"})
    def write(r): return r.hincrby("hi", "n", 1)
    def state(r): return tuple(sorted(r.hgetall("hi").items()))
    return setup, write, state


@case("DEL")
def _():
    keys = names("d")
    def setup(r): r.mset({k: "old" for k in keys})
    def write(r): return r.delete(*keys)
    def state(r): return strings(r, keys)
    return setup, write, state


@case("APPEND")
def _():
    def setup(r): r.set("a", "old")
    def write(r): return r.append("a", "x" * 300)
    def state(r): return r.get("a")
    return setup, write, state


@case("INCR")
def _():
    def setup(r): r.set("i", "41")
    def write(r): return r.incr("i")
    def state(r): return r.get("i")
    return setup, write, state


@case("RENAME")
def _():
    def setup(r):
        r.delete("rn2")
        r.set("rn1", "v")
    def write(r): return r.rename("rn1", "rn2")
    def state(r): return (r.get("rn1"), r.get("rn2"))
    return setup, write, state


@case("EXPIRE")
def _():
    def setup(r): r.set("e", "v")
    def write(r): return r.expire("e", 100000)
    def state(r): return (r.get("e"), r.ttl("e") > 0)
    return setup, write, state


PER_KEY = {"MSET"}


def whole(name, got, old, new):
    if got in (old, new):
        return True
    if name not in PER_KEY or len(got) != len(old):
        return False
    return all(g in (o, w) for g, o, w in zip(got, old, new))


def run_case(name, setup, write, state, proc):
    r = client()
    setup(r)
    old = state(r)
    write(r)
    new = state(r)
    check(old != new, "%s: the write changes something" % name)
    hits = 0
    quiet = 0
    n = 0
    while quiet < QUIET and n < MOST:
        n += 1
        r = client()
        try:
            setup(r)
        except redis.ResponseError as e:
            check(False, "%s after block %d: setup fails: %s" % (name, n - 1, e))
            return
        before = heap_failures(r)
        r.execute_command("CONFIG", "SET", "request_work_bytes", str(n))
        reply = None
        try:
            reply = write(r)
        except redis.ConnectionError:
            reply = "connection closed"
        except redis.ResponseError as e:
            reply = "error: %s" % e
        if proc.poll() is not None:
            check(False, "%s at block %d: the server stopped" % (name, n))
            return
        other = client()
        hit = heap_failures(other) > before
        if hit:
            hits += 1
            quiet = 0
        else:
            quiet += 1
        check("use after free" not in str(reply), "%s at block %d: %s" % (name, n, reply))
        got = state(other)
        check(whole(name, got, old, new), "%s at block %d: partial state %r (reply %r, new %r)" % (name, n, got, reply, new))
        # an error changed nothing: a pop that answered an error kept its values - TODO 1118
        if isinstance(reply, str) and reply.startswith("error") and name not in PER_KEY:
            check(got == old, "%s at block %d: an error changed the state to %r" % (name, n, got))
        other.set("probe", str(n))
        check(other.get("probe") == str(n), "%s at block %d: another client can write" % (name, n))
    check(n < MOST, "%s: the sweep ends" % name)
    print("  %-8s %4d faults, %d failures so far" % (name, hits, failures), flush=True)


def hashed_sets(proc):
    """
    SET in an unordered space goes through shard::hash_insert. A replace too
    large for the old leaf used to free the old leaf, then make the new one:
    a failed make_leaf lost the key. A new key's leaf leaked when the place
    failed - TODO 1120.
    """
    r = client()
    # only an empty space switches - TODO 1121
    r.flushdb()
    r.execute_command("CONFIG", "SET", "ordered_keys", "no")
    try:
        def replace_setup(r): r.set("hs", "a" * 8)
        def replace(r): return r.set("hs", "b" * 5000)
        def short(v): return None if v is None else (v[:1], len(v))
        def one(r): return (short(r.get("hs")),)
        run_case("SET hashed", replace_setup, replace, one, proc)

        def new_setup(r): r.delete("hn")
        def add(r): return r.set("hn", "c" * 5000)
        def new_one(r): return (short(r.get("hn")),)
        run_case("SET hashed new", new_setup, add, new_one, proc)
    finally:
        r = client()
        r.flushdb()
        r.execute_command("CONFIG", "SET", "ordered_keys", "yes")


def move_too_large():
    """
    The largest value the source holds does not fit under a longer destination
    name. The move must refuse it and keep it. It used to pop it, fail the push,
    and answer nil - TODO 1119.
    """
    r = client()
    r.delete("t", "tbig")
    low, high = 1, 1 << 20   # the largest value "t" takes lies in between
    while low + 1 < high:
        mid = (low + high) // 2
        try:
            r.rpush("t", "v" * mid)
            low = mid
        except redis.ResponseError:
            high = mid
        r.delete("t")
    r.rpush("t", "v" * low)
    dst = "d" * 200
    r.delete(dst)
    reply = None
    try:
        reply = r.lmove("t", dst, "LEFT", "LEFT")
    except redis.ResponseError as e:
        reply = "error: %s" % e
    if reply == "v" * low:
        check(r.lrange(dst, 0, -1) == [reply] and r.llen("t") == 0, "LMOVE too large: moved half")
    else:
        check(str(reply).startswith("error"), "LMOVE too large: reply %r" % (reply,))
        check(r.lrange("t", 0, -1) == ["v" * low], "LMOVE too large: the value is lost")
        check(r.llen(dst) == 0, "LMOVE too large: the destination holds %d" % r.llen(dst))
    r.delete("t", dst)
    print("  %-8s %d failures so far" % ("LMOVE too large", failures), flush=True)


def move_rotations():
    """
    LMOVE from a list to itself, with no fault, against a model. Names of many
    lengths, as the key for the moved value once took a stray byte after the
    name and the value was lost - TODO 1119.
    """
    r = client()
    for n in range(1, 40):
        key = "r" * n
        for a in ("LEFT", "RIGHT"):
            for b in ("LEFT", "RIGHT"):
                r.delete(key)
                r.rpush(key, "a", "b", "c")
                model = ["a", "b", "c"]
                for _ in range(4):
                    v = model.pop(0 if a == "LEFT" else -1)
                    model.insert(0 if b == "LEFT" else len(model), v)
                    got = r.lmove(key, key, a, b)
                    check(got == v, "LMOVE %s %s on %r: reply %r, want %r" % (a, b, key, got, v))
                check(r.lrange(key, 0, -1) == model,
                      "LMOVE %s %s on %r: %r, want %r" % (a, b, key, r.lrange(key, 0, -1), model))
                r.delete(key)
    print("  %-8s %d failures so far" % ("LMOVE rotations", failures), flush=True)


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        env = scale.barch_child_env()
        env["BARCH_TEST_FAULT"] = "heap_fail"
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log, env=env)
        try:
            scale.wait_for_port(PORT, proc=proc)
            only = os.environ.get("HEAP_FAIL_CASES")
            if not only or "LMOVE" in only.split(","):
                move_rotations()
                move_too_large()
            if not only or "HASHED" in only.split(","):
                hashed_sets(proc)
            for name, setup, write, state in CASES:
                if only and name not in only.split(","):
                    continue
                run_case(name, setup, write, state, proc)
                if proc.poll() is not None:
                    break
            check(proc.poll() is None, "the server is still running")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                scale.stop_hung(proc, 15, 30, log=log.name)
            if failures:
                os.system("tail -20 %s" % log.name)
    print("%d failures" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
