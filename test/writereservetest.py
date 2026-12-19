"""
Phase 5 of MEMORY-STABILITY-PLAN.md: a write that cannot get its working
memory leaves the old state whole - TODO 1104, 1105.

BARCH_TEST_FAULT=work_limit makes work::need() strict. A write calls it with
the size of its temporaries before it changes anything. When that would take
the request past request_work_bytes, it throws std::bad_alloc.

Each write runs once for each limit in a sweep, so it fails at a different
point each time. After each run the key holds the old state or the new one,
nothing in between:
  - an error reply and the old state, or
  - a success reply and the new state.

Also checked: at least one limit refused each write, so the sweep proves
something; another client still writes the same keys, so no lock is held;
barch_work_bytes ends where it started; inside MULTI/EXEC a refused write is
one error in the array and the other commands run; inside MULTI/EXEC each
command that fits the limit alone still fits, beside a large one - TODO 1114;
the server stays up.

BARCH_TEST_ATTACH=1 runs the checks against a server already on the port.
"""
import os
import subprocess
import sys
import tempfile

import redis

import scale

scale.workdir()
PORT = scale.port(default=14104)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

N = 200
LIMITS = []
limit = 2048
while limit < (4 << 20):
    LIMITS.append(limit)
    limit = int(limit * 1.3)

failures = 0


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def client():
    return redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                       decode_responses=True)


def old_value(i):
    return "old%d" % i


def new_value(i):
    return "new%d-" % i + "v" * 100


def zset(r, key, prefix, count, score):
    r.zadd(key, {"%s%d" % (prefix, i): score + i for i in range(count)})


# Each case: (name, setup, write, read). read returns the state the check
# compares with old and new. setup runs with no limit.
def mset_case():
    keys = ["m%d" % i for i in range(N)]

    def setup(r):
        r.mset({k: old_value(i) for i, k in enumerate(keys)})

    def write(r):
        return r.mset({k: new_value(i) for i, k in enumerate(keys)})

    def read(r):
        return r.mget(keys)

    return "MSET", setup, write, read, \
        [old_value(i) for i in range(N)], [new_value(i) for i in range(N)]


def msetnx_case():
    keys = ["x%d" % i for i in range(N)]

    def setup(r):
        r.delete(*keys)

    def write(r):
        return r.msetnx({k: new_value(i) for i, k in enumerate(keys)})

    def read(r):
        return r.mget(keys)

    return "MSETNX", setup, write, read, [None] * N, [new_value(i) for i in range(N)]


def hset_case():
    def setup(r):
        r.delete("h")
        r.hset("h", mapping={"f%d" % i: old_value(i) for i in range(N)})

    def write(r):
        return r.hset("h", mapping={"f%d" % i: new_value(i) for i in range(N)})

    def read(r):
        return sorted(r.hgetall("h").items())

    return "HSET", setup, write, read, \
        sorted(("f%d" % i, old_value(i)) for i in range(N)), \
        sorted(("f%d" % i, new_value(i)) for i in range(N))


def zadd_case():
    def setup(r):
        r.delete("z")
        zset(r, "z", "m", N, 0)

    def write(r):
        members = {"m%d" % i: 1000 + i for i in range(N)}
        members.update({"n%d-%s" % (i, "w" * 50): 2000 + i for i in range(N)})
        return r.zadd("z", members)

    def read(r):
        return r.zrange("z", 0, -1, withscores=True)

    old = [("m%d" % i, float(i)) for i in range(N)]
    new = [("m%d" % i, float(1000 + i)) for i in range(N)] + \
          [("n%d-%s" % (i, "w" * 50), float(2000 + i)) for i in range(N)]
    return "ZADD", setup, write, read, sorted(old, key=lambda m: m[1]), sorted(new, key=lambda m: m[1])


def push_case(name):
    def setup(r):
        r.delete("l")
        r.rpush("l", *["first%d" % i for i in range(10)])

    def write(r):
        items = [new_value(i) for i in range(N)]
        return r.rpush("l", *items) if name == "RPUSH" else r.lpush("l", *items)

    def read(r):
        return r.lrange("l", 0, -1)

    first = ["first%d" % i for i in range(10)]
    items = [new_value(i) for i in range(N)]
    new = first + items if name == "RPUSH" else list(reversed(items)) + first
    return name, setup, write, read, first, new


def zstore_case(name):
    def setup(r):
        r.delete("dst", "z1", "z2")
        zset(r, "z1", "a%s" % ("u" * 40), 3 * N, 0)
        zset(r, "z2", "a%s" % ("u" * 40), 3 * N, 1)
        zset(r, "dst", "old", 5, 0)

    def write(r):
        return r.zunionstore("dst", ["z1", "z2"]) if name == "ZUNIONSTORE" \
            else r.zinterstore("dst", ["z1", "z2"])

    def read(r):
        return r.zrange("dst", 0, -1, withscores=True)

    old = [("old%d" % i, float(i)) for i in range(5)]
    new = sorted((("a%s%d" % ("u" * 40, i), float(2 * i + 1)) for i in range(3 * N)),
                 key=lambda m: (m[1], m[0]))
    return name, setup, write, read, old, new


def copy_case(name):
    # COPY and RENAME move one stored value, so the case uses a string. The
    # copy of the value is the temporary.
    value = "s" * (64 * 1024)

    def setup(r):
        r.delete("src", "dst")
        r.set("src", value)
        r.set("dst", "old")

    def write(r):
        return r.copy("src", "dst", replace=True) if name == "COPY" else r.rename("src", "dst")

    def read(r):
        return r.get("dst"), r.exists("src")

    return name, setup, write, read, ("old", 1), (value, 1 if name == "COPY" else 0)


# TODO 1105: the writes below copy stored data before they change anything.
# A 64 KiB value makes that copy the temporary that gets refused.
BIG = "s" * (64 * 1024)
_db1 = None


def db1():
    global _db1
    if _db1 is None:
        _db1 = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                           decode_responses=True, db=1)
    return _db1


def string_case(name, write, new, read=lambda r: r.get("s"), old=BIG):
    def setup(r):
        r.delete("s")
        r.set("s", BIG)

    return name, setup, write, read, old, new


def string_cases():
    return [
        string_case("SET GET", lambda r: r.set("s", "new", get=True), "new"),
        string_case("GETSET", lambda r: r.getset("s", "new"), "new"),
        string_case("GETDEL", lambda r: r.getdel("s"), None),
        string_case("GETEX", lambda r: r.getex("s", ex=1000), (BIG, True),
                    lambda r: (r.get("s"), r.ttl("s") > 0), (BIG, False)),
        string_case("APPEND", lambda r: r.append("s", "tail"), BIG + "tail"),
        string_case("PREPEND", lambda r: r.execute_command("PREPEND", "s", "head"), "head" + BIG),
        string_case("SETRANGE", lambda r: r.setrange("s", 10, "xyz"), BIG[:10] + "xyz" + BIG[13:]),
    ]


def renamenx_case():
    def setup(r):
        r.delete("src", "dst")
        r.set("src", BIG)

    return "RENAMENX", setup, lambda r: r.renamenx("src", "dst"), \
        lambda r: (r.get("dst"), r.exists("src")), (None, 1), (BIG, 0)


def other_db_case(name):
    # MOVE and COPY DB copy the value between two spaces
    def setup(r):
        r.delete("s")
        db1().delete("s")
        r.set("s", BIG)

    def write(r):
        if name == "MOVE":
            return r.move("s", 1)
        return r.copy("s", "s", destination_db=1)

    def read(r):
        return r.get("s"), db1().get("s")

    return name, setup, write, read, (BIG, None), (None if name == "MOVE" else BIG, BIG)


def items():
    return [new_value(i) for i in range(N)]


def list_pop_case(name):
    def setup(r):
        r.delete("l")
        r.rpush("l", *items())

    def write(r):
        if name == "LPOP":
            return r.lpop("l", N)
        if name == "RPOP":
            return r.rpop("l", N)
        return r.execute_command("LMPOP", 1, "l", "LEFT", "COUNT", N)

    return name, setup, write, lambda r: r.lrange("l", 0, -1), items(), []


def list_move_case(name):
    def setup(r):
        r.delete("l", "l2")
        r.rpush("l", BIG)
        r.rpush("l2", "x")

    def write(r):
        if name == "LMOVE":
            return r.lmove("l", "l2", "LEFT", "RIGHT")
        return r.rpoplpush("l", "l2")

    new = ([], ["x", BIG]) if name == "LMOVE" else ([], [BIG, "x"])
    return name, setup, write, lambda r: (r.lrange("l", 0, -1), r.lrange("l2", 0, -1)), \
        ([BIG], ["x"]), new


def linsert_case():
    # an insert in the middle moves the values after it, one copy at a time
    def setup(r):
        r.delete("l")
        r.rpush("l", "a", BIG, "b")

    return "LINSERT", setup, lambda r: r.linsert("l", "AFTER", "a", "new"), \
        lambda r: r.lrange("l", 0, -1), ["a", BIG, "b"], ["a", "new", BIG, "b"]


WIDE = "a%s" % ("u" * 40)


def wide(count, score=0, step=1):
    return {"%s%d" % (WIDE, i): score + step * i for i in range(count)}


def zrange_all(r, key):
    return r.zrange(key, 0, -1, withscores=True)


def sorted_members(members):
    return sorted(((m, float(s)) for m, s in members.items()), key=lambda m: (m[1], m[0]))


def zsetstore_case(name):
    def setup(r):
        r.delete("dst", "z1", "z2")
        r.zadd("z1", wide(3 * N))
        r.zadd("z2", wide(N))
        zset(r, "dst", "old", 5, 0)

    def write(r):
        if name == "ZRANGESTORE":
            return r.zrangestore("dst", "z1", 0, -1)
        return r.zdiffstore("dst", ["z1", "z2"])

    full = wide(3 * N)
    if name == "ZDIFFSTORE":
        full = {m: s for m, s in full.items() if m not in wide(N)}
    old = [("old%d" % i, float(i)) for i in range(5)]
    return name, setup, write, lambda r: zrange_all(r, "dst"), old, sorted_members(full)


def zremove_case(name):
    # every member has score 0 for BYLEX, which needs one score
    members = wide(3 * N, 0, 0 if name == "ZREMRANGEBYLEX" else 1)

    def setup(r):
        r.delete("z")
        r.zadd("z", members)

    def write(r):
        if name == "ZREMRANGEBYSCORE":
            return r.zremrangebyscore("z", "-inf", "+inf")
        if name == "ZREMRANGEBYRANK":
            return r.zremrangebyrank("z", 0, -1)
        if name == "ZREMRANGEBYLEX":
            return r.zremrangebylex("z", "-", "+")
        if name == "ZPOPMIN":
            return r.zpopmin("z", 3 * N)
        if name == "ZPOPMAX":
            return r.zpopmax("z", 3 * N)
        return r.execute_command("ZMPOP", 1, "z", "MIN", "COUNT", 3 * N)

    return name, setup, write, lambda r: zrange_all(r, "z"), sorted_members(members), []


def bzpop_case():
    # the member is long, so popping one is a copy worth refusing
    member = "m" + "q" * 3000

    def setup(r):
        r.delete("z")
        r.zadd("z", {member: 1})

    return "BZPOPMIN", setup, lambda r: r.bzpopmin("z", 1), lambda r: zrange_all(r, "z"), \
        [(member, 1.0)], []


CASES = [mset_case(), msetnx_case(), hset_case(), zadd_case(), push_case("RPUSH"),
         push_case("LPUSH"), zstore_case("ZUNIONSTORE"), zstore_case("ZINTERSTORE"),
         copy_case("COPY"), copy_case("RENAME")] + string_cases() + \
        [renamenx_case(), other_db_case("MOVE"), other_db_case("COPY DB"),
         list_pop_case("LPOP"), list_pop_case("RPOP"), list_pop_case("LMPOP"),
         list_move_case("LMOVE"), list_move_case("RPOPLPUSH"), linsert_case(),
         zsetstore_case("ZRANGESTORE"), zsetstore_case("ZDIFFSTORE")] + \
        [zremove_case(n) for n in ("ZREMRANGEBYSCORE", "ZREMRANGEBYRANK", "ZREMRANGEBYLEX",
                                   "ZPOPMIN", "ZPOPMAX", "ZMPOP")] + [bzpop_case()]


def set_limit(admin, n):
    admin.config_set("request_work_bytes", n)


def sweep(admin, r, case):
    name, setup, write, read, old, new = case
    refused = partial = wrong = 0
    first_partial = None
    for limit in LIMITS:
        set_limit(admin, 0)
        setup(admin)
        set_limit(admin, limit)
        try:
            write(r)
            failed, error = False, ""
        except redis.ResponseError as e:
            failed, error = True, str(e)
        set_limit(admin, 0)
        state = read(admin)
        if failed:
            refused += 1
            if state != old or "bad_alloc" not in error:
                partial += 1
                if first_partial is None:
                    first_partial = (limit, error)
        elif state != new:
            wrong += 1
    check(refused > 0, "%s: some limit refused it (%d of %d)" % (name, refused, len(LIMITS)))
    check(partial == 0, "%s: a refused write left the old state (%d partial%s)"
          % (name, partial, "" if first_partial is None else ", first at %d: %s" % first_partial))
    check(wrong == 0, "%s: a write that succeeded left the new state (%d wrong)" % (name, wrong))


def work_bytes(r):
    return int(r.info("memory")["barch_work_bytes"])


def is_error(reply, text):
    return isinstance(reply, redis.ResponseError) and text in str(reply)


def exec_batch(r, queue):
    p = r.pipeline(transaction=True)
    queue(p)
    return p.execute(raise_on_error=False)


def transaction(admin, r):
    """
    A failed command inside EXEC is one error entry in the array. The other
    commands run. That holds when EXEC runs as one transaction (SET and MSET
    only) and when it runs them one after another (HSET in the batch), and
    when the failed command is the last one.
    """
    mset = {"tm%d" % i: new_value(i) for i in range(N)}
    set_limit(admin, 0)
    admin.delete("ta", "tb", "hk", *mset)

    set_limit(admin, 2048)
    replies = exec_batch(r, lambda p: (p.set("ta", "1"), p.mset(mset), p.set("tb", "2")))
    set_limit(admin, 0)
    check(len(replies) == 3 and replies[0] is True and is_error(replies[1], "bad_alloc")
          and replies[2] is True, "EXEC transaction: the refused MSET is one error (%r)"
          % (replies,))
    check(admin.mget("ta", "tb") == ["1", "2"] and admin.exists(*mset) == 0,
          "EXEC transaction: the SETs are stored and no MSET key is")

    set_limit(admin, 2048)
    replies = exec_batch(r, lambda p: (p.set("ta", "3"), p.mset(mset)))
    set_limit(admin, 0)
    check(len(replies) == 2 and replies[0] is True and is_error(replies[1], "bad_alloc"),
          "EXEC transaction: a refused last command keeps the array (%r)" % (replies,))

    admin.set("hk", "string")
    replies = exec_batch(r, lambda p: (p.hset("hk", "f", "x"), p.set("tb", "4")))
    check(len(replies) == 2 and is_error(replies[0], "WRONGTYPE") and replies[1] is True,
          "EXEC one by one: WRONGTYPE is an error entry (%r)" % (replies,))
    replies = exec_batch(r, lambda p: (p.hset("hk", "f", "x"), p.set("tb", "5"), p.incr("hk")))
    check(len(replies) == 3 and is_error(replies[0], "WRONGTYPE") and replies[1] is True
          and is_error(replies[2], "not an integer"),
          "EXEC one by one: a failed last command keeps the array (%r)" % (replies,))
    check(admin.mget("ta", "tb") == ["3", "5"], "EXEC: the commands that ran are stored")


def exec_fits(admin, r):
    """
    A command in EXEC counts its own work, not the queue's. Find the lowest
    limit in the sweep that lets MSET through alone. One step above it, EXEC
    of two such MSETs and a SET runs all three, both as one transaction and
    one by one (an HSET in the batch).
    """
    first = {"fa%d" % i: new_value(i) for i in range(N)}
    second = {"fb%d" % i: new_value(i) for i in range(N)}
    keys = list(first) + list(second) + ["fs", "fh"]
    alone = None
    for at, limit in enumerate(LIMITS[:-1]):
        set_limit(admin, 0)
        admin.delete(*keys)
        set_limit(admin, limit)
        try:
            r.mset(first)
            alone = LIMITS[at + 1]
            break
        except redis.ResponseError:
            pass
    set_limit(admin, 0)
    check(alone is not None, "EXEC fits: MSET alone gets through some limit")
    if alone is None:
        return
    for label, extra in (("as one transaction", None), ("one by one", "fh")):
        set_limit(admin, 0)
        admin.delete(*keys)
        set_limit(admin, alone)
        replies = exec_batch(r, lambda p: (p.mset(first), p.set("fs", "1"), p.mset(second),
                                           extra and p.hset(extra, "f", "1")))
        set_limit(admin, 0)
        check(not any(isinstance(x, redis.ResponseError) for x in replies),
              "EXEC fits %s at %d: every command runs (%r)"
              % (label, alone, [str(x)[:30] for x in replies if isinstance(x, Exception)]))
        check(admin.exists(*first, *second, "fs") == 2 * N + 1,
              "EXEC fits %s: every key is stored" % label)


def body():
    admin = client()
    r = client()
    other = client()
    before = work_bytes(admin)
    for case in CASES:
        sweep(admin, r, case)
        set_limit(admin, 0)
        # the same keys again from another connection: the write locks were released
        case[1](other)
        check(case[5] != case[4] and case[3](other) == case[4],
              "%s: another client still writes the same keys" % case[0])
        other.set("after", case[0])
        check(r.get("after") == case[0], "%s: another client still reads and writes" % case[0])
    transaction(admin, r)
    exec_fits(admin, r)
    # only the INFO reply itself is charged while it is built, and the same each time
    check(work_bytes(admin) == before, "working bytes back where they started (%d, %d)"
          % (before, work_bytes(admin)))


def main():
    if os.environ.get("BARCH_TEST_ATTACH"):
        # a server started by hand with BARCH_TEST_FAULT=work_limit, e.g. under gdb
        body()
        print("%d failures" % failures)
        return 1 if failures else 0
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        env = scale.barch_child_env()
        env["BARCH_TEST_FAULT"] = "work_limit"
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log, env=env)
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
            if failures:
                log.flush()
                with open(log.name, "rb") as f:
                    tail = f.read()[-4000:]
                print("server log tail:\n" + tail.decode(errors="replace"))
    print("%d failures" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
