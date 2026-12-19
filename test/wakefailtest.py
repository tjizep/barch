"""
A blocked pop that runs out of memory when it wakes - TODO 1118.

A blocked BLPOP, BLMPOP, BLMOVE, BZPOPMAX or BZMPOP does its pop when a push wakes it.
That pop runs on the connection's thread, outside any command. Nothing caught
a failed allocation there, so it left the thread and stopped the server.

BARCH_TEST_FAULT=heap_fail_wake makes CONFIG SET request_work_bytes N arm a
fault for the next blocked call to wake. Its Nth heap block fails, as from a
failed malloc. The push that wakes it runs whole.

For each N the waiter parks, the fault is armed, and a push wakes it. Then:

- the server is still running,
- the waiter gets an error and the key holds everything pushed, or it gets
  its pop and the key holds the rest,
- no client stays blocked.
"""
import os
import subprocess
import sys
import tempfile

import redis

import scale

scale.workdir()
PORT = scale.port(default=14121)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

WIDTH = 20
QUIET = 25
MOST = 3000
BLOCK_SECONDS = 60   # only a safety net: a waiter that is never answered gets nil
# also a safety net. The old server dropped the failed wake's thread loop, and the
# waiter heard nothing, not even its timeout
READ_SECONDS = BLOCK_SECONDS + 30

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


def info(r, section, field):
    return int(r.execute_command("INFO", section).get(field, 0))


ITEMS = ["e%02d" % i for i in range(WIDTH)]


def push_list(r, key):
    r.rpush(key, *ITEMS)


def push_zset(r, key):
    r.zadd(key, {m: i for i, m in enumerate(ITEMS)})


def list_state(r, key):
    return tuple(r.lrange(key, 0, -1))


def move_state(r, key):
    # the source, then the destination - TODO 1119
    return tuple(r.lrange(key, 0, -1)) + ("|",) + tuple(r.lrange(key + ":to", 0, -1))


def zset_state(r, key):
    return tuple(m for m, _ in r.zrange(key, 0, -1, withscores=True))


# (name, key, waiter command, push, state, state after a whole pop, reply of a whole pop)
CASES = [
    ("BLPOP", "wl", ["BLPOP", "wl", BLOCK_SECONDS], push_list, list_state,
     tuple(ITEMS[1:]), ["wl", ITEMS[0]]),
    ("BLMPOP", "wm", ["BLMPOP", BLOCK_SECONDS, 1, "wm", "LEFT", "COUNT", 10], push_list, list_state,
     tuple(ITEMS[10:]), ["wm", ITEMS[:10]]),
    ("BLMOVE", "wv", ["BLMOVE", "wv", "wv:to", "RIGHT", "LEFT", BLOCK_SECONDS], push_list, move_state,
     tuple(ITEMS[:-1]) + ("|", ITEMS[-1]), ITEMS[-1]),
    ("BZPOPMAX", "wz", ["BZPOPMAX", "wz", BLOCK_SECONDS], push_zset, zset_state,
     tuple(ITEMS[:-1]), ["wz", ITEMS[-1], WIDTH - 1]),
    ("BZMPOP", "wy", ["BZMPOP", BLOCK_SECONDS, 1, "wy", "MAX", "COUNT", 10], push_zset, zset_state,
     tuple(ITEMS[:-10]), None),
]


def bzmpop_reply_ok(reply):
    if not isinstance(reply, list) or len(reply) != 2 or reply[0] != "wy":
        return False
    return [m for m, _ in reply[1]] == ITEMS[::-1][:10]


def same_reply(got, want):
    # a score comes as a double in RESP3 and as a string in RESP2
    if isinstance(want, str):
        return got == want
    if not isinstance(got, list) or len(got) != len(want):
        return False
    return all(float(g) == w if isinstance(w, int) else g == w for g, w in zip(got, want))


def wait_parked(r, base):
    # waits on a state, not a time: the waiter is on the key's list
    while info(r, "clients", "blocked_clients") != base + 1:
        pass


def run_case(name, key, command, push, state, new, want_reply, proc):
    other = client()
    full = tuple(ITEMS) + (("|",) if state is move_state else ())   # members in push order
    hits = 0
    quiet = 0
    n = 0
    while quiet < QUIET and n < MOST:
        n += 1
        other.delete(key, key + ":to")
        base = info(other, "clients", "blocked_clients")
        waiter = redis.Connection(host="127.0.0.1", port=PORT, socket_timeout=READ_SECONDS,
                                  decode_responses=True)
        waiter.send_command(*command)
        wait_parked(other, base)
        before = info(other, "memory", "barch_test_heap_failures")
        other.execute_command("CONFIG", "SET", "request_work_bytes", str(n))
        push(other, key)
        try:
            reply = waiter.read_response()
        except redis.TimeoutError:
            # its connection's thread may be gone too: nothing after this is sure
            return check(False, "%s at block %d: the waiter is never answered" % (name, n))
        except redis.ConnectionError:
            reply = "connection closed"
        except redis.ResponseError as e:
            reply = "error: %s" % e
        waiter.disconnect()
        if proc.poll() is not None:
            return check(False, "%s at block %d: the server stopped" % (name, n))
        # the fault was armed for a wake: take it back if the wake never used it
        other.execute_command("CONFIG", "SET", "request_work_bytes", "0")
        if info(other, "memory", "barch_test_heap_failures") > before:
            hits += 1
            quiet = 0
        else:
            quiet += 1
        got = state(other, key)
        if isinstance(reply, str) and reply.startswith("error"):
            check("use after free" not in reply, "%s at block %d: %s" % (name, n, reply))
            check(got == full, "%s at block %d: an error left %r" % (name, n, got))
        else:
            ok = bzmpop_reply_ok(reply) if want_reply is None else same_reply(reply, want_reply)
            check(ok, "%s at block %d: reply %r" % (name, n, reply))
            check(got == new, "%s at block %d: a pop left %r" % (name, n, got))
        check(info(other, "clients", "blocked_clients") == base,
              "%s at block %d: a client stays blocked" % (name, n))
    check(n < MOST, "%s: the sweep ends" % name)
    check(hits > 0, "%s: the fault reached the woken pop" % name)
    print("  %-8s %4d faults, %d failures so far" % (name, hits, failures), flush=True)


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        env = scale.barch_child_env()
        env["BARCH_TEST_FAULT"] = "heap_fail_wake"
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log, env=env)
        try:
            scale.wait_for_port(PORT, proc=proc)
            only = os.environ.get("WAKE_FAIL_CASES")
            for case in CASES:
                if only and case[0] not in only.split(","):
                    continue
                if run_case(*case, proc) is False or proc.poll() is not None:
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
