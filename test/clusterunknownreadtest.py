#!/usr/bin/env python3
"""
A write whose commit comes back unknown is never read - TODO 1066.

The soak's history check (DONE 1011) caught a read of an RPUSH that never
committed. The leader applies a client command's writes to its tree, holds the
shard's latch and commits them. When the commit came back unknown (leadership
lost), the writes stayed in the tree "since they may commit yet", and the latch
was let go. A read let in before that, waiting on the latch, then read them. The
entry was cut from the log by the next leader, so the read saw a value that never
existed.

Each round, on the space's leader:
  - a read is let in while the leader still holds its lease, and is held before it
    takes any latch (BARCH_TEST_READ_HOLD_FILE). It makes <file>.held to say so;
  - the leader goes mute (BARCH_TEST_MUTE_FILE): it sends no appends and no
    heartbeats. The RPUSH it takes next is in its log only. The other two elect
    one of themselves, the old leader hears the new term, and the RPUSH comes
    back UNKNOWN;
  - the read is let go. It must not hold the RPUSH's value: the copy is marked
    for a rebuild before the latch is let go, so the read is refused.
Then the old leader speaks again, is rebuilt, and all three must agree that the
value isn't there. A round counts once the RPUSH came back UNKNOWN and the lead
moved.

No sleeps and no time windows: the hold and the muting are files.

Ports are BARCH_TEST_PORT and the 15 after it.
"""
import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402
import clusternodes  # noqa: E402
from clusternodes import wait_for, leader_of, on_leader  # noqa: E402

scale.workdir()
BASE = scale.port(default=19400)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SPACE = "orders"
GROUP = "1"            # the first replicated space's group
ROUNDS = 6             # tries at a round that counts; it stops at 2 counted
failures = 0


def check(ok, what):
    global failures
    print("  %-66s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def mute_file(i):
    return os.path.join(os.getcwd(), "unknown_mute%d" % (i + 1))


def read_hold_file(i):
    return os.path.join(os.getcwd(), "unknown_read%d" % (i + 1))


def files(i):
    return mute_file(i), read_hold_file(i), read_hold_file(i) + ".held"


def touch(f):
    open(f, "w").close()


def remove(f):
    if os.path.exists(f):
        os.remove(f)


def join(n):
    try:
        n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
        return True
    except redis.ResponseError as e:
        if "already in a cluster" in str(e):
            return True
        if str(e).startswith("UNKNOWN"):
            return False
        raise


def settled():
    """all three agree on the space's leader and term, and have applied everything"""
    lines = [n.group_line(SPACE) for n in nodes]
    if not all(lines):
        return False
    keys = ("leader", "term", "committed", "applied")
    if not all(k in line.split() for line in lines for k in keys):
        return False                            # one is being rebuilt
    fields = [{k: line.split()[line.split().index(k) + 1] for k in keys} for line in lines]
    return (leader_of(nodes, SPACE) is not None
            and len({(f["leader"], f["term"], f["committed"]) for f in fields}) == 1
            and all(f["applied"] == f["committed"] for f in fields))


def on_all(key):
    """the list on every node, read where each is allowed: on the leader"""
    return on_leader(nodes, SPACE, lambda n: n.client(SPACE).execute_command("LRANGE", key, 0, -1))


for i in range(3):
    for f in files(i):
        remove(f)
nodes = [clusternodes.Node(i, BASE, BINARY, env={
    "BARCH_TEST_MUTE_FILE": mute_file(i), "BARCH_TEST_MUTE_GROUP": GROUP,
    "BARCH_TEST_READ_HOLD_FILE": read_hold_file(i)}) for i in range(3)]
try:
    print("a replicated space on three nodes")
    for n in nodes:
        n.start()
    nodes[0].client().execute_command("CLUSTER", "INIT")
    for n in nodes[1:]:
        check(wait_for(120, lambda: join(n)), "node %d joined" % n.i)
    check(wait_for(60, lambda: nodes[0].client("configuration").execute_command("SET", SPACE + ".raft", "on")),
          "the space is replicated")
    check(wait_for(60, lambda: leader_of(nodes, SPACE) is not None and all(
        "members 3" in n.group_line(SPACE) and "learners 0" in n.group_line(SPACE)
        and "learners 0" in n.group_line("cluster") for n in nodes)), "three voters")
    check(nodes[0].group_line(SPACE).startswith("group %s " % GROUP),
          "the space is group %s (%s)" % (GROUP, nodes[0].group_line(SPACE)[:20]))
    check(wait_for(60, settled), "the three agree")

    print("a read held across a write whose commit is unknown")
    counted, dirty = 0, 0
    for r in range(ROUNDS):
        key = "list%d" % r
        lost = "lost%d" % r
        # a committed first value, on whichever node leads
        old = on_leader(nodes, SPACE, lambda n: (n.client(SPACE).execute_command("RPUSH", key, "kept"), n)[1])
        if old is None:
            check(False, "a leader took the round's first write")
            break
        mute, hold, held = files(old.i)
        # two connections, opened one after the other, so on two of its io threads
        writer = old.client(SPACE)
        reader = old.client(SPACE)
        answer = {}

        def read():
            try:
                answer["read"] = reader.execute_command("LRANGE", key, 0, -1)
            except redis.RedisError as e:
                answer["read"] = "error: %s" % e

        others = [n for n in nodes if n is not old]
        touch(hold)
        t = threading.Thread(target=read)
        t.start()
        let_in = wait_for(30, lambda: os.path.exists(held) or not t.is_alive())
        let_in = let_in and t.is_alive()        # still waiting, so it was let in
        # the leader sends nothing: the append is taken and never leaves it, and
        # the other two elect one of themselves, which never had it
        touch(mute)
        try:
            writer.execute_command("RPUSH", key, lost)
            wrote = "ok"
        except redis.RedisError as e:
            wrote = str(e)
        remove(hold)
        t.join(60)
        moved = wait_for(120, lambda: any(n.leads(SPACE) for n in others))
        remove(mute)
        remove(held)
        writer.close()
        reader.close()
        got = answer.get("read")
        unknown = wrote.startswith("UNKNOWN")
        print("    round %d: read let in %s, the write answered %r, the read got %r, moved %s"
              % (r, let_in, wrote[:60], got, moved), flush=True)
        if let_in and unknown and moved:
            counted += 1
            # refused (TRYAGAIN) or a list without it are both right
            if isinstance(got, list) and lost in got:
                dirty += 1
        check(wait_for(120, settled), "the three agree again")
        final = on_all(key)
        check(isinstance(final, list) and lost not in final and "kept" in final,
              "the lost value isn't on the leader (%r)" % (final,))
        if counted >= 2:
            break
    check(counted > 0, "a round where the write came back UNKNOWN while the read waited (%d)" % counted)
    check(dirty == 0, "no held read saw the value of a write that never committed (%d did)" % dirty)
    check(wait_for(120, lambda: settled() and len({str(n.digest(SPACE)) for n in nodes}) == 1),
          "the three copies have the same digest")
finally:
    for n in nodes:
        for f in files(n.i):
            remove(f)
        n.stop()

print("FAILED" if failures else "all passed")
sys.exit(1 if failures else 0)
