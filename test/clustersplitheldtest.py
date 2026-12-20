#!/usr/bin/env python3
"""
A follower applies a split's hand-off while its cluster record already lists the
new group - TODO 1145.

The hand-off apply shrank the old group's run, then queued the hand-off for the
cluster's thread. open_spaces on that thread leaves a split's new group alone while
the hand-off is queued, or while an old group still owns the shards. Between the
two steps neither held, so a member of the old group copied the space and started
the new group "waiting to be added", as an outsider. Nobody added it, and the
members never agreed. TestClusterTxSplit hit it under TSan on CI.

BARCH_TEST_HANDOFF_HOLD makes every follower of the split group stop inside the
hand-off until its record lists the new group and two cluster ticks have run.

What has to hold:
  - CLUSTER SPLIT answers the new group;
  - each follower held the hand-off and let it go;
  - every member starts the new group from the hand-off, none waiting to be added;
  - every member runs both groups as a voter, and the copies match;
  - every key written before the split reads back.

Ports are BARCH_TEST_PORT and the 19 after it.
"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402
import clusternodes  # noqa: E402
from clusternodes import wait_for, leader_of  # noqa: E402

scale.workdir()
BASE = scale.port(default=23100)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SPACE = "orders"
NEW = SPACE + "/1"
KEYS = ["k%d" % i for i in range(64)]
failures = 0


def check(ok, what):
    global failures
    print("  %-66s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


nodes = [clusternodes.Node(i, BASE, BINARY, ["raft_snapshot_entries=200"], env={"BARCH_TEST_HANDOFF_HOLD": "1"})
         for i in range(3)]
by_port = {n.port: n for n in nodes}


def groups_of(n):
    """label -> the node's INFO line for each of the space's groups"""
    out = {}
    for l in n.info():
        if not l.startswith("group ") or (" spaces %s" % SPACE) not in l:
            continue
        m = re.search(r" label (\S+)", l)
        out[m.group(1) if m else SPACE] = l
    return out


def voters(labels):
    def done():
        for n in nodes:
            g = groups_of(n)
            for lab in labels:
                if "members 3" not in g.get(lab, "") or "learners 0" not in g.get(lab, ""):
                    return False
        return True
    return done


def led(label):
    return any("(this node)" in groups_of(n).get(label, "") for n in nodes)


def log_of(n):
    with open(n.dir + ".log", errors="replace") as f:
        return re.sub(r"\x1b\[[0-9;]*m", "", f.read())


def following(cmd, *args):
    """cmd through redirects; None while no node knows the group's leader yet"""
    for start in nodes:
        target = start
        for _ in range(4):
            try:
                return target.client(SPACE).execute_command(cmd, *args)
            except redis.ResponseError as e:
                m = re.match(r"NOTLEADER 127\.0\.0\.1:(\d+)", str(e))
                if not m:
                    break
                target = by_port[int(m.group(1))]
    return None


def read_back():
    got = {}

    def done():
        for k in KEYS:
            if k not in got:
                v = following("GET", k)
                if v is None:
                    return False
                got[k] = v
        return True
    wait_for(60, done)
    return got


try:
    print("a replicated space in one group")
    for n in nodes:
        n.start()
    nodes[0].client().execute_command("CLUSTER", "INIT")
    for n in nodes[1:]:
        n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
    nodes[0].client("configuration").execute_command("SET", SPACE + ".raft", "on")
    check(wait_for(60, voters([SPACE])), "three voters")
    check(wait_for(60, lambda: all(following("SET", k, k) for k in KEYS)), "%d keys written" % len(KEYS))

    print("a split, with each follower holding the hand-off")
    boss = leader_of(nodes, "cluster")
    said = boss.client().execute_command("CLUSTER", "SPLIT", SPACE)
    m = re.match(r"OK %s group (\d+)" % re.escape(NEW), str(said))
    check(m is not None, "CLUSTER SPLIT answers the new group (%s)" % said)
    h = m.group(1) if m else "?"
    held = "test hold on the hand-off to group %s let go" % h
    check(wait_for(90, lambda: sum(held in log_of(n) for n in nodes) == 2), "both followers held it and let go")
    check(wait_for(60, voters([SPACE, NEW])), "every member runs both groups as a voter")
    check(wait_for(30, lambda: led(SPACE) and led(NEW)), "and each group has a leader")
    waiting = [n.i + 1 for n in nodes if re.search(r"raft group %s started .* waiting to be added" % h, log_of(n))]
    check(not waiting, "no member started the new group waiting to be added (%s)" % waiting)
    took = [n.i + 1 for n in nodes if ("cluster: group %s %s took shards" % (h, NEW)) in log_of(n)]
    check(len(took) == 3, "every member took the shards from the hand-off (%s)" % took)
    check(wait_for(60, lambda: len(set(n.digest(SPACE)[0] for n in nodes)) == 1), "the copies match")
    got = read_back()
    wrong = [k for k in KEYS if got.get(k) != k]
    check(not wrong, "every key reads back (%d wrong)" % len(wrong))
finally:
    for n in nodes:
        n.stop()

print("FAILED" if failures else "all passed")
sys.exit(1 if failures else 0)
