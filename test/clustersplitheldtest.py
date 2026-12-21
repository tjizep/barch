#!/usr/bin/env python3
"""
A split's hand-off, held or crashed on a follower at the test point
handoff_applied - TODO 1145, 1147. See docs/TEST-POINTS.md.

The race (TODO 1145): the hand-off apply shrank the old group's run, then queued
the hand-off for the cluster's thread. open_spaces on that thread leaves a split's
new group alone while the hand-off is queued, or while an old group still owns the
shards. Between the two steps neither held, so a member of the old group copied the
space and started the new group "waiting to be added", as an outsider. Nobody added
it, and the members never agreed. TestClusterTxSplit hit it under TSan on CI.

Each follower holds at handoff_applied until its cluster group has applied the
new record and two more cluster ticks have run, so open_spaces sees the record
while the hand-off is at that point.

The crash: a second split, with one follower exiting at handoff_applied. It comes
back from its log and must start the new group from the hand-off like the others.

What has to hold:
  - CLUSTER SPLIT answers the new group;
  - both followers stop at handoff_applied, and go on when let go;
  - every member starts the new group from the hand-off, none waiting to be added;
  - every member runs every group as a voter, each group has a leader, and the
    copies match;
  - a follower killed at handoff_applied comes back into the new group the same way;
  - every key written before the splits reads back.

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
KEYS = ["k%d" % i for i in range(64)]
POINT = "handoff_applied"
failures = 0


def check(ok, what):
    global failures
    print("  %-66s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def points_dir(i):
    d = os.path.join(os.getcwd(), "n%d.points" % (i + 1))
    os.makedirs(d, exist_ok=True)
    for f in os.listdir(d):
        os.remove(os.path.join(d, f))
    return d


nodes = [clusternodes.Node(i, BASE, BINARY, ["raft_snapshot_entries=200"],
                           env={"BARCH_TEST_POINTS": POINT, "BARCH_TEST_POINT_DIR": points_dir(i)})
         for i in range(3)]
by_port = {n.port: n for n in nodes}


def point_file(n, ext):
    return os.path.join(n.env["BARCH_TEST_POINT_DIR"], POINT + ext)


def arm(n, action):
    open(point_file(n, "." + action), "w").close()


def disarm(n, action):
    if os.path.exists(point_file(n, "." + action)):
        os.remove(point_file(n, "." + action))


def clear_marks(n):
    for ext in (".at", ".passed"):
        if os.path.exists(point_file(n, ext)):
            os.remove(point_file(n, ext))


def at_point(n):
    return os.path.exists(point_file(n, ".at"))


def groups_of(n):
    """label -> the node's INFO line for each of the space's groups"""
    out = {}
    for l in n.info():
        if not l.startswith("group ") or (" spaces %s" % SPACE) not in l:
            continue
        m = re.search(r" label (\S+)", l)
        out[m.group(1) if m else SPACE] = l
    return out


def cluster_group(n):
    for l in n.info():
        if l.startswith("group 0 "):
            return l
    return ""


def number(line, word):
    m = re.search(r"\b%s (\d+)" % word, line)
    return int(m.group(1)) if m else -1


def ticks(n):
    return number(n.info()[1], "ticks")


def settled(labels):
    def done():
        for n in nodes:
            g = groups_of(n)
            for lab in labels:
                if "members 3" not in g.get(lab, "") or "learners 0" not in g.get(lab, ""):
                    return False
        return all(any("(this node)" in groups_of(n).get(lab, "") for n in nodes) for lab in labels)
    return done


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


def started_waiting(h):
    return [n.i + 1 for n in nodes if re.search(r"raft group %s started .* waiting to be added" % h, log_of(n))]


def took_shards(h, label):
    return [n.i + 1 for n in nodes if ("cluster: group %s %s took shards" % (h, label)) in log_of(n)]


def split(label, new, boss=None):
    boss = boss or leader_of(nodes, "cluster")
    said = boss.client().execute_command("CLUSTER", "SPLIT", label)
    m = re.match(r"OK %s group (\d+)" % re.escape(new), str(said))
    check(m is not None, "CLUSTER SPLIT %s answers the new group (%s)" % (label, said))
    # the record is committed once SPLIT answers
    return (m.group(1) if m else "?"), number(cluster_group(boss), "committed")


try:
    print("a replicated space in one group")
    for n in nodes:
        n.start()
    nodes[0].client().execute_command("CLUSTER", "INIT")
    for n in nodes[1:]:
        n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
    nodes[0].client("configuration").execute_command("SET", SPACE + ".raft", "on")
    check(wait_for(60, settled([SPACE])), "three voters and a leader")
    check(wait_for(60, lambda: all(following("SET", k, k) for k in KEYS)), "%d keys written" % len(KEYS))

    print("a split, with each follower held at %s" % POINT)
    for n in nodes:
        arm(n, "hold")
    first = SPACE + "/1"
    h, record_at = split(SPACE, first)
    check(wait_for(60, lambda: sum(at_point(n) for n in nodes) == 2), "both followers stop there")
    held = [n for n in nodes if at_point(n)]
    # let open_spaces see the record while they're held
    for n in held:
        wait_for(60, lambda: number(cluster_group(n), "applied") >= record_at)
        t0 = ticks(n)
        wait_for(60, lambda: ticks(n) >= t0 + 2)
    check(all(number(cluster_group(n), "applied") >= record_at for n in held),
          "each has applied the record and run two ticks since")
    for n in nodes:
        disarm(n, "hold")
    check(wait_for(60, lambda: all(os.path.exists(point_file(n, ".passed")) for n in held)), "and both go on")
    check(wait_for(60, settled([SPACE, first])), "every member runs both groups as a voter, each led")
    check(not started_waiting(h), "no member started the new group waiting to be added (%s)" % started_waiting(h))
    check(len(took_shards(h, first)) == 3,
          "every member took the shards from the hand-off (%s)" % took_shards(h, first))
    check(wait_for(60, lambda: len(set(n.digest(SPACE)[0] for n in nodes)) == 1), "the copies match")

    print("a second split, with a follower killed at %s" % POINT)
    for n in nodes:
        clear_marks(n)
    # a follower of the group being split that doesn't run the SPLIT itself
    boss = leader_of(nodes, "cluster")
    victim = next(n for n in nodes if n is not boss and "(this node)" not in groups_of(n).get(first, ""))
    arm(victim, "crash")
    second = SPACE + "/2"
    h2, _ = split(first, second, boss)
    check(wait_for(60, lambda: victim.proc.poll() is not None), "node %d exits there" % (victim.i + 1))
    check(victim.proc.returncode == 91, "with the test point's code (%s)" % victim.proc.returncode)
    victim.proc = None
    disarm(victim, "crash")
    victim.start()
    labels = [SPACE, first, second]
    check(wait_for(90, settled(labels)), "it comes back, and every member runs all three groups, each led")
    check(not started_waiting(h2), "no member started the new group waiting to be added (%s)" % started_waiting(h2))
    check(wait_for(60, lambda: len(set(n.digest(SPACE)[0] for n in nodes)) == 1), "the copies match")

    got = read_back()
    wrong = [k for k in KEYS if got.get(k) != k]
    check(not wrong, "every key reads back (%d wrong)" % len(wrong))
finally:
    for n in nodes:
        n.stop()

print("FAILED" if failures else "all passed")
sys.exit(1 if failures else 0)
