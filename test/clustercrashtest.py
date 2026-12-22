#!/usr/bin/env python3
"""
A cluster node killed at each named place in its Raft code - TODO 1152. See
docs/TEST-POINTS.md for the points.

test/torn_write_fuzz.py does this for one node's own files. Here the files are a
Raft group's log and the shard files its snapshots stand for, and the rest of the
group carries on meanwhile. The points cover:

  the log        a record half written, written, synced; compacted; rewritten
  a snapshot     the spaces saved but not its index; one copied from the leader,
                 with the log compacted for it, with its index saved
  a split        the new group's file made, the group started, its run saved
  a JOIN         the cluster group's file made

"port" isn't a crash: a split's new group that can't start, because its port is taken.

For each point one node is armed, the test makes the node reach it, and the node
exits there with code 91. The others take more writes, and it starts again.

What has to hold after each:
  - every member is a voter of every group, and each group has one leader;
  - all three copies match;
  - every acknowledged write reads back, on the crashed node's copy too: DIGEST
    compares whole copies, and the reads go to the leader.

With no arguments every case runs. With names, only those.
Ports are BARCH_TEST_PORT and the 19 after it.
"""
import os
import re
import socket
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402
import clusternodes  # noqa: E402
from clusternodes import wait_for, leader_of  # noqa: E402

scale.workdir()
BASE = scale.port(default=23200)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SPACE = "orders"
SNAPSHOT_EVERY = 100
LOG = ["log_entry_torn", "log_appended", "log_synced"]
OWN_SNAPSHOT = ["snapshot_spaces_saved", "log_compacted"]
REWRITE = ["log_rewrite_synced", "log_rewrite_renamed"]
INSTALL = ["snapshot_copied", "snapshot_last_object", "log_install_torn", "snapshot_applying", "snapshot_installed"]
SPLIT = ["group_file_opened", "split_group_started", "split_group_ranged"]
POINTS = LOG + OWN_SNAPSHOT + REWRITE + INSTALL + SPLIT
WANTED = sys.argv[1:]
failures = 0


def check(ok, what):
    global failures
    print("  %-70s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1
    return ok


class Cluster:
    """three nodes, one replicated space, and what it acknowledged"""

    def __init__(self):
        self.nodes = []
        self.by_port = {}
        for _ in range(3):
            self.another()
        self.labels = [SPACE]
        self.acked = {}
        self.count = 0
        self.links = {}

    def another(self):
        i = len(self.nodes)
        d = os.path.join(os.getcwd(), "n%d.points" % (i + 1))
        os.makedirs(d, exist_ok=True)
        for f in os.listdir(d):
            os.remove(os.path.join(d, f))
        n = clusternodes.Node(
            i, BASE, BINARY, ["raft_snapshot_entries=%d" % SNAPSHOT_EVERY],
            env={"BARCH_TEST_POINTS": ",".join(POINTS), "BARCH_TEST_POINT_DIR": d})
        self.nodes.append(n)
        self.by_port[n.port] = n
        return n

    def up(self):
        return [n for n in self.nodes if n.proc]

    def begin(self):
        for n in self.nodes:
            n.start()
        self.nodes[0].client().execute_command("CLUSTER", "INIT")
        for n in self.nodes[1:]:
            n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(self.nodes[0].port))
        self.nodes[0].client("configuration").execute_command("SET", SPACE + ".raft", "on")
        return wait_for(90, self.settled)

    def groups_of(self, n):
        """label -> the node's INFO line for each of the space's groups"""
        out = {}
        for l in n.info():
            if l.startswith("group ") and (" spaces %s" % SPACE) in l:
                m = re.search(r" label (\S+)", l)
                out[m.group(1) if m else SPACE] = l
        return out

    def group(self, label):
        for n in self.up():
            l = self.groups_of(n).get(label)
            if l:
                return int(re.match(r"group (\d+)", l).group(1))
        return None

    def leader(self, label):
        for n in self.up():
            try:
                if "(this node)" in self.groups_of(n).get(label, ""):
                    return n
            except redis.RedisError:
                pass
        return None

    def settled(self):
        seen = [self.groups_of(n) for n in self.nodes]
        members = "members %d" % len(self.nodes)
        for g in seen:
            for lab in self.labels:
                if members not in g.get(lab, "") or "learners 0" not in g.get(lab, ""):
                    return False
        # the cluster's own group too, so the next change doesn't wait on this one
        if any(members not in n.group_line("cluster") or "learners 0" not in n.group_line("cluster")
               for n in self.nodes):
            return False
        return all(sum("(this node)" in g[lab] for g in seen) == 1 for lab in self.labels)

    def link(self, n):
        c = self.links.get(n.port)
        if c is None or c[0] is not n.proc:
            c = self.links[n.port] = (n.proc, n.client(SPACE))
        return c[1]

    def ask(self, *cmd):
        """cmd through redirects, asked again until a leader answers. An UNKNOWN or
        a dead connection may have done it, and asking again settles that"""
        got = []

        def once():
            for start in self.up():
                target = start
                for _ in range(4):
                    try:
                        got.append(self.link(target).execute_command(*cmd))
                        return True
                    except redis.ResponseError as e:
                        m = re.match(r"NOTLEADER 127\.0\.0\.1:(\d+)", str(e))
                        if not m or not self.by_port[int(m.group(1))].proc:
                            break
                        target = self.by_port[int(m.group(1))]
                    except (redis.ConnectionError, redis.TimeoutError):
                        self.links.pop(target.port, None)
                        break
            return False
        if not once():
            wait_for(60, once)
        return got[0] if got else None

    def write(self, count, size=0):
        """new keys and overwrites, each acknowledged before the next"""
        for _ in range(count):
            self.count += 1
            k, v = "k%d" % (self.count % 400), ("v%d" % self.count).ljust(size, ".")
            if not self.ask("SET", k, v):
                return False
            self.acked[k] = v
        return True

    def arm(self, n, point, group=None, action="crash"):
        d = n.env["BARCH_TEST_POINT_DIR"]
        # renamed into place: barchd reads the group from it
        with open(os.path.join(d, "arming"), "w") as f:
            f.write("" if group is None else "%d\n" % group)
        os.rename(os.path.join(d, "arming"), os.path.join(d, point + "." + action))

    def disarm(self, n, point, action="crash"):
        os.remove(os.path.join(n.env["BARCH_TEST_POINT_DIR"], point + "." + action))

    def split(self, label, pick, before=lambda n, group: None, after=lambda n: None):
        """
        CLUSTER SPLIT label, with before(node, new group) run on the node pick(boss)
        chooses. A group can hand its leadership over just then, and the split is
        refused with nothing done: after(node) undoes that, and it's asked again.
        """
        new = "%s/%d" % (SPACE, len(self.labels))
        group = max(self.group(l) for l in self.labels) + 1
        got = []

        def once():
            boss = leader_of(self.nodes, "cluster")
            n = pick(boss) if boss and self.leader(label) else None
            if n is None:
                return False
            before(n, group)
            try:
                got.append((n, boss.client().execute_command("CLUSTER", "SPLIT", label)))
                return True
            except redis.ResponseError:
                after(n)
                return False
        wait_for(60, once)
        n, said = got[0] if got else (None, None)
        check(str(said).startswith("OK %s group %d" % (new, group)), "CLUSTER SPLIT answers the new group (%s)" % said)
        return n, new, group

    def follower_of(self, label):
        """a node that leads neither the group nor the cluster"""
        return lambda boss: next(x for x in self.nodes if x is not boss and x is not self.leader(label))

    def crashed(self, n, point, push=None):
        """n exits at the point; push() makes it go there, a bit at a time"""
        def gone():
            if n.proc.poll() is not None:
                return True
            if push:
                push()
            return False
        ok = check(wait_for(90, gone), "node %d exits at %s" % (n.i + 1, point))
        if ok:
            ok = check(n.proc.returncode == 91, "with the test point's code (%s)" % n.proc.returncode)
            n.proc = None
        self.disarm(n, point)
        return ok

    def whole(self):
        """everything that has to hold once all three are up"""
        ok = check(wait_for(90, self.settled), "every member votes in %s, each with one leader" % ", ".join(self.labels))
        if not ok:
            for n in self.nodes:
                for lab, l in self.groups_of(n).items():
                    print("      node %d: %s" % (n.i + 1, l))
        ok &= check(self.write(5), "it takes writes")
        same = wait_for(60, lambda: len(set(n.digest(SPACE)[0] for n in self.nodes)) == 1)
        ok &= check(same, "the copies match")
        if not same:
            for n in self.nodes:
                print("      node %d: %s" % (n.i + 1, n.digest(SPACE)))
        wrong = [k for k, v in self.acked.items() if self.ask("GET", k) != v]
        ok &= check(not wrong, "every acknowledged write reads back (%d of %d wrong)" % (len(wrong), len(self.acked)))
        return ok

    def stop(self):
        for n in self.nodes:
            if n.proc and n.proc.poll() is not None:
                clusternodes.bad_exits.append("node %d had exited with %s" % (n.i + 1, n.proc.returncode))
                n.proc = None
            n.stop()


def back(c, n):
    check(c.write(20), "the others take writes")
    n.start()
    return c.whole()


def at_log_point(c, point, leading, size=0):
    label = c.labels[0]
    print("%s, on the %s" % (point, "leader" if leading else "follower"))
    boss = c.leader(label)
    n = boss if leading else next(x for x in c.nodes if x is not boss)
    c.arm(n, point, c.group(label))
    if c.crashed(n, point, lambda: c.write(1 if not size else 20, size)):
        back(c, n)


def at_install(c, point, label):
    """a follower too far behind for the log, so it's sent a snapshot"""
    print("%s, for %s" % (point, label))
    boss = c.leader(label)
    n = next(x for x in c.nodes if x is not boss)
    g = c.group(label)
    at = int(re.search(r"\bcommitted (\d+)", c.groups_of(n)[label]).group(1))
    n.stop()

    def compacted():
        c.write(50)
        b = c.leader(label)
        m = re.search(r"\blog_start (\d+)", c.groups_of(b)[label]) if b else None
        return m is not None and int(m.group(1)) > at + 1
    if not check(wait_for(120, compacted), "the leader's log starts past what node %d has" % (n.i + 1)):
        n.start()
        return
    c.arm(n, point, g)
    try:
        n.start()
    except AssertionError:
        pass            # it got there before it answered a PING
    if c.crashed(n, point):
        back(c, n)


def at_split(c, point):
    label = c.labels[-1]
    print("%s, as %s splits" % (point, label))
    n, new, _ = c.split(label, c.follower_of(label), lambda n, group: c.arm(n, point, group),
                        lambda n: c.disarm(n, point))
    c.labels.append(new)
    if c.crashed(n, point):
        back(c, n)


def at_split_alone(c):
    """
    The new group's file is made and the node goes before anyone is in it. Then it
    comes back with nobody else up. With others up, the group's leader usually
    reaches it before it can elect itself, and that hides a group of one.
    """
    label = c.labels[-1]
    print("alone: killed with the file of %s's new group made, and back by itself" % label)
    n, new, _ = c.split(label, c.follower_of(label), lambda n, group: c.arm(n, "group_file_opened", group, "hold"),
                        lambda n: c.disarm(n, "group_file_opened", "hold"))
    d = n.env["BARCH_TEST_POINT_DIR"]
    check(wait_for(60, lambda: os.path.exists(os.path.join(d, "group_file_opened.at"))), "node %d stops there" % (n.i + 1))
    # so it knows of the new group when it's back
    at = leader_of(c.nodes, "cluster").field("cluster", "committed")
    check(wait_for(60, lambda: n.field("cluster", "applied") >= at), "and has the split's record")
    n.kill()
    c.disarm(n, "group_file_opened", "hold")
    others = [x for x in c.nodes if x is not n]
    for x in others:
        x.stop()
    n.start()

    def ticks():
        return int(re.search(r"\bticks (\d+)", n.info()[1]).group(1))
    t0 = ticks()
    wait_for(60, lambda: ticks() >= t0 + 3)
    line = c.groups_of(n).get(new, "")
    check("members 1 " not in line + " ", "it isn't a group of one (%s)" % (line or "not started"))
    refused_alone(c, n, "and takes no write by itself")
    for x in others:
        x.start()
    c.labels.append(new)
    c.whole()


def refused_alone(c, n, what):
    """n takes no write of its own for keys that go to groups not running there"""
    took = []
    for i in range(64):
        try:
            c.link(n).execute_command("SET", "alone%d" % i, "x")
            took.append(i)
        except redis.ResponseError:
            pass
    check(not took, "%s (%d of 64 taken)" % (what, len(took)))


def at_taken_port(c):
    """
    A split whose new group can't listen on the node that leads the old one. That
    node still takes writes for the shards it kept. One it takes for a shard it
    handed off has to reach the new group like any other, so it counts as
    acknowledged: whole() finds one that went nowhere.
    """
    print("port: something else has the new group's port on the old group's leader")
    held = {}

    def take(n, group):
        held[n] = socket.create_server(("127.0.0.1", n.raft + group))
    n, new, group = c.split(SPACE, lambda boss: c.leader(SPACE), take, lambda n: held.pop(n).close())
    with held[n]:
        # twice: a tick tries the hand-off, and then the group from the split's record
        check(wait_for(60, lambda: open(n.dir + ".log").read().count(
            "could not start raft group %d on port" % group) >= 2), "node %d can't start it" % (n.i + 1))
        took = 0
        for i in range(64):
            try:
                c.link(n).execute_command("SET", "port%d" % i, "x")
                c.acked["port%d" % i] = "x"
                took += 1
            except redis.ResponseError:
                pass
        check(took < 64, "it takes only writes for the shards it kept (%d of 64)" % took)
    c.labels.append(new)
    c.whole()


def at_join(c):
    """a node killed in CLUSTER JOIN isn't in the cluster, and can join again"""
    print("join: a fourth node killed as its cluster group's file is made")
    n = c.another()
    n.start()
    c.arm(n, "group_file_opened", 0)
    try:
        n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(c.nodes[0].port))
        check(False, "JOIN doesn't answer")
    except redis.ConnectionError:
        pass
    if not c.crashed(n, "group_file_opened"):
        return
    n.start()
    check(not n.group_line("cluster"), "it comes back in no cluster (%s)" % n.group_line("cluster"))
    check(n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(c.nodes[0].port)) is not None,
          "and joins when asked again")
    c.whole()


def wanted(name):
    return not WANTED or name in WANTED


def log_and_snapshots(c):
    for p in LOG:
        for leading in (False, True):
            if wanted(p):
                at_log_point(c, p, leading)
    for p in OWN_SNAPSHOT:
        if wanted(p):
            at_log_point(c, p, False)
    for p in REWRITE:
        if wanted(p):
            at_log_point(c, p, False, 40000)      # it's rewritten once it's past 4MB
    for p in INSTALL:
        if wanted(p):
            at_install(c, p, SPACE)


def splits(c):
    for p in SPLIT[:2]:
        if wanted(p):
            at_split(c, p)


def more_splits(c):
    if wanted(SPLIT[2]):
        at_split(c, SPLIT[2])
    if wanted("alone"):
        at_split_alone(c)


def split_snapshots(c):
    if not any(wanted(p) for p in INSTALL + ["port", "join"]):
        return
    if wanted("port"):
        at_taken_port(c)
    else:
        c.labels.append(c.split(SPACE, lambda boss: boss)[1])
        check(wait_for(90, c.settled), "the space is split")
    for p in INSTALL:
        if wanted(p):
            # a split space's copy comes key by key, not as shard files
            at_install(c, p, c.labels[1])
    if wanted("join"):
        at_join(c)


# a cluster each: a node has ports for four groups, the cluster's and three more
for cases, names in ((log_and_snapshots, LOG + OWN_SNAPSHOT + REWRITE + INSTALL), (splits, SPLIT[:2]),
                     (more_splits, SPLIT[2:] + ["alone"]), (split_snapshots, INSTALL + ["port", "join"])):
    if not any(wanted(n) for n in names):
        continue
    cluster = Cluster()
    try:
        print("three nodes and a replicated space")
        check(cluster.begin(), "three voters and a leader")
        check(cluster.write(150), "writes")
        cases(cluster)
    finally:
        cluster.stop()

print("FAILED" if failures else "all passed")
sys.exit(1 if failures else 0)
