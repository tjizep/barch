#!/usr/bin/env python3
"""
Regression tests for Raft audit TODOs 1159-1164.

Uses one data space (`orders`, groups 1..3) so all four groups (0..3) fit inside
clusternodes.Node's 4-port stride per node.

Covers:
  - TODO 1159: rebuild() keeps needs_rebuild and stays stopped when copy_from()
    fails, then retries once a leader is reachable, saves before restarting, and
    converges with no lost writes.
  - TODO 1160: a paused follower that catches up across a CLUSTER SPLIT via a
    snapshot updates its running group's [from, to) shard range from the snapshot
    and joins the split-born group as a voter.
  - TODO 1164: CLUSTER DIGEST on a split space returns TRYAGAIN while a non-first
    group of the space is rebuilding.
  - TODO 1162 / 1163: range-walk transactions and a second split on an already
    split group keep fences intact and converge with zero strays.
  - TODO 1297: CLUSTER SPLIT followed immediately by CLUSTER REMOVE of a 4th
    voter starts the split-born group on surviving voters without data loss.

Ports are BARCH_TEST_PORT and the 19 after it.
"""
import os
import re
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402
import clusternodes  # noqa: E402
from clusternodes import wait_for, leader_of, on_leader  # noqa: E402

scale.workdir()
BASE = scale.port(default=32500)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SPACE = "orders"
failures = 0


def check(ok, what):
    global failures
    print("  %-66s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def points_dir(i):
    d = os.path.join(os.getcwd(), "audit_n%d.points" % (i + 1))
    os.makedirs(d, exist_ok=True)
    for f in os.listdir(d):
        os.remove(os.path.join(d, f))
    return d


nodes = [
    clusternodes.Node(
        i, BASE, BINARY,
        ["raft_snapshot_entries=40"],
        env={
            "BARCH_TEST_POINTS": "rebuild_copy,rebuild_copied",
            "BARCH_TEST_POINT_DIR": points_dir(i),
        },
    )
    for i in range(3)
]
by_port = {n.port: n for n in nodes}


def point_path(n, name, ext):
    return os.path.join(n.env["BARCH_TEST_POINT_DIR"], name + ext)


def arm(n, name, action, group=None):
    tmp = point_path(n, name, ".tmp")
    with open(tmp, "w") as f:
        if group is not None:
            f.write("%d\n" % group)
    os.replace(tmp, point_path(n, name, "." + action))


def disarm(n, name, action):
    if "BARCH_TEST_POINT_DIR" not in n.env:
        return
    p = point_path(n, name, "." + action)
    if os.path.exists(p):
        os.remove(p)


def clear_marks(n, name):
    for ext in (".at", ".passed"):
        p = point_path(n, name, ext)
        if os.path.exists(p):
            os.remove(p)


def at_point(n, name):
    return os.path.exists(point_path(n, name, ".at"))


def groups_of(n, space):
    out = {}
    for l in n.info():
        if not l.startswith("group "):
            continue
        token = " spaces %s" % space
        pos = l.find(token)
        if pos == -1:
            continue
        end = pos + len(token)
        if end < len(l) and l[end] != " ":
            continue
        m = re.search(r"shards (\d+)-(\d+) label (\S+)", l)
        gnum = int(l.split()[1])
        if m:
            out[m.group(3)] = (gnum, int(m.group(1)), int(m.group(2)), l)
        else:
            out[space] = (gnum, None, None, l)
    return out


def group_leader(space, label, among=None):
    for n in (among or nodes):
        if not n.proc:
            continue
        try:
            g = groups_of(n, space).get(label)
            if g and "(this node)" in g[3]:
                return n
        except redis.RedisError:
            pass
    return None


def set_following(space, key, val, among=None):
    pool = among or nodes
    target = pool[0]
    for _ in range(40):
        try:
            target.client(space).execute_command("SET", key, val)
            return True
        except redis.ResponseError as e:
            m = re.match(r"NOTLEADER 127\.0\.0\.1:(\d+)", str(e))
            if m and int(m.group(1)) in by_port:
                target = by_port[int(m.group(1))]
            else:
                time.sleep(0.05)
        except redis.RedisError:
            target = pool[(pool.index(target) + 1) % len(pool)] if target in pool else pool[0]
            time.sleep(0.05)
    return False


def get_following(space, key, among=None):
    pool = among or nodes
    target = pool[0]
    for _ in range(40):
        try:
            return target.client(space).execute_command("GET", key)
        except redis.ResponseError as e:
            m = re.match(r"NOTLEADER 127\.0\.0\.1:(\d+)", str(e))
            if m and int(m.group(1)) in by_port:
                target = by_port[int(m.group(1))]
            else:
                time.sleep(0.05)
        except redis.RedisError:
            target = pool[(pool.index(target) + 1) % len(pool)] if target in pool else pool[0]
            time.sleep(0.05)
    return None


def split(label, among=None):
    pool = among or nodes
    res = ""
    for _ in range(40):
        leader = on_leader(pool, "cluster", lambda n: n)
        if leader is None:
            res = "no leader"
            time.sleep(0.2)
            continue
        try:
            res = leader.client().execute_command("CLUSTER", "SPLIT", label)
        except redis.exceptions.TryAgainError as e:
            res = "TRYAGAIN %s" % e
        except redis.ResponseError as e:
            res = str(e)
        if res.startswith("OK "):
            return res
        time.sleep(0.25)
    return res


class Hasher:
    """HSETs to one node so pausing it leaves a writer-applied write with unknown outcome."""

    def __init__(self, node, space, prefix):
        self.node = node
        self.space = space
        self.prefix = prefix
        self.acked = {}
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        n = 0
        cl = None
        while not self.stopping.is_set():
            field = "%s-%d" % (self.prefix, n)
            n += 1
            try:
                if cl is None:
                    cl = self.node.client(self.space)
                cl.execute_command("HSET", "h-" + self.prefix, field, field)
                self.acked[field] = field
            except redis.ResponseError:
                time.sleep(0.002)
            except redis.RedisError:
                cl = None
                time.sleep(0.05)

    def start(self):
        self.thread.start()

    def stop(self):
        self.stopping.set()
        self.thread.join()


def trigger_rebuild_held(space, label):
    """Pause the leader of (space, label) under HSETs until rebuild_copy.at appears."""
    for attempt in range(6):
        l = group_leader(space, label)
        if l is None:
            wait_for(30, lambda: group_leader(space, label) is not None)
            continue
        ginfo = groups_of(l, space).get(label)
        if not ginfo:
            time.sleep(0.2)
            continue
        gnum = ginfo[0]
        clear_marks(l, "rebuild_copy")
        arm(l, "rebuild_copy", "hold", group=gnum)
        hs = [Hasher(l, space, "r%d-%d" % (attempt, j)) for j in range(4)]
        for h in hs:
            h.start()
        time.sleep(scale.scaled_seconds(0.8))
        l.pause()
        wait_for(30, lambda: group_leader(space, label, [n for n in nodes if n is not l]) is not None)
        time.sleep(0.3)
        l.resume()
        hit = wait_for(20, lambda: at_point(l, "rebuild_copy"))
        for h in hs:
            h.stop()
        if hit:
            return l, gnum, hs
        disarm(l, "rebuild_copy", "hold")
    return None, -1, []


try:
    print("setup: three-node cluster")
    for n in nodes:
        n.start()
    nodes[0].client().execute_command("CLUSTER", "INIT")
    for n in nodes[1:]:
        n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
    set_following("configuration", SPACE + ".raft", "on")
    check(wait_for(60, lambda: leader_of(nodes, SPACE) is not None and all(
        "members 3" in n.group_line(SPACE) and "learners 0" in n.group_line(SPACE) for n in nodes)),
        "orders has three voters and a leader")

    # ---- 1. TODO 1159: failed copy during rebuild keeps needs_rebuild ----
    print("TODO 1159: rebuild copy fails, node stays rebuilding and recovers")
    for i in range(30):
        set_following(SPACE, "init-%d" % i, "v%d" % i)

    rebuilding, gnum, _ = trigger_rebuild_held(SPACE, SPACE)
    check(rebuilding is not None, "leader entered rebuild and held at rebuild_copy")
    if rebuilding is not None:
        others = [n for n in nodes if n is not rebuilding]
        # Leadership may be mid-handoff right as `rebuilding` hits rebuild_copy.hold;
        # wait for one of the remaining two nodes to lead, and always disarm the hold
        # so Section 2 never runs with a node permanently frozen - TODO 1263.
        wait_for(30, lambda: group_leader(SPACE, SPACE, others) is not None)
        new_leader = group_leader(SPACE, SPACE, others)
        check(new_leader is not None, "another node leads orders while it rebuilds")
        try:
            if new_leader is not None:
                new_leader.stop()
                disarm(rebuilding, "rebuild_copy", "hold")
                check(wait_for(30, lambda: ("rebuild of group %d failed" % gnum) in open(rebuilding.dir + ".log").read()),
                      "rebuild logged the copy failure")
                digest_err = ""
                try:
                    rebuilding.client().execute_command("CLUSTER", "DIGEST", SPACE)
                except redis.ResponseError as e:
                    digest_err = str(e)
                check("being rebuilt" in digest_err or "isn't running" in digest_err or "TRYAGAIN" in digest_err,
                      "CLUSTER DIGEST refuses the node after failed rebuild (%s)" % digest_err)
                new_leader.start()
                check(wait_for(60, lambda: leader_of(nodes, SPACE) is not None and all(
                    "stopped" not in n.group_line(SPACE) and "members 3" in n.group_line(SPACE) for n in nodes)),
                    "rebuild retried and restarted the group once a leader returned")
                check(wait_for(60, lambda: len(set(n.digest(SPACE)[0] for n in nodes)) == 1),
                      "all three members converged to identical digests")
                missing = sum(1 for i in range(30) if get_following(SPACE, "init-%d" % i) != "v%d" % i)
                check(missing == 0, "all initial keys survived the failed rebuild (%d missing)" % missing)
        finally:
            disarm(rebuilding, "rebuild_copy", "hold")

    # ---- 2. TODO 1160: paused follower installs snapshot across a split ----
    print("TODO 1160: snapshot across a split updates [from, to) and joins new group")
    cur_leader = leader_of(nodes, SPACE)
    lagger = next(n for n in nodes if n is not cur_leader)
    live_two = [n for n in nodes if n is not lagger]
    # pause (not stop) so lagger keeps group 1 running with its pre-split [0, SIZE_MAX) range
    lagger.pause()
    check(wait_for(30, lambda: leader_of(live_two, "cluster") is not None
                   and leader_of(live_two, SPACE) is not None),
          "remaining two nodes lead cluster and orders")

    res = split(SPACE, live_two)
    check(res.startswith("OK %s/1 group " % SPACE), "CLUSTER SPLIT orders succeeded (%s)" % res)
    check(wait_for(60, lambda: all(SPACE in groups_of(n, SPACE) and (SPACE + "/1") in groups_of(n, SPACE)
                                   for n in live_two)),
          "both live nodes run orders and orders/1")
    check(wait_for(30, lambda: group_leader(SPACE, SPACE, live_two) is not None
                   and group_leader(SPACE, SPACE + "/1", live_two) is not None),
          "both groups have leaders on the live nodes")

    # record group 1's current applied index before writing past the hand-off
    g1_leader = group_leader(SPACE, SPACE, live_two)
    m_app = re.search(r"\bapplied (\d+)", groups_of(g1_leader, SPACE)[SPACE][3])
    handoff_above = int(m_app.group(1)) if m_app else 0

    written = {}
    for i in range(200):
        k, v = "post-%d" % i, "v%d" % i
        if set_following(SPACE, k, v, live_two):
            written[k] = v
    check(len(written) == 200, "200 post-split keys written across both groups (%d)" % len(written))

    def compacted_past_split():
        gl = group_leader(SPACE, SPACE, live_two)
        if not gl:
            return False
        g = groups_of(gl, SPACE).get(SPACE)
        if not g:
            return False
        m = re.search(r"\blog_start (\d+)", g[3])
        return m is not None and int(m.group(1)) > handoff_above + 5
    check(wait_for(60, compacted_past_split), "original group compacted past the hand-off entry")

    # resume lagger: its running group 1 must install the snapshot, shrink [from, to), and join orders/1
    lagger.resume()
    check(wait_for(60, lambda: "updated shard range from snapshot" in open(lagger.dir + ".log").read()),
          "lagger updated its shard range from the installed snapshot")
    check(wait_for(60, lambda: (SPACE + "/1") in groups_of(lagger, SPACE)
                   and "members 3" in groups_of(lagger, SPACE)[SPACE + "/1"][3]
                   and "learners 0" in groups_of(lagger, SPACE)[SPACE + "/1"][3]),
          "lagger joined orders/1 as a voter")
    check(wait_for(60, lambda: len(set(n.digest(SPACE)[0] for n in nodes)) == 1),
          "all three members converge on orders after snapshot-across-split")
    missing_post = sum(1 for k, v in written.items() if get_following(SPACE, k) != v)
    check(missing_post == 0, "all 200 post-split keys read back (%d missing)" % missing_post)

    # ---- 3. TODO 1164: CLUSTER DIGEST checks non-first group of a split space ----
    print("TODO 1164: CLUSTER DIGEST returns TRYAGAIN when second group is rebuilding")
    rebuilding2, gnum2, _ = trigger_rebuild_held(SPACE, SPACE + "/1")
    check(rebuilding2 is not None, "orders/1 leader entered rebuild and held at rebuild_copy")
    if rebuilding2 is not None:
        digest_err2 = ""
        try:
            rebuilding2.client().execute_command("CLUSTER", "DIGEST", SPACE)
        except redis.ResponseError as e:
            digest_err2 = str(e)
        check("being rebuilt" in digest_err2 or "isn't running" in digest_err2 or "TRYAGAIN" in digest_err2,
              "CLUSTER DIGEST refuses while non-first group rebuilds (%s)" % digest_err2)
        disarm(rebuilding2, "rebuild_copy", "hold")
        check(wait_for(60, lambda: len(set(n.digest(SPACE)[0] for n in nodes)) == 1),
              "orders converged again after second group rebuild")

    # ---- 4. TODO 1162 / 1163 / 1297: range-walk tx + split racing with REMOVE ----
    print("TODO 1162/1163/1297: range-walk tx and second split racing with CLUSTER REMOVE")
    tx_ok = False
    for _ in range(20):
        c = nodes[0].client(SPACE)
        try:
            c.execute_command("CLUSTER", "READS", "FOLLOWER")
            c.execute_command("BEGINTX")
            c.execute_command("KEYS", "post-1*")
            c.execute_command("SET", "txwalk-key", "ok")
            c.execute_command("COMMITTX")
            tx_ok = True
            break
        except redis.ResponseError:
            try:
                c.execute_command("ABORTTX")
            except Exception:
                pass
            time.sleep(0.1)
    check(tx_ok, "range-walk transaction committed on split space")

    # Join a 4th node, write keys across all shards, then split and immediately
    # REMOVE node 4 so process_handoffs sees node 4 missing from cluster - TODO 1297.
    n4 = clusternodes.Node(3, BASE, BINARY, ["raft_snapshot_entries=40"])
    nodes.append(n4)
    n4.start()
    n4.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
    check(wait_for(60, lambda: all(
        len(groups_of(n, SPACE)) == 2
        and all("members 4" in info[3] and "learners 0" in info[3] for info in groups_of(n, SPACE).values())
        for n in nodes
    )), "4th node joined both orders groups as a voter")
    sr_keys = ["sr-%03d" % i for i in range(64)]
    for k in sr_keys:
        set_following(SPACE, k, "v-" + k, nodes[:3])
    n4_id = str(n4.client().execute_command("REPLNODE")).split()[0]

    res2 = split(SPACE, nodes[:3])
    check(res2.startswith("OK %s/2 group " % SPACE), "second split of orders succeeded (%s)" % res2)
    removed = False
    for _ in range(40):
        cl_leader = leader_of(nodes[:3], "cluster")
        if cl_leader is None:
            time.sleep(0.1)
            continue
        try:
            cl_leader.client().execute_command("CLUSTER", "REMOVE", n4_id)
            removed = True
            break
        except redis.ResponseError:
            time.sleep(0.1)
    check(removed, "CLUSTER REMOVE of 4th node right after split succeeded")
    n4.stop()
    nodes.pop()

    check(wait_for(60, lambda: all((SPACE + "/2") in groups_of(n, SPACE)
                                   and "members 3" in groups_of(n, SPACE)[SPACE + "/2"][3]
                                   and "learners 0" in groups_of(n, SPACE)[SPACE + "/2"][3]
                                   for n in nodes)),
          "all three surviving voters started orders/2 and removed node 4")
    strays = sum(
        int(m.group(1))
        for n in nodes
        for l in n.info()
        for m in [re.search(r"\bstrays (\d+)", l)]
        if m
    )
    check(strays == 0, "zero strays across all groups and nodes (%d)" % strays)
    check(wait_for(60, lambda: len(set(n.digest(SPACE)[0] for n in nodes)) == 1),
          "all three members converge after second split")
    missing_sr = sum(1 for k in sr_keys if get_following(SPACE, k) != "v-" + k)
    check(missing_sr == 0, "all 64 keys across all shards intact after split+remove (%d missing)" % missing_sr)
finally:
    for n in nodes:
        for name in ("rebuild_copy", "rebuild_copied"):
            disarm(n, name, "hold")
        try:
            n.resume()
        except Exception:
            pass
    for n in nodes:
        n.stop()

print("FAILED" if failures else "all passed")
sys.exit(1 if failures else 0)
