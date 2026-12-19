#!/usr/bin/env python3
"""
A member's digest while it rebuilds its copy of a space - TODO 1064.

A leader paused with an HSET in flight comes back not knowing whether it committed,
and rebuilds its copy from the new leader. Until that's done its copy holds a write
the others don't. Through the copy it holds part of one. After it, the whole log is
applied again over the copy, so counters go back to old values on the way.
CLUSTER DIGEST used to answer through all of that, with the applied index the node
had before. That index matched the others', and the checksum didn't. The soak's
convergence check failed that way, and a moment later the copies agreed.

What has to hold:
  - the paused leader rebuilds its copy, three times over;
  - with no writes after the pause, every digest the node gives that names an
    applied index another member also named has the others' checksum;
  - and every member ends with the same copy.

Ports are BARCH_TEST_PORT and the 19 after it.
"""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402
import clusternodes  # noqa: E402
from clusternodes import wait_for, leader_of, on_leader  # noqa: E402

scale.workdir()
BASE = scale.port(default=26760)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SPACE = "tally"
COUNTERS = 20
failures = 0


def check(ok, what):
    global failures
    print("  %-62s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


nodes = [clusternodes.Node(i, BASE, BINARY) for i in range(3)]


def rebuilds(n):
    try:
        return open(n.dir + ".log").read().count("rebuilding group")
    except OSError:
        return 0


class Writer:
    """INCRs and HSETs to one node until told to stop. An HSET applies before it
    commits, so one in flight when the node is paused leaves it a rebuild to do"""

    def __init__(self, node, prefix):
        self.node = node
        self.prefix = prefix
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        n = 0
        cl = None
        while not self.stopping.is_set():
            n += 1
            try:
                if cl is None:
                    cl = self.node.client(SPACE)
                cl.execute_command("INCR", "c%d" % (n % COUNTERS))
                cl.execute_command("HSET", "h-" + self.prefix, "f%d" % n, n)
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


class Prober:
    """CLUSTER DIGEST on each node, as fast as it answers, a thread each. Keeps
    every answer as (node, applied, checksum). A refusal isn't an answer"""

    def __init__(self):
        self.seen = []
        self.stopping = threading.Event()
        self.threads = [threading.Thread(target=self.run, args=(n,), daemon=True) for n in nodes]

    def run(self, n):
        cl = None
        while not self.stopping.is_set():
            try:
                if cl is None:
                    cl = n.client()
                d = cl.execute_command("CLUSTER", "DIGEST", SPACE)
                self.seen.append((n.i, d[1], d[0]))
            except redis.ResponseError:
                pass
            except redis.RedisError:
                cl = None

    def start(self):
        for t in self.threads:
            t.start()

    def stop(self):
        self.stopping.set()
        for t in self.threads:
            t.join()


try:
    print("a replicated space on three nodes")
    for n in nodes:
        n.start()
    nodes[0].client().execute_command("CLUSTER", "INIT")
    for n in nodes[1:]:
        n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
    nodes[0].client("configuration").execute_command("SET", SPACE + ".raft", "on")
    check(wait_for(60, lambda: leader_of(nodes, SPACE) is not None and all(
        "members 3" in n.group_line(SPACE) and "learners 0" in n.group_line(SPACE) for n in nodes)),
        "three voters and a leader")

    print("the leader is paused under INCRs and HSETs, and the writes stop")
    def counter():
        return on_leader(nodes, SPACE, lambda n: int(n.client(SPACE).execute_command("GET", "c0") or 0)) or 0

    def wrong_in(seen):
        """the rebuilt node's answers that name an applied index another member
        named, with another checksum"""
        theirs = {}
        for node, i, a, c in seen:
            if i != node:
                theirs.setdefault(a, set()).add(c)
        return [(a, c, theirs[a]) for node, i, a, c in seen
                if i == node and a in theirs and c not in theirs[a]]

    # a rebuild's window is short, and a probe lands in it or doesn't: three
    # rebuilds are looked at, unless one shows a wrong digest before that
    rebuilt = 0
    seen = []
    for attempt in range(12):
        l = leader_of(nodes, SPACE)
        if l is None:
            wait_for(30, lambda: leader_of(nodes, SPACE) is not None)
            continue
        before = rebuilds(l)
        start = counter()
        ws = [Writer(l, "a%d-%d" % (attempt, j)) for j in range(4)]
        for w in ws:
            w.start()
        # the counters take many values in the log before the pause
        wait_for(30, lambda: counter() > start + 200)
        l.pause()
        for w in ws:
            w.stopping.set()
        wait_for(30, lambda: leader_of([n for n in nodes if n is not l], SPACE) is not None)
        # nothing is written from here on: every member's copy is the same, and what
        # differs on the paused node is what it's still to put right
        p = Prober()
        p.start()
        l.resume()
        for w in ws:
            w.stop()
        if wait_for(30, lambda: rebuilds(l) > before):
            rebuilt += 1
        same = wait_for(60, lambda: len(set(tuple(n.digest(SPACE)) for n in nodes)) == 1)
        p.stop()
        if not same:
            check(False, "every member holds the same copy at one applied index")
        seen.extend((l.i, i, a, c) for i, a, c in p.seen)
        if rebuilt >= 3 or wrong_in(seen):
            break
    check(rebuilt > 0, "the paused leader rebuilt its copy (%d times)" % rebuilt)
    check(wait_for(60, lambda: len(set(tuple(n.digest(SPACE)) for n in nodes)) == 1),
          "every member holds the same copy at one applied index")

    print("what the rebuilt node's digests said")
    wrong = wrong_in(seen)
    asked = sum(1 for node, i, a, c in seen if i == node)
    check(not wrong, "no digest names the others' applied index with another checksum "
                     "(%d of %d)" % (len(wrong), asked))
    if wrong:
        for a, c, t in wrong[:5]:
            print("    %s: %s, the others %s" % (a, c, sorted(t)))
finally:
    for n in nodes:
        try:
            n.resume()
        except Exception:
            pass
    for n in nodes:
        n.stop()

print("FAILED" if failures else "all passed")
sys.exit(1 if failures else 0)
