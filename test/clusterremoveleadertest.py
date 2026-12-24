#!/usr/bin/env python3
"""
A node that leads a space's group can be removed from the cluster - TODO 1158.

A group's leader takes out the members that have left the cluster. It skipped
itself, so a removed node that led a group kept leading it. The other members
had dropped its address by then, and answered "no leader is known yet" for good.
The soak found it.

Three nodes and three spaces. Group 3 prefers node 3, so node 3 leads `space3`. Then
node 3 is removed. What has to hold:
  - nodes 1 and 2 are the only members of `space3`, and one of them leads it;
  - every acknowledged write is there, and new ones are taken.

It's done twice. The second time node 3 is paused while it's removed, so it can't
hear of it, and the group's log can't tell it either. By then another node may lead
already. Either way node 3 must not end up leading.

Ports are BARCH_TEST_PORT and the 19 after it.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402
import clusternodes  # noqa: E402
from clusternodes import on_leader, wait_for  # noqa: E402

scale.workdir()
BASE = scale.port(default=24100)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

# not "c": clusternodes finds a group by the start of its name, and "cluster" has one
SPACES = ["space1", "space2", "space3"]
LED = SPACES[2]
WRITES = 200
failures = 0


def check(ok, what):
    global failures
    print("  %-70s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def members(n, space, count):
    line = n.group_line(space)
    return ("members %d " % count) in line and "learners 0" in line


def run(paused):
    print("node 3 is removed while it leads%s" % (", and can't hear of it" if paused else ""))
    nodes = [clusternodes.Node(i, BASE, BINARY) for i in range(3)]
    stay, gone = nodes[:2], nodes[2]
    try:
        for n in nodes:
            n.start()
        nodes[0].client().execute_command("CLUSTER", "INIT")
        for n in nodes[1:]:
            n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
        check(wait_for(60, lambda: all(members(n, "cluster", 3) for n in nodes)),
              "the cluster group has all three")
        conf = nodes[0].client("configuration")
        for s in SPACES:
            conf.execute_command("SET", s + ".raft", "on")
            check(wait_for(90, lambda: all(members(n, s, 3) for n in nodes)), "%s is on all three" % s)
        leads = wait_for(90, lambda: gone.leads(LED))
        check(leads, "node 3 leads space3")
        if not leads:
            return

        acked = {}
        for i in range(WRITES):
            k = "k%d" % i
            if not on_leader(nodes, LED, lambda n: n.client(LED).set(k, k)):
                break
            acked[k] = k
        node_id = gone.client().execute_command("CLUSTER", "INFO")[0].split()[1]
        if paused:
            gone.pause()
        try:
            nodes[0].client().execute_command("CLUSTER", "REMOVE", node_id)
            check(True, "REMOVE is taken")
        except redis.RedisError as e:
            check(False, "REMOVE is taken (%s)" % e)
        if paused:
            gone.resume()

        check(wait_for(60, lambda: all(members(n, LED, 2) for n in stay)),
              "nodes 1 and 2 are the only members of space3")
        check(wait_for(60, lambda: any(n.leads(LED) for n in stay)), "one of them leads space3")
        read = on_leader(stay, LED, lambda n: n.client(LED).mget(list(acked)))
        check(len(acked) == WRITES and read == list(acked.values()), "every acknowledged write is there")
        check(on_leader(stay, LED, lambda n: n.client(LED).set("after", "1")) is True, "space3 takes a write")
    finally:
        for n in nodes:
            n.stop()


run(paused=False)
run(paused=True)

print("FAILED" if failures else "all passed")
sys.exit(1 if failures else 0)
