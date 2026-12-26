#!/usr/bin/env python3
"""
Cluster logical_copy() on a split range-sharded Raft space - TODO 1185, 1189.

Splits a 4-shard range-sharded Raft space across two Raft groups ([0,2) and [2,4)),
writes 60 keys, joins a fresh third node that copies each group via logical_copy(),
and checks that all three nodes converge to the same digest with no repartition
errors in node 2's log.
"""
import os
import re
import sys
import time

import redis

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import clusternodes  # noqa: E402
import scale  # noqa: E402

scale.workdir()
BASE = scale.port(default=14166)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0


def check(ok, what):
    global failures
    print("  %-72s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def main():
    print("TODO 1185: cluster logical_copy on a split range-sharded Raft space")
    nodes = [clusternodes.Node(i, BASE, BINARY) for i in range(3)]
    by_port = {n.port: n for n in nodes}

    def set_following(space, key, value, among):
        target = among[0]
        for _ in range(60):
            try:
                target.client(space).execute_command("SET", key, value)
                return True
            except redis.ResponseError as e:
                m = re.match(r"NOTLEADER 127\.0\.0\.1:(\d+)", str(e))
                if m and int(m.group(1)) in by_port:
                    target = by_port[int(m.group(1))]
                else:
                    time.sleep(0.1)
            except redis.RedisError:
                target = among[(among.index(target) + 1) % len(among)] if target in among else among[0]
                time.sleep(0.1)
        return False

    try:
        nodes[0].start()
        nodes[1].start()
        nodes[0].client().execute_command("CLUSTER", "INIT")
        nodes[1].client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
        check(clusternodes.wait_for(
            30, lambda: clusternodes.leader_of(nodes[:2], "cluster") is not None
                        and all("members 2" in n.group_line("cluster")
                                and "learners 0" in n.group_line("cluster")
                                for n in nodes[:2])),
            "2-node cluster ready")

        for k, v in (("rs_raft.ordered", "1"), ("rs_raft.range_sharded", "1"),
                     ("rs_raft.shards", "4"), ("rs_raft.raft", "on")):
            set_following("configuration", k, v, nodes[:2])

        check(clusternodes.wait_for(
            30, lambda: clusternodes.leader_of(nodes[:2], "rs_raft") is not None
                        and all("members 2" in n.group_line("rs_raft")
                                and "learners 0" in n.group_line("rs_raft")
                                for n in nodes[:2])),
            "rs_raft group ready on 2 nodes")

        # split rs_raft into [0,2) and [2,4) so a new member copies via logical_copy()
        split_ok = False
        for _ in range(40):
            leader = clusternodes.on_leader(nodes[:2], "cluster", lambda n: n)
            if leader is None:
                time.sleep(0.2)
                continue
            try:
                res = leader.client().execute_command("CLUSTER", "SPLIT", "rs_raft")
                if isinstance(res, bytes):
                    res = res.decode()
                if str(res).startswith("OK"):
                    split_ok = True
                    break
            except redis.ResponseError:
                pass
            time.sleep(0.25)
        check(split_ok, "CLUSTER SPLIT rs_raft succeeded")

        ok_writes = 0
        for i in range(60):
            if set_following("rs_raft", "rk%04d" % i, "rv%04d" % i, nodes[:2]):
                ok_writes += 1
        check(ok_writes == 60, "wrote 60 keys to split range-sharded Raft space (%d)" % ok_writes)

        # join node 2: copies rs_raft/0 ([0,2)) and rs_raft/1 ([2,4)) via logical_copy()
        nodes[2].start()
        nodes[2].client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))

        converged = clusternodes.wait_for(
            45, lambda: len(set(n.digest("rs_raft")[0] for n in nodes)) == 1
                        and nodes[2].digest("rs_raft")[0] not in ("", None))
        check(converged, "node 2 converged on split range-sharded Raft space after logical_copy")

        log2 = open(nodes[2].dir + ".log").read() if os.path.exists(nodes[2].dir + ".log") else ""
        check("could not repartition" not in log2, "node 2 log clean of repartition errors")
    finally:
        for n in nodes:
            n.stop()

    print("FAILED" if failures else "all passed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
