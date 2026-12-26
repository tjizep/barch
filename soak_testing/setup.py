"""
The workload container's entrypoint - TODO 1057.

Forms the cluster before any fault: n1 starts it, n2 and n3 join, and the kv,
reads, locks and lists spaces each get a Raft group of three voters. Then it tells
Antithesis setup is complete and waits. The test template drivers run beside it
in this container.

n4 stays out. The membership driver adds and removes it.

A restarted workload container finds the cluster already formed and only
reports setup complete again.
"""
import signal
import sys

import barch_at as at


def up(host):
    return at.client(host).ping()


def main():
    for h in at.VOTERS + [at.SPARE]:
        if not at.wait_until(lambda: up(h)):
            at.say("node %s didn't answer PING" % h)
            sys.exit(1)

    first = at.VOTERS[0]
    if not at.group_line(first, "cluster"):
        at.say("starting the cluster on", first)
        at.client(first).execute_command("CLUSTER", "INIT")
        for h in at.VOTERS[1:]:
            at.say("joining", h)
            at.client(h).execute_command("CLUSTER", "JOIN", first, str(at.PORT))

    def voters(space):
        lines = [at.group_line(h, space) for h in at.VOTERS]
        return all(("members %d" % len(at.VOTERS)) in l and "learners 0" in l for l in lines)

    if not at.wait_until(lambda: voters("cluster")):
        at.say("the cluster group didn't reach %d voters" % len(at.VOTERS))
        sys.exit(1)

    conf = at.Cluster("configuration")
    for space in at.SPACES:
        status, reply = conf.call("SET", space + ".raft", "on")
        if status != at.OK:
            at.say("SET %s.raft on: %s %s" % (space, status, reply))
            sys.exit(1)

    def led(space):
        return any("(this node)" in at.group_line(h, space) for h in at.VOTERS)

    for space in at.SPACES:
        if not at.wait_until(lambda: voters(space) and led(space)):
            at.say("space %s didn't get a group of %d voters with a leader" % (space, len(at.VOTERS)))
            sys.exit(1)

    # seed accounts for the cross-group transaction and split drivers - TODO 1169
    tx = at.Cluster(at.TX)
    for i in range(at.TX_ACCOUNTS):
        key = "acct:%02d" % i
        status, cur = tx.call("GET", key, write=False)
        if status == at.OK and cur is None:
            status, reply = tx.call("SET", key, str(at.TX_INITIAL))
            if status != at.OK:
                at.say("SET %s: %s %s" % (key, status, reply))
                sys.exit(1)

    at.setup_complete({"voters": at.VOTERS, "spaces": list(at.SPACES)})
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    while True:
        signal.pause()


if __name__ == "__main__":
    main()
