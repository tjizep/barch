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
import os
import random
import signal
import sys

import barch_at as at


def up(host):
    return at.client(host).ping()


def train_space(space):
    cl = at.Cluster(space)
    for i in range(250):
        sample = " ".join(
            "soak record %d shard %d payload alpha beta gamma %d" % (i * 20 + j, j % 7, (i + j) % 97)
            for j in range(20)
        )
        cl.call("TRAIN", sample)
    cl.call("TRAIN")


def main():
    for h in at.VOTERS + [at.SPARE]:
        if not at.wait_until(lambda: up(h)):
            at.say("node %s didn't answer PING" % h)
            sys.exit(1)

    seed = int(os.environ.get("SOAK_SEED", "0") or "0")
    rng = random.Random(seed if seed else 1057)
    snap_entries = rng.choice([200, 400, 800])
    compress = rng.choice([False, True])
    defrag = rng.choice([True, False])
    kv_mode = rng.choice(["ordered", "unordered", "range"])
    at.say("setup profile: seed=%d raft_snapshot_entries=%d compression=%s active_defrag=%s kv_mode=%s"
           % (seed, snap_entries, "zstd" if compress else "none", "on" if defrag else "off", kv_mode))

    # Apply node-level settings across all four nodes before forming groups.
    for h in at.VOTERS + [at.SPARE]:
        c = at.client(h)
        c.execute_command("CONFIG", "SET", "raft_snapshot_entries", str(snap_entries))
        c.execute_command("CONFIG", "SET", "active_defrag", "on" if defrag else "off")
        if compress:
            c.execute_command("CONFIG", "SET", "compression", "zstd")
            c.execute_command("CONFIG", "SET", "min_compressed_size", "1")
        c.close()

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
    if kv_mode == "unordered":
        conf.call("SET", at.KV + ".ordered", "0")
    elif kv_mode == "range":
        conf.call("SET", at.KV + ".ordered", "1")
        conf.call("SET", at.KV + ".range_sharded", "1")
        conf.call("SET", at.KV + ".shards", "4")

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

    if compress:
        train_space(at.KV)
        train_space(at.STRUCTS)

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

    # install replicated queue handler and declaration on `queues` - TODO 1296
    q_cl = at.Cluster(at.QUEUES)
    status, reply = q_cl.call("SETF", "SOAK_TAKE", '''
        function call(message, sequence, attempts)
            barch.store.set("qd:" .. message, tostring(sequence))
            return "ok"
        end
    ''')
    if status != at.OK:
        at.say("SETF SOAK_TAKE: %s %s" % (status, reply))
        sys.exit(1)
    status, reply = conf.call("SETF", "queues/soakq", '''
        function transport()
            return {kind = "queue", name = "soakq", space = "%s", call = "SOAK_TAKE",
                    user = "default", max_attempts = 5, poll = "1s"}
        end
    ''' % at.QUEUES)
    if status != at.OK:
        at.say("SETF queues/soakq: %s %s" % (status, reply))
        sys.exit(1)

    at.setup_complete({"voters": at.VOTERS, "spaces": list(at.SPACES),
                       "snapshot_entries": snap_entries, "compression": compress,
                       "active_defrag": defrag, "kv_mode": kv_mode})
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    while True:
        signal.pause()


if __name__ == "__main__":
    main()
