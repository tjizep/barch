#!/usr/bin/env python3
"""
Injects faults into the local cluster while the drivers run - TODO 1062.

It runs on the host, beside the containers, and uses the docker CLI. One fault
at a time: it picks a fault and a node, holds the fault, heals it, waits, and
picks again. SIGTERM or SIGINT stops it, and so does --count N: it stops once
the Nth fault is healed (TODO 1071). On the way out it heals every node.

  kill       docker kill -s KILL, then docker start. The node keeps /data.
  pause      docker pause, then unpause.
  isolate    iptables drops the node's traffic to and from the other nodes.
             The workload still reaches it.
  delay      tc netem: 300 ms, +-150 ms, on all of the node's traffic.
  loss       tc netem: 20% of the node's packets are dropped.
  reorder    tc netem: 100 ms +-50 ms with 25% packet reordering - TODO 1296.
  kill-leader kills the current Raft leader of a space rather than a random node - TODO 1296.
  split      iptables splits the nodes into two halves (2 vs 2 on four nodes)
             and drops traffic between the halves - TODO 1077.
  asymmetric iptables drops traffic only between two chosen nodes; all other
             pairs still talk (non-transitive partition) - TODO 1077.
  overlap    runs two single-node faults on two different nodes at the same
             time - TODO 1077.

iptables and tc run in the barch-at-nemesis image, inside the node's network
namespace. The nodes need no extra capabilities.

The seed fixes the sequence: each fault, node, hold and gap. The same seed
gives the same sequence. Thread scheduling inside barchd still differs, so a
seed replays the faults, not the run.

Every step goes to stdout and to --log, with its offset from the start.
"""
import argparse
import random
import signal
import subprocess
import sys
import threading
import time

SINGLE_FAULTS = ["kill", "pause", "isolate", "delay", "loss", "reorder"]
FAULTS = SINGLE_FAULTS + ["kill-leader", "split", "asymmetric", "overlap"]
stop = threading.Event()
start = time.monotonic()
log_file = None


def say(*words):
    line = "nemesis %7.1fs %s" % (time.monotonic() - start, " ".join(str(w) for w in words))
    print(line, flush=True)
    if log_file:
        log_file.write(line + "\n")
        log_file.flush()


def docker(*args, check=True):
    r = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        say("docker", " ".join(args), "failed:", r.stderr.strip())
    return r


def in_netns(node, script, image):
    return docker("run", "--rm", "--net", "container:" + node, "--cap-add", "NET_ADMIN",
                  image, "sh", "-c", script)


def ip_of(node, net):
    r = docker("inspect", "-f", "{{(index .NetworkSettings.Networks \"%s\").IPAddress}}" % net, node)
    return r.stdout.strip()


# the interface the default route leaves by
DEV = "$(ip route show default | awk '{print $5; exit}')"


def drop_between(node, peers, args):
    rules = []
    for other in peers:
        if other == node:
            continue
        ip = ip_of(other, args.net)
        if ip:
            rules.append("iptables -A INPUT -s %s -j DROP && iptables -A OUTPUT -d %s -j DROP" % (ip, ip))
    if rules:
        in_netns(node, " && ".join(rules), args.image)


def flush_iptables(targets, args):
    for node in targets:
        in_netns(node, "iptables -F INPUT && iptables -F OUTPUT", args.image)


def pick_leader(nodes, rng):
    """Find a current Raft leader via the workload container; None on fallback."""
    r = docker(
        "exec", "workload", "python3", "-c",
        "import barch_at as at\n"
        "leaders = []\n"
        "for h in at.VOTERS + [at.SPARE]:\n"
        "    try:\n"
        "        for l in at.group_lines(h):\n"
        "            if '(this node)' in l:\n"
        "                leaders.append(h)\n"
        "    except Exception:\n"
        "        pass\n"
        "print(' '.join(leaders))\n",
        check=False,
    )
    if r.returncode != 0:
        return None
    found = [h for h in r.stdout.strip().split() if h in nodes]
    return rng.choice(found) if found else None


def apply(fault, node, nodes, args):
    if fault == "kill":
        docker("kill", "-s", "KILL", node)
    elif fault == "pause":
        docker("pause", node)
    elif fault == "isolate":
        drop_between(node, nodes, args)
    elif fault == "delay":
        in_netns(node, "tc qdisc add dev %s root netem delay 300ms 150ms" % DEV, args.image)
    elif fault == "loss":
        in_netns(node, "tc qdisc add dev %s root netem loss 20%%" % DEV, args.image)
    elif fault == "reorder":
        in_netns(node, "tc qdisc add dev %s root netem delay 100ms 50ms reorder 25%% 50%%" % DEV, args.image)


def heal(fault, node, args):
    if fault == "kill":
        docker("start", node)
    elif fault == "pause":
        docker("unpause", node)
    elif fault == "isolate":
        flush_iptables([node], args)
    elif fault in ("delay", "loss", "reorder"):
        in_netns(node, "tc qdisc del dev %s root" % DEV, args.image)


def heal_all(nodes, args):
    """Puts every node back, whatever state it was left in."""
    for node in nodes:
        state = docker("inspect", "-f", "{{.State.Status}}", node, check=False).stdout.strip()
        if state == "paused":
            docker("unpause", node)
        elif state in ("exited", "created", "dead"):
            docker("start", node)
        in_netns(node, "iptables -F INPUT; iptables -F OUTPUT; tc qdisc del dev %s root 2>/dev/null; true" % DEV,
                 args.image)
    say("healed", ",".join(nodes))


def main():
    global log_file
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, required=True)
    ap.add_argument("--nodes", default="n1,n2,n3,n4")
    ap.add_argument("--net", default="barch-at-net")
    ap.add_argument("--image", default="barch-at-nemesis:latest")
    ap.add_argument("--faults", default=",".join(FAULTS), help="which faults to pick from")
    ap.add_argument("--hold", default="1,8", help="seconds a fault holds: min,max")
    ap.add_argument("--gap", default="0,4", help="seconds between faults: min,max")
    ap.add_argument("--count", type=int, default=0,
                    help="stop after this many faults; 0 runs until SIGTERM - TODO 1071")
    ap.add_argument("--log")
    args = ap.parse_args()

    nodes = args.nodes.split(",")
    faults = args.faults.split(",")
    for f in faults:
        if f not in FAULTS:
            sys.exit("nemesis: no fault named %s" % f)
    hold = [float(x) for x in args.hold.split(",")]
    gap = [float(x) for x in args.gap.split(",")]
    if args.log:
        log_file = open(args.log, "a")
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    rng = random.Random(args.seed)
    say("seed", args.seed, "faults", ",".join(faults), "nodes", ",".join(nodes))
    n = 0
    try:
        while not stop.is_set():
            fault = rng.choice(faults)
            h = rng.uniform(*hold)
            g = rng.uniform(*gap)
            n += 1
            if fault == "split" and len(nodes) >= 2:
                shuffled = list(nodes)
                rng.shuffle(shuffled)
                mid = len(shuffled) // 2
                side_a, side_b = shuffled[:mid], shuffled[mid:]
                label = "%s|%s" % (",".join(side_a), ",".join(side_b))
                say("#%d" % n, fault, label, "for %.1fs" % h)
                for a in side_a:
                    drop_between(a, side_b, args)
                for b in side_b:
                    drop_between(b, side_a, args)
                stop.wait(h)
                flush_iptables(side_a + side_b, args)
                say("#%d" % n, "healed", fault, label)
            elif fault == "asymmetric" and len(nodes) >= 2:
                a, b = rng.sample(nodes, 2)
                label = "%s<->%s" % (a, b)
                say("#%d" % n, fault, label, "for %.1fs" % h)
                drop_between(a, [b], args)
                drop_between(b, [a], args)
                stop.wait(h)
                flush_iptables([a, b], args)
                say("#%d" % n, "healed", fault, label)
            elif fault == "kill-leader":
                node = pick_leader(nodes, rng) or rng.choice(nodes)
                say("#%d" % n, fault, node, "for %.1fs" % h)
                apply("kill", node, nodes, args)
                stop.wait(h)
                heal("kill", node, args)
                say("#%d" % n, "healed", fault, node)
            elif fault == "overlap" and len(nodes) >= 2:
                a, b = rng.sample(nodes, 2)
                f1, f2 = rng.choice(SINGLE_FAULTS), rng.choice(SINGLE_FAULTS)
                label = "%s:%s+%s:%s" % (f1, a, f2, b)
                say("#%d" % n, fault, label, "for %.1fs" % h)
                apply(f1, a, nodes, args)
                stop.wait(h * 0.3)
                apply(f2, b, nodes, args)
                stop.wait(h * 0.7)
                heal(f2, b, args)
                heal(f1, a, args)
                say("#%d" % n, "healed", fault, label)
            else:
                if fault not in SINGLE_FAULTS:
                    fault = rng.choice(SINGLE_FAULTS)
                node = rng.choice(nodes)
                say("#%d" % n, fault, node, "for %.1fs" % h)
                apply(fault, node, nodes, args)
                stop.wait(h)
                heal(fault, node, args)
                say("#%d" % n, "healed", fault, node)
            if n == args.count:
                break
            stop.wait(g)
    finally:
        heal_all(nodes, args)
        say("stopped after", n, "faults")


if __name__ == "__main__":
    main()
