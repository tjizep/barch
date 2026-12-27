#!/usr/bin/env python3
"""
Raft cluster transaction audit regression tests - TODO 1200, 1208.

Checks on a three-node Raft cluster with BARCH_TEST_TX_HOLD_FILE holding a transaction
in PENDING state (prepared, before commit):
  - plain Raft writes colliding with a pending transaction's write intent, read intent,
    or range intent are refused with TRYAGAIN rather than slipping between prepare and commit;
  - plain Raft writes to an unrelated key succeed while the transaction is pending;
  - INFO transactions and PING are not blocked by tx_gate on a Raft space (TODO 1208);
  - once the hold file is removed, the transaction commits cleanly with matching digests.
"""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402
import clusternodes  # noqa: E402
from clusternodes import wait_for, leader_of  # noqa: E402

scale.workdir()
BASE = scale.port(default=19860)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

SPACE = "txaudit_raft"
HOLD_FILE = os.path.join(os.getcwd(), "tx_hold.flag")
failures = 0


def check(ok, what):
    global failures
    print("  %-68s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def answer(c, *cmd):
    try:
        return c.execute_command(*cmd)
    except redis.exceptions.TryAgainError as e:
        return "TRYAGAIN " + str(e)
    except redis.ResponseError as e:
        return "ERR " + str(e)


def settled(members):
    l = leader_of(members, SPACE)
    if l is None:
        return False
    top = l.field(SPACE, "applied")
    return wait_for(30, lambda: all(n.field(SPACE, "applied") >= top for n in members))


def digests_match(members):
    ds = [n.digest(SPACE)[0] for n in members]
    return len(set(ds)) == 1 and bool(ds[0])


if os.path.exists(HOLD_FILE):
    os.remove(HOLD_FILE)

nodes = [clusternodes.Node(i, BASE, BINARY, env={"BARCH_TEST_TX_HOLD_FILE": HOLD_FILE}) for i in range(3)]
try:
    print("three nodes and a replicated space")
    for n in nodes:
        n.start()
    nodes[0].client().execute_command("CLUSTER", "INIT")
    for n in nodes[1:]:
        n.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(nodes[0].port))
    nodes[0].client("configuration").execute_command("SET", SPACE + ".raft", "on")
    check(wait_for(90, lambda: leader_of(nodes, SPACE) is not None and all(
        "members 3" in n.group_line(SPACE) and "learners 0" in n.group_line(SPACE) for n in nodes)),
        "replicated space has three voters and a leader")

    lead = leader_of(nodes, SPACE)
    lc = lead.client(SPACE)
    lc.execute_command("SET", "k_write", "10")
    lc.execute_command("SET", "k_read", "r0")
    lc.execute_command("SET", "ra", "1")
    lc.execute_command("SET", "other_k", "before")
    check(settled(nodes), "initial keys applied on all members")

    print("plain Raft writes vs pending transaction intents (TODO 1200, 1208)")
    with open(HOLD_FILE, "w") as f:
        f.write("hold\n")

    txc = lead.client(SPACE)
    check(answer(txc, "BEGINTX") == "OK", "BEGINTX opens")
    check(txc.get("k_read") == "r0", "tx reads k_read (read intent)")
    check(txc.execute_command("RANGE", "ra", "rz") == ["ra"], "tx walks [ra, rz) (range intent)")
    check(answer(txc, "SET", "k_write", "20") in (True, "OK"), "tx writes k_write (write intent)")

    commit_out = {}
    def do_commit():
        commit_out["r"] = answer(txc, "COMMITTX")
    th = threading.Thread(target=do_commit)
    th.start()

    # Wait until the transaction is prepared and held at the hold file (INFO transactions
    # must stay responsive on the Raft space - TODO 1208).
    def is_held():
        raw = str(lc.execute_command("INFO", "transactions"))
        return "test hold file" in raw
    check(wait_for(15, is_held), "tx prepared and visible via INFO transactions on Raft space")
    check(lc.ping() is True, "PING succeeds while tx is held committing")

    # Plain writes colliding with write intent, read intent, and range intent must be refused.
    r_w = answer(lc, "SET", "k_write", "99")
    check("TRYAGAIN" in str(r_w), "plain SET on write-intent key refused (%s)" % r_w)

    r_inc = answer(lc, "INCR", "k_write")
    check("TRYAGAIN" in str(r_inc), "plain INCR on write-intent key refused (%s)" % r_inc)

    r_r = answer(lc, "SET", "k_read", "mutated")
    check("TRYAGAIN" in str(r_r), "plain SET on read-intent key refused (%s)" % r_r)

    r_rng = answer(lc, "SET", "rb", "phantom")
    check("TRYAGAIN" in str(r_rng), "plain SET into range-intent key refused (%s)" % r_rng)

    # Unrelated key must still write cleanly.
    check(answer(lc, "SET", "other_k", "during") in (True, "OK"),
          "plain SET on unrelated key succeeds while tx is pending")

    # Release the hold file so COMMITTX finishes.
    os.remove(HOLD_FILE)
    th.join(timeout=15)
    check(commit_out.get("r") == "OK", "COMMITTX finishes cleanly (%r)" % (commit_out.get("r"),))
    check(settled(nodes), "commit applied on all members")

    check(lc.get("k_write") == "20", "k_write holds tx value 20 (%r)" % (lc.get("k_write"),))
    check(lc.get("k_read") == "r0", "k_read remained r0 (%r)" % (lc.get("k_read"),))
    check(lc.get("rb") is None, "phantom rb was never written (%r)" % (lc.get("rb"),))
    check(lc.get("other_k") == "during", "unrelated key kept plain write (%r)" % (lc.get("other_k"),))
    check(digests_match(nodes), "all three members have matching digests")

    # After commit drops intents, plain writes on those keys succeed again.
    check(answer(lc, "SET", "k_write", "30") in (True, "OK"), "plain SET on k_write succeeds after commit")
    check(answer(lc, "SET", "rb", "after") in (True, "OK"), "plain SET on rb succeeds after commit")
finally:
    if os.path.exists(HOLD_FILE):
        os.remove(HOLD_FILE)
    for n in nodes:
        n.stop()

if failures:
    print("\n%d failure(s)" % failures)
    sys.exit(1)
print("\nall passed")
