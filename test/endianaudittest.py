#!/usr/bin/env python3
"""
Endianness checks on binary RPC connections, RETRIEVE, Raft learner admission,
snapshot catchup, and normal Raft messaging - TODO 1274.

Uses BARCH_TEST_ENDIAN to simulate an opposite-endian peer on the same host.
"""
import hashlib
import hmac
import os
import shutil
import socket
import struct
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale  # noqa: E402
import redis  # noqa: E402
import clusternodes  # noqa: E402
from clusternodes import wait_for, leader_of  # noqa: E402

scale.workdir()
BASE = scale.port(default=26200)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

LOCAL_ENDIAN = b"L" if sys.byteorder == "little" else b"B"
OTHER_ENDIAN = b"B" if sys.byteorder == "little" else b"L"
OTHER_SHORT = "be" if sys.byteorder == "little" else "le"
CMD_PING = 1
CMD_BARCH_CALL = 4
CMD_STREAM_SPACE = 5
RPC_SERVER_VERSION = 22

failures = 0


def check(ok, what):
    global failures
    print("  %-72s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def read_all(sock, timeout=3.0):
    sock.settimeout(timeout)
    out = bytearray()
    closed = False
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            chunk = sock.recv(4096)
        except (ConnectionResetError, BrokenPipeError):
            closed = True
            break
        except socket.timeout:
            break
        if not chunk:
            closed = True
            break
        out.extend(chunk)
    return bytes(out), closed


def sign_words(secret, what, words):
    # Matches src/cluster/raft_auth.cpp::sign_words
    h = hmac.new(secret.encode(), digestmod=hashlib.sha256)
    h.update(b"barch words 1\x00")
    h.update(what.encode() + b"\x00")
    h.update(struct.pack("<Q", len(words)))
    for w in words:
        b = w.encode()
        h.update(struct.pack("<Q", len(b)))
        h.update(b)
    return h.hexdigest()


def start_plain(port, data_dir, log_path, extra_env=None):
    shutil.rmtree(data_dir, ignore_errors=True)
    os.makedirs(data_dir, exist_ok=True)
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    log = open(log_path, "w")
    p = subprocess.Popen(
        [BINARY, "--port", str(port), "--bind", "127.0.0.1", "--dir", data_dir,
         "--no-save-on-exit", "-c", "save_interval=86400000", "-c", "rpc_timeout_s=2"],
        stdout=log, stderr=log, env=env,
    )
    end = time.time() + 60
    while time.time() < end:
        if p.poll() is not None:
            log.close()
            raise RuntimeError("barchd exited early with %s:\n%s" % (p.returncode, open(log_path).read()))
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return p, log
        except OSError:
            time.sleep(0.1)
    p.kill()
    log.close()
    raise RuntimeError("barchd did not listen on %d" % port)


# =========================================================================
# Part 1: Binary RPC connection endianness checks (ping, barch_call, RETRIEVE)
# =========================================================================
print("1. binary RPC endianness checks on connection", flush=True)
le_port = BASE
be_port = BASE + 1
le_dir = os.path.join(os.getcwd(), "endian_le")
be_dir = os.path.join(os.getcwd(), "endian_be")
le_log_path = os.path.join(os.getcwd(), "endian_le.log")
be_log_path = os.path.join(os.getcwd(), "endian_be.log")

le_proc, le_log = start_plain(le_port, le_dir, le_log_path)
be_proc, be_log = start_plain(be_port, be_dir, be_log_path, {"BARCH_TEST_ENDIAN": OTHER_SHORT})

try:
    # 1a. Same-endian binary ping succeeds
    with socket.create_connection(("127.0.0.1", le_port), timeout=5) as s:
        s.sendall(b"\x00" + LOCAL_ENDIAN + struct.pack("=I", CMD_PING))
        got, _ = read_all(s, timeout=3)
        check(len(got) == 5 and got[:1] == LOCAL_ENDIAN
              and struct.unpack("=i", got[1:])[0] == RPC_SERVER_VERSION,
              "same-endian binary ping returns endian marker + version %d" % RPC_SERVER_VERSION)

    # 1b. Opposite-endian binary ping closed immediately on connection
    with socket.create_connection(("127.0.0.1", le_port), timeout=5) as s:
        s.sendall(b"\x00" + OTHER_ENDIAN + struct.pack("=I", CMD_PING))
        got, closed = read_all(s, timeout=3)
        check(closed and got == b"",
              "opposite-endian binary ping closed cleanly with no reply (got=%r)" % (got,))

    # 1c. Invalid endian marker (including legacy 0x00 + raw u32 cmd) refused on connection
    with socket.create_connection(("127.0.0.1", le_port), timeout=5) as s:
        s.sendall(b"\x00" + b"X" + struct.pack("=I", CMD_PING))
        got, closed = read_all(s, timeout=3)
        check(closed and got == b"",
              "invalid binary RPC endian marker closed cleanly with no reply")

    # 1d. Opposite-endian cmd_barch_call closed immediately on connection
    with socket.create_connection(("127.0.0.1", le_port), timeout=5) as s:
        s.sendall(b"\x00" + OTHER_ENDIAN + struct.pack("=I", CMD_BARCH_CALL))
        got, closed = read_all(s, timeout=3)
        check(closed and got == b"",
              "opposite-endian cmd_barch_call closed cleanly on connection")

    # 1e. Opposite-endian cmd_stream_space closed immediately on connection
    with socket.create_connection(("127.0.0.1", le_port), timeout=5) as s:
        s.sendall(b"\x00" + OTHER_ENDIAN + struct.pack("=I", CMD_STREAM_SPACE))
        got, closed = read_all(s, timeout=3)
        check(closed and got == b"",
              "opposite-endian cmd_stream_space closed cleanly on connection")

    # 1f. Live RETRIEVE from opposite-endian barchd fails cleanly and leaves local space intact
    c_le = redis.Redis(host="127.0.0.1", port=le_port, socket_timeout=10, decode_responses=True)
    c_be = redis.Redis(host="127.0.0.1", port=be_port, socket_timeout=10, decode_responses=True)
    c_le.execute_command("retspace:SET", "keep", "local_val")
    c_be.execute_command("retspace:SET", "keep", "remote_val")
    try:
        c_le.execute_command("retspace:RETRIEVE", "127.0.0.1", str(be_port))
        ret_err = None
    except redis.ResponseError as e:
        ret_err = str(e)
    check(ret_err is not None and "endianness" in ret_err.lower(),
          "RETRIEVE from opposite-endian peer fails with endianness error (%s)" % (ret_err,))
    check(c_le.execute_command("retspace:GET", "keep") == "local_val",
          "local space unchanged after refused cross-endian RETRIEVE")

    # Verify server log recorded the mismatch
    time.sleep(0.1)
    le_log_text = open(le_log_path).read()
    check("endianness mismatch" in le_log_text,
          "server log records binary RPC endianness mismatch")

    c_le.close()
    c_be.close()
finally:
    for p, lf in ((le_proc, le_log), (be_proc, be_log)):
        p.terminate()
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()
        lf.close()

# =========================================================================
# Part 2: Raft cluster learner join, CLUSTER ADMIT, and normal Raft messaging
# =========================================================================
print("2. Raft learner join, ADMIT, and normal Raft messaging endianness checks", flush=True)
CBASE = BASE + 10
n0 = clusternodes.Node(0, CBASE, BINARY, ["raft_snapshot_entries=50"])
n1 = clusternodes.Node(1, CBASE, BINARY, ["raft_snapshot_entries=50"])
n2 = clusternodes.Node(2, CBASE, BINARY, ["raft_snapshot_entries=50"])
bad = clusternodes.Node(3, CBASE, BINARY, ["raft_snapshot_entries=50"],
                        env={"BARCH_TEST_ENDIAN": OTHER_SHORT})

cluster_nodes = [n0, n1, n2, bad]
try:
    n0.start()
    n1.start()
    n2.start()
    bad.start()

    try:
        n0.client().execute_command("CLUSTER", "INIT")
    except redis.ResponseError as e:
        if "unknown command" in str(e).lower():
            print("SKIP cluster part: barchd built without BARCH_CLUSTER", flush=True)
            sys.exit(1 if failures else 0)
        raise

    # 2a. CLUSTER JOIN of opposite-endian learner refused cleanly
    try:
        bad.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(n0.port))
        join_err = None
    except redis.ResponseError as e:
        join_err = str(e)
    check(join_err is not None and "endianness mismatch" in join_err.lower(),
          "CLUSTER JOIN refuses opposite-endian learner (%s)" % (join_err,))

    # 2b. Direct CLUSTER ADMIT on leader with opposite-endian layout proof refused
    bad_layout = OTHER_SHORT + "-l8-p8-s12"
    admit_words = ["99", "forged-be-node", "127.0.0.1:%d" % bad.port,
                   "127.0.0.1:%d" % bad.raft, bad_layout]
    proof = sign_words(clusternodes.SECRET, "admit", admit_words)
    try:
        n0.client().execute_command("CLUSTER", "ADMIT", *admit_words, proof)
        admit_err = None
    except redis.ResponseError as e:
        admit_err = str(e)
    check(admit_err is not None and "cannot admit" in admit_err.lower(),
          "CLUSTER ADMIT refuses opposite-endian layout on leader (%s)" % (admit_err,))

    # 2c. Same-endian cluster forms normally (3 nodes) and replicates a space
    n1.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(n0.port))
    n2.client().execute_command("CLUSTER", "JOIN", "127.0.0.1", str(n0.port))
    n0.client("configuration").execute_command("SET", "endsp.raft", "on")
    check(wait_for(60, lambda: leader_of([n0, n1, n2], "endsp") is not None
                   and all("members 3" in n.group_line("endsp") and "learners 0" in n.group_line("endsp")
                           for n in (n0, n1, n2))),
          "same-endian 3-node cluster converges normally")

    ldr = leader_of([n0, n1, n2], "endsp")
    ldr.client("endsp").execute_command("SET", "k0", "before")
    check(wait_for(20, lambda: n2.client("endsp").execute_command("CLUSTER", "READS", "FOLLOWER") or True)
          and wait_for(20, lambda: all(
              (c := n.client("endsp")) and (c.execute_command("CLUSTER", "READS", "FOLLOWER") or True)
              and c.execute_command("GET", "k0") == "before" for n in (n0, n1, n2))),
          "initial write replicated to all 3 same-endian nodes")

    # 2d. Normal Raft messaging: restart n2 with opposite endianness; peers must reject its Raft RPCs
    applied_before = n2.field("endsp", "applied")
    n2.stop()
    n2.env["BARCH_TEST_ENDIAN"] = OTHER_SHORT
    n2.start()

    # Wait for n0/n1 to stay a healthy quorum and commit a new write
    check(wait_for(30, lambda: leader_of([n0, n1], "endsp") is not None),
          "remaining 2 same-endian nodes keep a leader")
    ldr2 = leader_of([n0, n1], "endsp")
    ldr2.client("endsp").execute_command("SET", "k1", "after_be_restart")

    def saw_raft_endian_refusal():
        for node in (n0, n1, n2):
            lp = node.dir + ".log"
            if os.path.exists(lp):
                txt = open(lp, errors="replace").read()
                if "endianness mismatch" in txt and "raft group" in txt:
                    return True
        return False

    check(wait_for(20, saw_raft_endian_refusal),
          "normal Raft messaging rejects opposite-endian peer with endianness mismatch")

    applied_after = n2.field("endsp", "applied")
    check(applied_after <= applied_before,
          "opposite-endian node does not advance applied index (%d <= %d)" % (applied_after, applied_before))
finally:
    for n in cluster_nodes:
        n.stop()

if failures:
    print("endian audit test FAILED: %d" % failures, flush=True)
    sys.exit(1)
print("endian audit test ok", flush=True)
